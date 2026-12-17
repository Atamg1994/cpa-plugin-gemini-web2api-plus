package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// turnPollInterval is the polling interval for reading background-generated turns from a conversation.
var turnPollInterval = 30 * time.Second

// turnMissingPolls is the number of consecutive missing-turn polls before giving up.
const turnMissingPolls = 4

// deepResearch runs the web Deep Research flow: send the research plan turn, confirm using the plan card's confirm button label, then poll the conversation until the report completes; the plan, confirmation reply, and research progress are emitted as thoughts, and the final answer and report as text. If the plan turn has no plan card, its reply is the final result.
func (c *Client) deepResearch(ctx context.Context, request GenerateRequest, model Model, emit func(Event) error) error {
	if request.Conversation == nil {
		request.Conversation = NewConversationState()
	}
	var confirmLabel string
	var planEvents []Event
	plan := request
	plan.researchPlan = &confirmLabel
	if err := c.stream(ctx, plan, func(event Event) error {
		planEvents = append(planEvents, event)
		return nil
	}, true); err != nil {
		return err
	}
	output := emit
	thoughts := &researchThoughts{emit: emit}
	if confirmLabel != "" {
		output = thoughts.turn
	}
	for _, event := range planEvents {
		if err := output(event); err != nil {
			return err
		}
	}
	if confirmLabel == "" {
		return nil
	}
	confirm := request
	confirm.Prompt, confirm.Files, confirm.Branch, confirm.researchConfirm = confirmLabel, nil, false, true
	if err := c.stream(ctx, confirm, thoughts.turn, true); err != nil {
		return err
	}
	return c.awaitTurn(ctx, request.Conversation, nil, model, model.thinkingLevel(request.ThinkingLevel), thoughts.progress, nil, emit)
}

// researchThoughts converts body text and research progress from Deep Research plan and confirmation turns into thought deltas.
type researchThoughts struct {
	emit    func(Event) error
	written bool
	pending bool
	seen    map[string]struct{}
}

// turn forwards session and metadata events from plan and confirmation turns, converts body text to thoughts, and separates turns with a blank line.
func (r *researchThoughts) turn(event Event) error {
	switch event.Kind {
	case EventText:
		if event.Operation != SnapshotAppend || event.Delta == "" {
			return nil
		}
		delta := event.Delta
		if r.written && !r.pending {
			delta = "\n\n" + delta
		}
		r.written, r.pending = true, true
		return r.emit(Event{Kind: EventThought, Candidate: event.Candidate, Operation: SnapshotAppend, Delta: delta})
	case EventDone:
		r.pending = false
		return nil
	case EventSession, EventMetadata, EventError:
		return r.emit(event)
	}
	return nil
}

// progress emits newly appearing steps and source titles from the research card candidate[12]["58"] as thoughts.
func (r *researchThoughts) progress(candidate []any) error {
	if r.seen == nil {
		r.seen = make(map[string]struct{})
	}
	card, ok := richContentField(candidate, 57)
	if !ok {
		return nil
	}
	stepsValue, _ := valueAt(card, 1, 4, 2)
	steps, _ := stepsValue.([]any)
	for _, step := range steps {
		line, _ := stringAt(step, 4, 1)
		if line == "" {
			line, _ = stringAt(step, 4, 2, 2)
		}
		if _, seen := r.seen[line]; line == "" || seen {
			continue
		}
		r.seen[line] = struct{}{}
		if err := r.emit(Event{Kind: EventThought, Operation: SnapshotAppend, Delta: "\n\n" + line}); err != nil {
			return err
		}
	}
	return nil
}

// awaitTurn polls the conversation turn via hNvQHb and decodes the completed reply through the stream decoder: if the caller still holds an account request slot, the slot is yielded while polling and re-acquired before returning via the yield controller's restore hook (staying yielded if already yielded by first-event waiting); returns a retryable error after turnMissingPolls consecutive polls without the turn; decoder may be non-nil if partial text was already emitted, or nil to emit from the start; progress receives in-flight candidates, and researchConfirm receives the plan card confirm button label when non-nil.
func (c *Client) awaitTurn(ctx context.Context, state *ConversationState, decoder *FrameDecoder, model Model, level ThinkingLevel, progress func([]any) error, researchConfirm *string, emit func(Event) error) error {
	trace := logging.FromContext(ctx)
	trace.Background(model.ID)
	alreadyReleased := false
	restore := func() {}
	if ctrl, ok := ctx.Value(slotYieldContextKey{}).(SlotYieldController); ok && ctrl != nil {
		restore, alreadyReleased = ctrl()
	}
	if alreadyReleased {
		defer restore()
	} else {
		c.releaseRequest()
		defer func() {
			c.busy.Add(1)
			_ = c.requestSlot.Acquire(context.Background(), 1)
			restore()
		}()
	}
	session := state.Snapshot()
	request, err := json.Marshal([]any{session.CID, 10, nil, 1, []any{0}, []any{4}, nil, 1})
	if err != nil {
		return err
	}
	ticker := time.NewTicker(turnPollInterval)
	defer ticker.Stop()
	started := time.Now()
	missing := 0
	for polls := 1; ; polls++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		bootstrap, err := c.bootstrapSnapshot()
		if err != nil {
			return err
		}
		payload, err := c.batchExecute(ctx, bootstrap, batchRequest{
			rpcID: "hNvQHb", payload: string(request), sourcePath: "/app/" + strings.TrimPrefix(session.CID, "c_"),
			language: bootstrap.Language, extension: "[0]", mode: model.Mode, variant: model.Variant, level: level,
		})
		if err != nil && errors.Is(err, ErrTransport) && ctx.Err() == nil {
			trace.Stage("background generation poll network error, will retry", "attempt", polls, "reason", err)
			continue
		}
		if err != nil {
			return err
		}
		turns, _ := arrayAt(payload, 0)
		if !slices.ContainsFunc(turns, func(turn any) bool { rid, _ := stringAt(turn, 0, 1); return rid == session.RID }) {
			if missing++; missing >= turnMissingPolls {
				return retryableProtocolError("Gemini Web conversation does not contain a reply for this request", nil)
			}
			continue
		}
		missing = 0
		for _, turn := range turns {
			if rid, _ := stringAt(turn, 0, 1); rid != session.RID {
				continue
			}
			candidate, _ := valueAt(turn, 3, 0, 0)
			values, _ := candidate.([]any)
			if phase, _ := intAt(candidate, 8, 0); Phase(phase) != PhaseComplete {
				trace.Stage("background generation poll", "attempt", polls, "elapsed", time.Since(started).Truncate(time.Second))
				if progress != nil {
					if err := progress(values); err != nil {
						return err
					}
				}
				break
			}
			hash, _ := stringAt(turn, 2, 4)
			if decoder == nil {
				decoder = NewFrameDecoder()
				decoder.lastSession = state.Snapshot()
			}
			modelName := decoder.metadata.ModelName
			if modelName == "" && model.Variant != "" && bootstrap.Catalog.MatchesBaseOrDefaultHash(model, hash) {
				modelName = strings.TrimSuffix(model.DisplayName, " Task")
			}
			frame := make([]any, 43)
			frame[1] = []any{session.CID, session.RID}
			frame[4] = []any{values}
			frame[39] = hash
			if modelName != "" {
				frame[42] = modelName
			}
			err := decoder.decodeTurn(frame, state, emit)
			if researchConfirm != nil {
				*researchConfirm = decoder.researchConfirm
			}
			return err
		}
	}
}
