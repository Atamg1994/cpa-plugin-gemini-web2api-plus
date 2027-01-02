package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// turnPollInterval is the polling interval for reading background generation results from a conversation.
var turnPollInterval = 30 * time.Second

// turnPollMaxWait caps total polling duration for normal stream interruption recovery to prevent infinite polling on stalled upstream turns.
var turnPollMaxWait = 3 * time.Minute

// turnPollLongMaxWait caps total polling duration for genuinely long background tasks such as Deep Research, Video, and Task.
var turnPollLongMaxWait = 35 * time.Minute

// turnStallPolls stops normal stream recovery polling after this many consecutive unchanged candidate polls.
var turnStallPolls = 4

// turnMissingPolls is the number of consecutive polls missing the current turn before giving up.
const turnMissingPolls = 4

// turnPollDelay returns the wait duration before the nth background poll:
// ramps progressively (1/10, 1/6, 1/3, 1/2 of base -> 3s, 5s, 10s, 15s, 30s at 30s base)
// to speed up stream interruption recovery and short-task completion.
func turnPollDelay(polls int, base time.Duration) time.Duration {
	if base < time.Second {
		return base
	}
	switch polls {
	case 1:
		return base / 10
	case 2:
		return base / 6
	case 3:
		return base / 3
	case 4:
		return base / 2
	default:
		return base
	}
}

// deepResearch follows the Gemini Web flow: sends a research plan turn, confirms using the plan card's button label, and polls the conversation until the report finishes; plan, confirmation reply, and research progress are emitted as thoughts, and the final report/reply as body text (if no plan card is returned, the plan turn itself is the answer).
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
	return c.awaitTurn(ctx, request.Conversation, nil, model, model.thinkingLevel(request.ThinkingLevel), true, thoughts.progress, nil, newReportFailureTextGuard(emit).Emit)
}

// researchThoughts converts body text and progress updates from Deep Research plan/confirm turns into thought deltas.
type researchThoughts struct {
	emit    func(Event) error
	written bool
	pending bool
	seen    map[string]struct{}
}

// turn forwards session and metadata events from plan/confirm turns and converts body text to thoughts separated by blank lines between turns.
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

// progress emits newly appeared steps and source titles from research card candidate[12]["58"] as thoughts.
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

// turnDecodedError indicates hNvQHb retrieved the turn's reply, but decoding or model verification returned an explicit error.
type turnDecodedError struct {
	err error
}

func (e *turnDecodedError) Error() string { return e.err.Error() }
func (e *turnDecodedError) Unwrap() error { return e.err }

// candidatePollFingerprint returns a snapshot fingerprint of an in-progress candidate to detect stalled or frozen upstream turns.
func candidatePollFingerprint(values []any, phase int) string {
	text, _ := stringAt(values, 1, 0)
	thought := extractCandidateThought(values)
	rcid, _ := stringAt(values, 0)
	rawLen := 0
	if len(values) > 0 {
		if encoded, err := json.Marshal(values); err == nil {
			rawLen = len(encoded)
		}
	}
	return rcid + "|" + strconv.Itoa(phase) + "|" + strconv.Itoa(len(text)) + ":" + strconv.Itoa(len(thought)) + ":" + strconv.Itoa(rawLen)
}

// awaitTurn polls the conversation's turn via hNvQHb and decodes it through the stream decoder: yields the account request slot during polling when still held by the caller (reacquiring and invoking restore before returning) or keeps it yielded if already released while waiting for the first event; longBackground=true selects the long task deadline (video/deep research/task), whereas false enforces turnPollMaxWait and stall detection to avoid infinite polling.
func (c *Client) awaitTurn(ctx context.Context, state *ConversationState, decoder *FrameDecoder, model Model, level ThinkingLevel, longBackground bool, progress func([]any) error, researchConfirm *string, emit func(Event) error) error {
	trace := logging.FromContext(ctx)
	trace.Background(model.ID)
	maxWait := turnPollMaxWait
	if longBackground {
		maxWait = turnPollLongMaxWait
	}
	pollCtx := ctx
	cancelPoll := func() {}
	if maxWait > 0 {
		pollCtx, cancelPoll = context.WithTimeout(ctx, maxWait)
	}
	defer cancelPoll()

	alreadyReleased := false
	hasCtrl := false
	restore := func() {}
	if ctrl, ok := ctx.Value(slotYieldContextKey{}).(SlotYieldController); ok && ctrl != nil {
		restore, alreadyReleased = ctrl()
		hasCtrl = true
	}
	if hasCtrl {
		if alreadyReleased {
			defer restore()
		} else {
			c.releaseRequest()
			defer func() {
				if ctx.Err() != nil {
					return
				}
				c.busy.Add(1)
				if err := c.requestSlot.Acquire(ctx, 1); err != nil {
					c.busy.Add(-1)
					return
				}
				restore()
			}()
		}
	}
	session := state.Snapshot()
	request, err := json.Marshal([]any{session.CID, 10, nil, 1, []any{0}, []any{4, 12}, nil, c.requestSource()})
	if err != nil {
		return err
	}
	timer := time.NewTimer(turnPollDelay(1, turnPollInterval))
	defer timer.Stop()
	const maxTurnTransportErrors = 12
	started := time.Now()
	missing := 0
	transportErrors := 0
	stalled := 0
	lastFingerprint := ""
	for polls := 1; ; polls++ {
		if polls > 1 {
			timer.Reset(turnPollDelay(polls, turnPollInterval))
		}
		select {
		case <-pollCtx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return retryableProtocolError("background generation poll timed out before completion", pollCtx.Err())
		case <-timer.C:
		}
		bootstrap, err := c.bootstrapSnapshot()
		if err != nil {
			return err
		}
		payload, err := c.batchExecute(pollCtx, bootstrap, batchRequest{
			rpcID: "hNvQHb", payload: string(request), sourcePath: "/app/" + strings.TrimPrefix(session.CID, "c_"),
			language: bootstrap.Language, extension: "[0]", mode: model.Mode, variant: model.Variant, level: level,
		})
		if err != nil && errors.Is(err, ErrTransport) && pollCtx.Err() == nil {
			transportErrors++
			if transportErrors >= maxTurnTransportErrors {
				return err
			}
			trace.Stage("background generation poll network error; retrying next interval", "attempt", polls, "reason", err)
			continue
		}
		if err != nil {
			if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				return retryableProtocolError("background generation poll timed out before completion", err)
			}
			return err
		}
		transportErrors = 0
		turns, _ := arrayAt(payload, 0)
		if !slices.ContainsFunc(turns, func(turn any) bool { rid, _ := stringAt(turn, 0, 1); return rid == session.RID }) {
			if missing++; missing >= turnMissingPolls {
				return retryableProtocolError("Gemini Web conversation does not contain the turn for this request", nil)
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
			phase, _ := intAt(candidate, 8, 0)
			if Phase(phase) != PhaseComplete {
				trace.Stage("polling background generation", "attempt", polls, "elapsed", time.Since(started).Truncate(time.Second), "phase", phase)
				if progress != nil {
					if err := progress(values); err != nil {
						return err
					}
				}
				if !longBackground {
					// For normal chat recovery, exit immediately on terminal error phases (> PhaseComplete except PhaseToolComplete) or repeated stagnant polls.
					if phase > int(PhaseComplete) && Phase(phase) != PhaseToolComplete {
						return retryableProtocolError("upstream background reply terminated incomplete; stopping poll", nil)
					}
					fp := candidatePollFingerprint(values, phase)
					if fp == lastFingerprint {
						stalled++
						if turnStallPolls > 0 && stalled >= turnStallPolls {
							return retryableProtocolError("background generation poll stalled with no progress; stopping wait", nil)
						}
					} else {
						lastFingerprint = fp
						stalled = 1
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
			if err != nil {
				return &turnDecodedError{err: err}
			}
			return nil
		}
	}
}
