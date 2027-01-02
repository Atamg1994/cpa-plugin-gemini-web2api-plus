package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/fieldorder"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
	"github.com/Mag1cFall/Gemini-Web2API/internal/streamio"
	"github.com/gin-gonic/gin"
)

// interactionStream writes interaction SSE events (interaction.created, step.start, step.delta, step.stop, interaction.completed), assigning 1-based event_id when numbered is true
type interactionStream struct {
	mu       sync.Mutex
	w        http.ResponseWriter
	numbered bool
	sequence int
	// skip is the number of initial events to omit when resuming a stream after last_event_id
	skip   int
	index  int
	active string
	// signature is the thought signature emitted before closing a thought step
	signature string
	// text holds text written in the current model_output step, offset is its starting rune position in the full reply text, and written is total reply runes written so far
	text      strings.Builder
	offset    int
	written   int
	citations []gemini.Citation
	codes     codeStepIDs
	// log records each emitted event when non-nil
	log *interactionLog
}

// interactionLog records emitted events for a background streaming interaction so follow-up retrieval can resume from last_event_id through completion
type interactionLog struct {
	mu     sync.Mutex
	frames [][]byte
	done   bool
	// changed is closed and replaced whenever an event is appended or the log finishes
	changed chan struct{}
}

// interactionLogs stores event logs for background streaming interactions by interaction ID, evicted after interactionLogRetention following completion
var interactionLogs sync.Map

// interactionLogRetention is how long background streaming interaction event logs are retained after completion
const interactionLogRetention = time.Hour

// maxInteractionLogs caps in-memory background interaction logs, evicting finished logs first when reached.
const maxInteractionLogs = 256

func storeInteractionLog(id string, log *interactionLog) {
	count := 0
	interactionLogs.Range(func(_, _ any) bool {
		count++
		return true
	})
	if count >= maxInteractionLogs {
		interactionLogs.Range(func(k, v any) bool {
			if existing, ok := v.(*interactionLog); ok {
				existing.mu.Lock()
				done := existing.done
				existing.mu.Unlock()
				if done {
					interactionLogs.CompareAndDelete(k, existing)
					count--
				}
			}
			return count >= maxInteractionLogs
		})
	}
	interactionLogs.Store(id, log)
}

// append appends an event frame to the log
func (log *interactionLog) append(frame []byte) {
	log.mu.Lock()
	defer log.mu.Unlock()
	log.frames = append(log.frames, frame)
	close(log.changed)
	log.changed = make(chan struct{})
}

// finish marks the event log complete and schedules deletion after interactionLogRetention
func (log *interactionLog) finish(id string) {
	log.mu.Lock()
	log.done = true
	close(log.changed)
	log.changed = make(chan struct{})
	log.mu.Unlock()
	time.AfterFunc(interactionLogRetention, func() { interactionLogs.CompareAndDelete(id, log) })
}

// follow writes logged events after skip until the stream finishes or the client disconnects
func (log *interactionLog) follow(ctx context.Context, w http.ResponseWriter, skip int) {
	position := skip
	for {
		log.mu.Lock()
		frames := log.frames[min(position, len(log.frames)):]
		done, changed := log.done, log.changed
		log.mu.Unlock()
		for _, frame := range frames {
			if _, err := w.Write(frame); err != nil {
				return
			}
		}
		position += len(frames)
		if len(frames) > 0 && streamio.Flush(w) != nil || done {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		}
	}
}

// newInteractionStream creates an interaction stream writer targeting w for interaction id
func newInteractionStream(w http.ResponseWriter, id string, numbered bool) *interactionStream {
	return &interactionStream{w: w, numbered: numbered, index: -1, signature: thinkingSignature(id, 0), codes: codeStepIDs{prefix: id}}
}

// send writes a single SSE event
func (s *interactionStream) send(kind string, value gin.H) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	value["event_type"] = kind
	if s.numbered {
		s.sequence++
		value["event_id"] = strconv.Itoa(s.sequence)
		if s.sequence <= s.skip {
			return nil
		}
	}
	data, err := json.Marshal(fieldorder.Official("interactions", value))
	if err != nil {
		return err
	}
	frame := fmt.Appendf(nil, "event: %s\ndata: %s\n\n", kind, data)
	if s.log != nil {
		s.log.append(frame)
	}
	if _, err := s.w.Write(frame); err != nil {
		return err
	}
	return streamio.Flush(s.w)
}

// open closes any active step and starts the next step
func (s *interactionStream) open(step gin.H) error {
	if err := s.stop(); err != nil {
		return err
	}
	s.index++
	s.active, _ = step["type"].(string)
	if s.active == "model_output" {
		s.text.Reset()
		s.offset = s.written
	}
	return s.send("step.start", gin.H{"index": s.index, "step": step})
}

// stop closes the active step, emitting thought_signature for thought steps or text_annotation_delta for model_output steps
func (s *interactionStream) stop() error {
	switch s.active {
	case "":
		return nil
	case "thought":
		if err := s.delta(gin.H{"type": "thought_signature", "signature": s.signature}); err != nil {
			return err
		}
	case "model_output":
		if annotations := interactionAnnotations(s.text.String(), s.offset, s.citations); len(annotations) > 0 {
			if err := s.delta(gin.H{"type": "text_annotation_delta", "annotations": annotations}); err != nil {
				return err
			}
		}
	}
	s.active = ""
	return s.send("step.stop", gin.H{"index": s.index})
}

// delta writes a step.delta payload for the active step
func (s *interactionStream) delta(delta gin.H) error {
	return s.send("step.delta", gin.H{"index": s.index, "delta": delta})
}

// thought writes a thought summary delta, starting a thought step if needed
func (s *interactionStream) thought(text string) error {
	if s.active != "thought" {
		if err := s.open(gin.H{"type": "thought", "summary": []any{}}); err != nil {
			return err
		}
	}
	return s.delta(gin.H{"type": "thought_summary", "content": gin.H{"type": "text", "text": text}})
}

// content writes a text or media content block, starting a model_output step if needed
func (s *interactionStream) content(block gin.H) error {
	if s.active != "model_output" {
		if err := s.open(gin.H{"type": "model_output", "content": []any{}}); err != nil {
			return err
		}
	}
	if text, ok := block["text"].(string); ok {
		s.text.WriteString(text)
		s.written += len([]rune(text))
	}
	return s.delta(block)
}

// live writes live-projected thought and text deltas
func (s *interactionStream) live(event gemini.Event) error {
	if event.Kind == gemini.EventThought {
		return s.thought(event.Delta)
	}
	return s.content(gin.H{"type": "text", "text": event.Delta})
}

// tail writes remaining content parts after live projection along with code and function-call steps, then closes the final step
func (s *interactionStream) tail(parts []gin.H) error {
	for _, part := range parts {
		text, hasText := part["text"].(string)
		if isThought, _ := part["thought"].(bool); isThought {
			if text != "" {
				if err := s.thought(text); err != nil {
					return err
				}
			}
			continue
		}
		if hasText && text == "" {
			continue
		}
		if block := interactionContentBlock(part); block != nil {
			if err := s.content(block); err != nil {
				return err
			}
			continue
		}
		if step := s.codes.step(part); step != nil {
			start, delta := interactionStepStream(step)
			if err := s.open(start); err != nil {
				return err
			}
			if delta != nil {
				if err := s.delta(delta); err != nil {
					return err
				}
			}
			if err := s.stop(); err != nil {
				return err
			}
		}
	}
	return s.stop()
}

// interactionStepStream returns the step.start payload and optional delta for code/function-call steps: function_call starts with an empty arguments object and emits an arguments_delta JSON string, while other steps emit full content in start with no delta.
func interactionStepStream(step gin.H) (start gin.H, delta gin.H) {
	if step["type"] != "function_call" {
		return step, nil
	}
	start = maps.Clone(step)
	start["arguments"] = gin.H{}
	arguments, _ := json.Marshal(step["arguments"])
	return start, gin.H{"type": "arguments_delta", "arguments": string(arguments)}
}

// streamInteraction streams interaction events; when background is true, saves an in_progress interaction and continues generating after client disconnect.
func streamInteraction(c *gin.Context, pool *balancer.AccountPool, store *requestdb.Store, run interactionRun) {
	setSSEHeaders(c)
	ctx := c.Request.Context()
	if run.request.Background {
		var done func()
		ctx, done = detachStream(c, run.id)
		defer done()
		saveInteraction(ctx, store, run, run.object("in_progress", nil))
	}
	keepalive, stop := startStreamWriter(c, openAIKeepalive, !run.request.Background)
	defer stop()
	stream := newInteractionStream(c.Writer, run.id, run.request.Background)
	if run.request.Background {
		stream.log = &interactionLog{changed: make(chan struct{})}
		storeInteractionLog(run.id, stream.log)
		defer stream.log.finish(run.id)
	}
	if err := stream.send("interaction.created", gin.H{"interaction": run.object("in_progress", nil)}); err != nil {
		return
	}
	projection := newStreamProjection(run.bridge, run.includeThoughts)
	if isLocalMCPModel(run.model) {
		projection.holdForLocalMCP()
	}
	object, response, err := run.execute(c, ctx, pool, func(event gemini.Event) error {
		return projection.project(event, func(ev gemini.Event) error {
			keepalive.release()
			return stream.live(ev)
		})
	}, projection)
	if err == nil {
		keepalive.release()
		if steps, ok := object["steps"].([]gin.H); ok {
			for _, step := range steps {
				if step["type"] == "mcp_server_tool_call" || step["type"] == "mcp_server_tool_result" {
					if err = stream.open(step); err != nil {
						break
					}
					if err = stream.stop(); err != nil {
						break
					}
				}
			}
		}
	}
	if err == nil {
		stream.citations = interactionCitations(object)
		err = stream.tail(geminiResponseParts(projectGeminiStreamTail(response, projection)))
	}
	if err != nil {
		if keepalive.reject() {
			writeGeminiError(c, upstreamStatus(err), geminiUpstreamStatus(err), err.Error())
			return
		}
		if !finishResponseJob(run.id) {
			saveInteraction(ctx, store, run, failedInteraction(c, run, err))
		}
		_ = stream.send("error", gin.H{"error": gin.H{"code": geminiUpstreamStatus(err), "message": streamFailure(c, err).Error()}})
		return
	}
	if !finishResponseJob(run.id) {
		saveInteraction(ctx, store, run, object)
	}
	completed := maps.Clone(object)
	delete(completed, "steps")
	_ = stream.send("interaction.completed", gin.H{"interaction": completed})
}

// interactionCitations reconstructs search citation positions in reply text from the interaction object's content annotations
func interactionCitations(object gin.H) []gemini.Citation {
	var citations []gemini.Citation
	offset := 0
	steps, _ := object["steps"].([]gin.H)
	for _, step := range steps {
		contents, _ := step["content"].([]gin.H)
		for _, content := range contents {
			text, _ := content["text"].(string)
			annotations, _ := content["annotations"].([]gin.H)
			for _, annotation := range annotations {
				start, _ := annotation["start_index"].(int)
				end, _ := annotation["end_index"].(int)
				url, _ := annotation["url"].(string)
				title, _ := annotation["title"].(string)
				citations = append(citations, gemini.Citation{URL: url, Title: title, Start: start + offset, End: end + offset})
			}
			offset += len([]rune(text))
		}
	}
	return citations
}

// startBackgroundInteraction saves an in_progress interaction and returns immediately while generation runs in a detached request trace and saves the final result to the store
func startBackgroundInteraction(c *gin.Context, pool *balancer.AccountPool, store *requestdb.Store, run interactionRun) {
	started := run.object("in_progress", nil)
	saveInteraction(c.Request.Context(), store, run, started)
	startBackgroundJob(c, store, run.id, "interactions", run.model, len(run.input), len(run.request.Tools), func(ctx context.Context, background *gin.Context) (func(), error) {
		object, _, err := run.execute(background, ctx, pool, nil, nil)
		if err != nil {
			return nil, err
		}
		return func() { saveInteraction(ctx, store, run, object) }, nil
	}, func(ctx context.Context, background *gin.Context, err error) func() {
		object := failedInteraction(background, run, err)
		return func() { saveInteraction(ctx, store, run, object) }
	})
	c.JSON(http.StatusOK, fieldorder.Official("interactions", started))
}

// storedInteraction loads a stored interaction or writes 404 if not found
func storedInteraction(c *gin.Context, store *requestdb.Store) (requestdb.StoredResponse, bool) {
	id := c.Param("interaction")
	if store != nil && strings.HasPrefix(id, interactionIDPrefix) {
		stored, err := store.Response(c.Request.Context(), id)
		if err == nil {
			return stored, true
		}
		if !errors.Is(err, requestdb.ErrNotFound) {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return requestdb.StoredResponse{}, false
		}
	}
	writeGeminiError(c, http.StatusNotFound, "NOT_FOUND", fmt.Sprintf("interaction %q was not found", id))
	return requestdb.StoredResponse{}, false
}

// InteractionRetrieveHandler returns a stored interaction: prepends request input when include_input=true; when stream=true, waits for background completion and replays SSE events after last_event_id
func InteractionRetrieveHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		stored, ok := storedInteraction(c, store)
		if !ok {
			return
		}
		if stream, _ := strconv.ParseBool(c.Query("stream")); stream {
			skip := 0
			if raw := c.Query("last_event_id"); raw != "" {
				value, err := strconv.Atoi(raw)
				if err != nil || value < 1 {
					writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("last_event_id %q was not found", raw))
					return
				}
				skip = value
			}
			setSSEHeaders(c)
			_, stop := startStreamWriter(c, openAIKeepalive, false)
			defer stop()
			if log, ok := interactionLogs.Load(stored.ID); ok {
				log.(*interactionLog).follow(c.Request.Context(), c.Writer, skip)
				return
			}
			for stored.Status == "in_progress" {
				select {
				case <-c.Request.Context().Done():
					return
				case <-time.After(responsePollInterval):
				}
				next, err := store.Response(c.Request.Context(), stored.ID)
				if err != nil {
					return
				}
				stored = next
			}
			replayInteraction(c.Writer, stored, skip)
			return
		}
		if include, _ := strconv.ParseBool(c.Query("include_input")); include {
			var object map[string]json.RawMessage
			if err := json.Unmarshal(stored.Response, &object); err != nil || object == nil {
				writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", "stored interaction response is corrupted")
				return
			}
			var input, steps []json.RawMessage
			_ = json.Unmarshal(stored.Input, &input)
			_ = json.Unmarshal(object["steps"], &steps)
			object["steps"], _ = json.Marshal(append(input, steps...))
			c.JSON(http.StatusOK, fieldorder.Official("interactions", object))
			return
		}
		c.Data(http.StatusOK, "application/json; charset=utf-8", stored.Response)
	}
}

// replayInteraction replays a stored interaction as creation-time SSE events, omitting the first skip events
func replayInteraction(w http.ResponseWriter, stored requestdb.StoredResponse, skip int) {
	var decoded map[string]any
	if json.Unmarshal(stored.Response, &decoded) != nil {
		return
	}
	object, _ := ginValue(decoded).(gin.H)
	steps, _ := object["steps"].([]gin.H)
	completed := maps.Clone(object)
	delete(completed, "steps")
	created := maps.Clone(completed)
	created["status"] = "in_progress"
	delete(created, "usage")
	delete(created, "errors")
	stream := &interactionStream{w: w, numbered: true, skip: skip, index: -1}
	if stream.send("interaction.created", gin.H{"interaction": created}) != nil {
		return
	}
	for index, step := range steps {
		start, callDelta := interactionStepStream(maps.Clone(step))
		switch step["type"] {
		case "model_output":
			start["content"] = []any{}
		case "thought":
			start["summary"] = []any{}
			delete(start, "signature")
		}
		if stream.send("step.start", gin.H{"index": index, "step": start}) != nil {
			return
		}
		var deltas []gin.H
		if callDelta != nil {
			deltas = append(deltas, callDelta)
		}
		switch step["type"] {
		case "model_output":
			contents, _ := step["content"].([]gin.H)
			for _, content := range contents {
				delta := maps.Clone(content)
				delete(delta, "annotations")
				deltas = append(deltas, delta)
				if annotations, ok := content["annotations"]; ok {
					deltas = append(deltas, gin.H{"type": "text_annotation_delta", "annotations": annotations})
				}
			}
		case "thought":
			summary, _ := step["summary"].([]gin.H)
			for _, content := range summary {
				deltas = append(deltas, gin.H{"type": "thought_summary", "content": content})
			}
			if signature, ok := step["signature"]; ok {
				deltas = append(deltas, gin.H{"type": "thought_signature", "signature": signature})
			}
		}
		for _, delta := range deltas {
			if stream.send("step.delta", gin.H{"index": index, "delta": delta}) != nil {
				return
			}
		}
		if stream.send("step.stop", gin.H{"index": index}) != nil {
			return
		}
	}
	if completed["status"] == "failed" {
		failures, _ := completed["errors"].([]gin.H)
		failure := gin.H{"code": "INTERNAL", "message": "interaction failed"}
		if len(failures) > 0 {
			failure = failures[0]
		}
		_ = stream.send("error", gin.H{"error": failure})
		return
	}
	_ = stream.send("interaction.completed", gin.H{"interaction": completed})
}

// InteractionDeleteHandler deletes a stored interaction and stops any in-flight background generation
func InteractionDeleteHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		stored, ok := storedInteraction(c, store)
		if !ok {
			return
		}
		cancelResponseJob(stored.ID)
		if _, err := store.DeleteResponse(c.Request.Context(), stored.ID); err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		c.JSON(http.StatusOK, gin.H{})
	}
}

// InteractionCancelHandler cancels an in-progress background interaction and marks it cancelled, or returns finished interactions unchanged
func InteractionCancelHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		stored, ok := storedInteraction(c, store)
		if !ok {
			return
		}
		if !stored.Background {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "only interactions created with background=true can be cancelled")
			return
		}
		if stored.Status != "in_progress" {
			c.Data(http.StatusOK, "application/json; charset=utf-8", stored.Response)
			return
		}
		cancelResponseJob(stored.ID)
		var object map[string]any
		if err := json.Unmarshal(stored.Response, &object); err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		object["status"], object["updated"] = "cancelled", time.Now().UTC().Format(time.RFC3339)
		encoded, _ := json.Marshal(fieldorder.Official("interactions", object))
		stored.Status, stored.Response = "cancelled", encoded
		if err := store.SaveResponse(c.Request.Context(), stored); err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		c.Data(http.StatusOK, "application/json; charset=utf-8", encoded)
	}
}
