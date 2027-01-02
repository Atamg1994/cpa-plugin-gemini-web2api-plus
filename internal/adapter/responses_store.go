package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/fieldorder"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
	"github.com/gin-gonic/gin"
)

// responseJob represents an in-flight background response
type responseJob struct {
	doneMu    sync.Mutex
	cancel    func()
	cancelled bool
	finished  bool
}

// responseJobs tracks in-flight background responses so cancellation can stop their generation
var responseJobs = struct {
	sync.Mutex
	jobs map[string]*responseJob
}{jobs: make(map[string]*responseJob)}

// cancelResponseJob stops an in-flight background response and reports whether it was still running
func cancelResponseJob(id string) bool {
	responseJobs.Lock()
	job := responseJobs.jobs[id]
	responseJobs.Unlock()
	if job == nil {
		return false
	}
	job.doneMu.Lock()
	if job.finished {
		job.doneMu.Unlock()
		return false
	}
	job.cancelled = true
	cancel := job.cancel
	job.doneMu.Unlock()
	if cancel != nil {
		cancel()
	}
	return true
}

func isResponseJobCancelled(id string) bool {
	responseJobs.Lock()
	job := responseJobs.jobs[id]
	responseJobs.Unlock()
	if job == nil {
		return false
	}
	job.doneMu.Lock()
	cancelled := job.cancelled
	job.doneMu.Unlock()
	return cancelled
}

// startResponseJob registers an in-flight background job whose generation is stopped by cancel
func startResponseJob(id string, cancel func()) {
	responseJobs.Lock()
	responseJobs.jobs[id] = &responseJob{cancel: cancel}
	responseJobs.Unlock()
}

// finishResponseJob removes a background response job and reports whether it had been cancelled
func finishResponseJob(id string) bool {
	responseJobs.Lock()
	job := responseJobs.jobs[id]
	delete(responseJobs.jobs, id)
	responseJobs.Unlock()
	if job == nil {
		return false
	}
	job.doneMu.Lock()
	job.finished = true
	cancelled := job.cancelled
	job.doneMu.Unlock()
	return cancelled
}

// finishResponseJobAndSave serializes final persistence against cancellation under per-job mutex so a cancelled job cannot overwrite completed state.
func finishResponseJobAndSave(id string, save func()) bool {
	responseJobs.Lock()
	job := responseJobs.jobs[id]
	responseJobs.Unlock()
	if job == nil {
		if save != nil {
			save()
		}
		return false
	}
	job.doneMu.Lock()
	cancelled := job.cancelled
	if !cancelled {
		job.finished = true
		if save != nil {
			save()
		}
	}
	job.doneMu.Unlock()
	responseJobs.Lock()
	if responseJobs.jobs[id] == job {
		delete(responseJobs.jobs, id)
	}
	responseJobs.Unlock()
	return cancelled
}

// backgroundRun executes a background job with a request-cancellation-detached ctx and cloned gin.Context, returning a save callback on success.
type backgroundRun func(ctx context.Context, background *gin.Context) (save func(), err error)

// startBackgroundJob runs background job id in a new goroutine with independent request tracing so it continues after the client request ends and can be stopped via cancelResponseJob.
// Errors or panics are recorded with upstream status and persisted via failed's save callback; when not canceled, save is invoked and the request is recorded in the store.
func startBackgroundJob(c *gin.Context, store *requestdb.Store, id string, kind string, model string, inputs int, tools int, run backgroundRun, failed func(ctx context.Context, background *gin.Context, err error) (save func())) {
	parent := logging.FromContext(c.Request.Context())
	trace, ctx := logging.NewRequest(withBackgroundJob(context.WithoutCancel(c.Request.Context())), c.Request.Method, c.Request.URL.Path, c.ClientIP())
	trace.SetAPIKey(parent.APIKey())
	trace.Begin(kind, model, false, inputs, tools)
	startResponseJob(id, trace.Cancel)
	background := c.Copy()
	background.Request = c.Request.Clone(ctx)
	go func() {
		save, err := run.recovered(ctx, background)
		status := http.StatusOK
		if err != nil {
			status = upstreamStatus(err)
			trace.Fail(status, err.Error())
			save = failed(ctx, background, err)
		}
		finishResponseJobAndSave(id, save)
		store.Record(trace.Finish(status, false), nil)
	}()
}

// recovered runs the job and converts panics into logged 500 protocol errors with stack traces.
func (run backgroundRun) recovered(ctx context.Context, background *gin.Context) (save func(), err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			logging.Error(logging.SourceService, "background task panicked", "error", recovered, "stack", string(debug.Stack()))
			save, err = nil, &gemini.ProtocolError{HTTPStatus: http.StatusInternalServerError, Message: fmt.Sprintf("background task failed: %v", recovered)}
		}
	}()
	return run(ctx, background)
}

// detachStream keeps background streaming generation running after client disconnect: returns a cancellation-detached context, registers id as a cancelable job, discards writes after disconnect, and cleans up via the returned done callback.
func detachStream(c *gin.Context, id string) (context.Context, func()) {
	requestContext := c.Request.Context()
	ctx, cancel := context.WithCancelCause(withBackgroundJob(context.WithoutCancel(requestContext)))
	logging.FromContext(requestContext).Detach(cancel)
	startResponseJob(id, func() { cancel(nil) })
	c.Writer = &detachedWriter{ResponseWriter: c.Writer}
	return ctx, func() {
		finishResponseJob(id)
		cancel(nil)
	}
}

// storesResponse reports whether a response should be persisted (store is not false or created in background mode)
func (request ResponsesRequest) storesResponse() bool {
	return request.Store == nil || *request.Store || request.Background
}

// applyRequestFields writes request background mode, store option, and metadata onto the response object
func applyRequestFields(response gin.H, request ResponsesRequest) {
	response["background"] = request.Background
	response["store"] = request.storesResponse()
	if len(request.Metadata) > 0 && string(request.Metadata) != "null" {
		response["metadata"] = request.Metadata
	}
	if request.Instructions != "" {
		response["instructions"] = request.Instructions
	}
	if request.PreviousResponseID != "" {
		response["previous_response_id"] = request.PreviousResponseID
	}
	for field, value := range map[string]json.RawMessage{"text": request.Text, "reasoning": request.Reasoning, "tool_choice": request.ToolChoice} {
		if len(value) > 0 && string(value) != "null" {
			response[field] = value
		}
	}
	if request.Tools != nil {
		response["tools"] = request.Tools
	}
	if request.ParallelToolCalls != nil {
		response["parallel_tool_calls"] = *request.ParallelToolCalls
	}
	if request.MaxOutputTokens != nil {
		response["max_output_tokens"] = *request.MaxOutputTokens
	}
	if request.Temperature != nil {
		response["temperature"] = *request.Temperature
	}
	if request.TopP != nil {
		response["top_p"] = *request.TopP
	}
	if request.Truncation != "" {
		response["truncation"] = request.Truncation
	}
}

// responsesInputItems normalizes request input into items with IDs: converts string input/content into content arrays and assigns positional IDs to items missing one
func responsesInputItems(raw json.RawMessage, responseID string) json.RawMessage {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		raw, _ = json.Marshal([]gin.H{{"role": "user", "content": text}})
	}
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) != nil {
		return json.RawMessage("[]")
	}
	stored := make([]json.RawMessage, 0, len(items))
	for index, rawItem := range items {
		var item map[string]json.RawMessage
		var head struct {
			Type    string          `json:"type"`
			ID      string          `json:"id"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(rawItem, &item) != nil || json.Unmarshal(rawItem, &head) != nil {
			continue
		}
		if head.Type == "" || head.Type == "message" {
			item["type"] = json.RawMessage(`"message"`)
			var content string
			if json.Unmarshal(head.Content, &content) == nil {
				part := gin.H{"type": "input_text", "text": content}
				if head.Role == "assistant" {
					part = gin.H{"type": "output_text", "text": content, "annotations": []any{}}
				}
				item["content"], _ = json.Marshal([]any{part})
			}
			if _, ok := item["status"]; !ok {
				item["status"] = json.RawMessage(`"completed"`)
			}
		}
		if head.ID == "" {
			prefix := "item"
			if head.Type == "" || head.Type == "message" {
				prefix = "msg"
			}
			item["id"], _ = json.Marshal(fmt.Sprintf("%s_%s_%d", prefix, responseID, index))
		}
		encoded, _ := json.Marshal(item)
		stored = append(stored, encoded)
	}
	encoded, _ := json.Marshal(stored)
	return encoded
}

// saveResponse persists the response object and input items
func saveResponse(ctx context.Context, store *requestdb.Store, request ResponsesRequest, id string, created int64, response gin.H) {
	if store == nil || !request.storesResponse() {
		return
	}
	encoded, err := json.Marshal(fieldorder.Official("responses", response))
	if err != nil {
		return
	}
	status, _ := response["status"].(string)
	conversation, _ := responsesConversationID(request.Conversation)
	if err := store.SaveResponse(context.WithoutCancel(ctx), requestdb.StoredResponse{
		ID: id, CreatedAt: time.Unix(created, 0), PreviousID: request.PreviousResponseID, Background: request.Background,
		Status: status, Response: encoded, Input: responsesInputItems(request.Input, id), Conversation: conversation,
	}); err != nil {
		logging.Warn(logging.SourceRequest, "Failed to save response", "response", id, "error", err)
	}
}

// startBackgroundResponse saves a queued response and returns immediately while generation runs in an independent trace and writes results to the store
func startBackgroundResponse(c *gin.Context, pool *balancer.AccountPool, store *requestdb.Store, request ResponsesRequest, run responsesRun) {
	shell := responseShell(run.id, config.MapModel(request.Model), run.created, "queued")
	applyRequestFields(shell, request)
	saveResponse(c.Request.Context(), store, request, run.id, run.created, shell)
	startBackgroundJob(c, store, run.id, "responses", request.Model, responsesInputCount(request.Input), len(request.Tools), func(ctx context.Context, background *gin.Context) (func(), error) {
		running := responseShell(run.id, config.MapModel(request.Model), run.created, "in_progress")
		applyRequestFields(running, request)
		saveResponse(ctx, store, request, run.id, run.created, running)
		result, _, err := runGeneration(ctx, pool, run.sessionKey, run.policy, request.Model, run.id, run.media, run.thinkingLevel, run.bridge,
			responsesPrompt(background, request, run.rebuilt, run.sessionKey, run.bridge), nil, nil)
		if err == nil {
			err = inlineResultMedia(ctx, &result)
		}
		var response gin.H
		if err == nil {
			response, err = buildResponsesObject(run.id, run.created, request.PreviousResponseID, result, run.bridge, run.includeThoughts)
		}
		if err != nil {
			return nil, err
		}
		rememberHistory(ctx, pool, result, request.Instructions, run.bridge, run.turns, nil)
		applyRequestFields(response, request)
		return func() { saveResponse(ctx, store, request, run.id, run.created, response) }, nil
	}, func(ctx context.Context, background *gin.Context, err error) func() {
		response := responseShell(run.id, config.MapModel(request.Model), run.created, "failed")
		response["error"] = gin.H{"code": responsesErrorCode(err), "message": publicMessage(background, err.Error())}
		applyRequestFields(response, request)
		return func() { saveResponse(ctx, store, request, run.id, run.created, response) }
	})
	c.Header("X-Response-ID", run.id)
	c.JSON(http.StatusOK, fieldorder.Official("responses", shell))
}

// interruptedMessage is the error message recorded for background tasks interrupted by a service restart
const interruptedMessage = "The service restarted before this background task finished."

// failInterruptedResponses marks unfinished background responses from the previous run as failed
func failInterruptedResponses(store *requestdb.Store) {
	if store == nil {
		return
	}
	ctx := context.Background()
	responses, err := store.UnfinishedResponses(ctx)
	if err != nil {
		logging.Warn(logging.SourceService, "Failed to load unfinished background responses", "error", err)
		return
	}
	for _, stored := range responses {
		var response map[string]any
		if json.Unmarshal(stored.Response, &response) != nil {
			continue
		}
		response["status"] = "failed"
		protocol := "responses"
		if strings.HasPrefix(stored.ID, interactionIDPrefix) {
			protocol = "interactions"
			response["errors"] = []gin.H{{"code": "UNAVAILABLE", "message": interruptedMessage}}
		} else {
			response["error"] = gin.H{"code": "server_error", "message": interruptedMessage}
		}
		stored.Status = "failed"
		stored.Response, _ = json.Marshal(fieldorder.Official(protocol, response))
		if err := store.SaveResponse(ctx, stored); err != nil {
			logging.Warn(logging.SourceService, "Failed to save response", "response", stored.ID, "error", err)
		}
	}
}

// saveFailedResponse persists a response that ended in error
func saveFailedResponse(ctx context.Context, store *requestdb.Store, request ResponsesRequest, id string, created int64, failure gin.H) {
	if finishResponseJob(id) {
		return
	}
	response := responseShell(id, config.MapModel(request.Model), created, "failed")
	response["error"] = failure
	applyRequestFields(response, request)
	saveResponse(ctx, store, request, id, created, response)
}

// detachedWriter discards writes after client disconnect so background streaming responses can finish generating and save results
type detachedWriter struct {
	gin.ResponseWriter
	gone bool
}

// Write writes output, discarding after client disconnect
func (w *detachedWriter) Write(data []byte) (int, error) {
	if !w.gone {
		if _, err := w.ResponseWriter.Write(data); err != nil {
			w.gone = true
		}
	}
	return len(data), nil
}

// WriteString writes string output, discarding after client disconnect
func (w *detachedWriter) WriteString(data string) (int, error) {
	return w.Write([]byte(data))
}

// FlushError flushes output, becoming a no-op after client disconnect
func (w *detachedWriter) FlushError() error {
	if !w.gone && http.NewResponseController(w.ResponseWriter).Flush() != nil {
		w.gone = true
	}
	return nil
}

// Flush flushes output, becoming a no-op after client disconnect
func (w *detachedWriter) Flush() {
	_ = w.FlushError()
}

// responsesRun holds shared parameters for a Responses generation run
type responsesRun struct {
	id              string
	created         int64
	sessionKey      string
	policy          sessionPolicy
	rebuilt         *ResponsesRequest
	media           generationMedia
	thinkingLevel   gemini.ThinkingLevel
	bridge          ToolBridge
	includeThoughts bool
	turns           []historyTurn
}

// storedResponseOrNotFound loads a stored response or writes 404 if not found
func storedResponseOrNotFound(c *gin.Context, store *requestdb.Store, id string) (requestdb.StoredResponse, bool) {
	if store == nil {
		writeResponseNotFound(c, id)
		return requestdb.StoredResponse{}, false
	}
	stored, err := store.Response(c.Request.Context(), id)
	if errors.Is(err, requestdb.ErrNotFound) {
		writeResponseNotFound(c, id)
		return requestdb.StoredResponse{}, false
	}
	if err != nil {
		writeOpenAIError(c, http.StatusInternalServerError, "server_error", err.Error())
		return requestdb.StoredResponse{}, false
	}
	return stored, true
}

// writeResponseNotFound writes a 404 for a missing response
func writeResponseNotFound(c *gin.Context, id string) {
	writeOpenAIError(c, http.StatusNotFound, "not_found", fmt.Sprintf("Response with id '%s' not found.", id))
}

// responsePollInterval is the store polling interval when streaming an in-progress background response
const responsePollInterval = 500 * time.Millisecond

// ResponseRetrieveHandler returns a stored response object; when stream=true, waits for background completion and replays creation-time SSE events after starting_after
func ResponseRetrieveHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("response")
		stored, ok := storedResponseOrNotFound(c, store, id)
		if !ok {
			return
		}
		if stream, _ := strconv.ParseBool(c.Query("stream")); !stream {
			c.Data(http.StatusOK, "application/json; charset=utf-8", stored.Response)
			return
		}
		startingAfter := -1
		if raw := c.Query("starting_after"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 0 {
				writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "starting_after must be a non-negative integer")
				return
			}
			startingAfter = value
		}
		setSSEHeaders(c)
		stream, stop := startStreamWriter(c, openAIKeepalive, false)
		defer stop()
		if stored.Status != "queued" && stored.Status != "in_progress" {
			_ = replayResponse(c.Writer, stored, startingAfter)
			return
		}
		w, _, err := replayOpening(c.Writer, stored, startingAfter)
		if err != nil {
			return
		}
		stream.setPulse(w.progress)
		for stored.Status == "queued" || stored.Status == "in_progress" {
			select {
			case <-c.Request.Context().Done():
				return
			case <-time.After(responsePollInterval):
			}
			next, err := store.Response(c.Request.Context(), id)
			if err != nil {
				return
			}
			stored = next
		}
		var decoded map[string]any
		if err := json.Unmarshal(stored.Response, &decoded); err != nil {
			return
		}
		response, _ := ginValue(decoded).(gin.H)
		_ = w.replayOutput(response)
	}
}

// replayOpening emits opening events response.created and response.in_progress for a stored response and returns the writer and stored response object
func replayOpening(writer http.ResponseWriter, stored requestdb.StoredResponse, startingAfter int) (*responseSequenceWriter, gin.H, error) {
	var decoded map[string]any
	if err := json.Unmarshal(stored.Response, &decoded); err != nil {
		return nil, nil, err
	}
	response, _ := ginValue(decoded).(gin.H)
	running := maps.Clone(response)
	running["status"], running["output"], running["usage"], running["error"], running["completed_at"] = "in_progress", []any{}, nil, nil, nil
	created := running
	if stored.Background {
		created = maps.Clone(running)
		created["status"] = "queued"
	}
	model, _ := response["model"].(string)
	createdAt, _ := response["created_at"].(float64)
	w := &responseSequenceWriter{writer: writer, startAt: startingAfter + 1, responseID: stored.ID, model: model, created: int64(createdAt), outputIndexes: make(map[string]int)}
	if err := w.emit("response.created", gin.H{"response": created}); err != nil {
		return nil, nil, err
	}
	return w, response, w.emit("response.in_progress", gin.H{"response": running})
}

// replayResponse replays a stored response in creation-time SSE order: created, in_progress, output item events, and completed or failed
func replayResponse(writer http.ResponseWriter, stored requestdb.StoredResponse, startingAfter int) error {
	w, response, err := replayOpening(writer, stored, startingAfter)
	if err != nil {
		return err
	}
	return w.replayOutput(response)
}

// replayOutput emits output item events and completed or failed after the opening events of a stored response
func (w *responseSequenceWriter) replayOutput(response gin.H) error {
	if response["status"] == "failed" {
		return w.emit("response.failed", gin.H{"response": response})
	}
	return w.finishOutput(response)
}

// ginValue converts decoded JSON maps into gin.H and object slices into []gin.H for the streaming writer
func ginValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		object := make(gin.H, len(typed))
		for key, item := range typed {
			object[key] = ginValue(item)
		}
		return object
	case []any:
		objects := make([]gin.H, 0, len(typed))
		for _, item := range typed {
			object, ok := ginValue(item).(gin.H)
			if !ok {
				break
			}
			objects = append(objects, object)
		}
		if len(typed) > 0 && len(objects) == len(typed) {
			return objects
		}
		items := make([]any, len(typed))
		for index, item := range typed {
			items[index] = ginValue(item)
		}
		return items
	}
	return value
}

// ResponseDeleteHandler deletes a stored response and stops any in-flight background generation
func ResponseDeleteHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("response")
		if _, ok := storedResponseOrNotFound(c, store, id); !ok {
			return
		}
		cancelResponseJob(id)
		if _, err := store.DeleteResponse(c.Request.Context(), id); err != nil {
			writeOpenAIError(c, http.StatusInternalServerError, "server_error", err.Error())
			return
		}
		c.JSON(http.StatusOK, fieldorder.Official("responses", gin.H{"id": id, "object": "response", "deleted": true}))
	}
}

// ResponseCancelHandler cancels an in-progress background response and marks it cancelled, or returns finished responses unchanged
func ResponseCancelHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("response")
		stored, ok := storedResponseOrNotFound(c, store, id)
		if !ok {
			return
		}
		if !stored.Background {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "Only responses created with background=true can be cancelled.")
			return
		}
		if stored.Status != "queued" && stored.Status != "in_progress" {
			c.Data(http.StatusOK, "application/json; charset=utf-8", stored.Response)
			return
		}
		cancelResponseJob(id)
		var response map[string]any
		if err := json.Unmarshal(stored.Response, &response); err != nil {
			writeOpenAIError(c, http.StatusInternalServerError, "server_error", err.Error())
			return
		}
		response["status"] = "cancelled"
		encoded, _ := json.Marshal(fieldorder.Official("responses", response))
		stored.Status, stored.Response = "cancelled", encoded
		if err := store.SaveResponse(c.Request.Context(), stored); err != nil {
			writeOpenAIError(c, http.StatusInternalServerError, "server_error", err.Error())
			return
		}
		c.Data(http.StatusOK, "application/json; charset=utf-8", encoded)
	}
}

// responseItems returns the output items of a stored response
func responseItems(stored requestdb.StoredResponse) []json.RawMessage {
	var response struct {
		Output []json.RawMessage `json:"output"`
	}
	_ = json.Unmarshal(stored.Response, &response)
	return response.Output
}

// itemID returns the id field of an item
func itemID(raw json.RawMessage) string {
	var head struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(raw, &head)
	return head.ID
}

// rebuiltResponsesRequest returns a request combining stored prior history with the current input, and whether instructions differ from the most recent prior response (using previous_response_id chain, or all stored conversation responses when continuation is off; returns nil if unstored)
func rebuiltResponsesRequest(ctx context.Context, store *requestdb.Store, request ResponsesRequest, conversationID string) (*ResponsesRequest, bool) {
	if store == nil {
		return nil, false
	}
	var history []json.RawMessage
	var latest requestdb.StoredResponse
	switch {
	case request.PreviousResponseID != "":
		previous, err := store.Response(ctx, request.PreviousResponseID)
		if err != nil {
			return nil, false
		}
		history, latest = slices.Concat(responseChainItems(ctx, store, previous), responseItems(previous)), previous
	case conversationID != "" && !continueSession.Load():
		turns, _ := store.ConversationResponses(ctx, conversationID)
		if len(turns) == 0 {
			return nil, false
		}
		for _, turn := range turns {
			var input []json.RawMessage
			_ = json.Unmarshal(turn.Input, &input)
			history = append(append(history, input...), responseItems(turn)...)
		}
		latest = turns[len(turns)-1]
	default:
		return nil, false
	}
	var input []json.RawMessage
	_ = json.Unmarshal(responsesInputItems(request.Input, ""), &input)
	items, _ := json.Marshal(slices.Concat(history, input))
	rebuilt := request
	rebuilt.PreviousResponseID, rebuilt.Input = "", items
	var stored struct {
		Instructions string `json:"instructions"`
	}
	_ = json.Unmarshal(latest.Response, &stored)
	return &rebuilt, stored.Instructions != request.Instructions
}

// responseChainItems returns all input items for a response: inputs and outputs of each ancestor along the continuation chain plus the current input
func responseChainItems(ctx context.Context, store *requestdb.Store, stored requestdb.StoredResponse) []json.RawMessage {
	var items []json.RawMessage
	_ = json.Unmarshal(stored.Input, &items)
	segments := [][]json.RawMessage{items}
	seen := map[string]bool{stored.ID: true}
	for previous := stored.PreviousID; previous != "" && !seen[previous]; {
		seen[previous] = true
		parent, err := store.Response(ctx, previous)
		if err != nil {
			break
		}
		var input []json.RawMessage
		_ = json.Unmarshal(parent.Input, &input)
		segments = append(segments, responseItems(parent), input)
		previous = parent.PreviousID
	}
	slices.Reverse(segments)
	return slices.Concat(segments...)
}

// ResponseInputItemsHandler lists input items for a response paginated by after, before, limit, and order (returning an empty page for unknown cursors)
func ResponseInputItemsHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit := 20
		if raw := c.Query("limit"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > 100 {
				writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "limit must be between 1 and 100")
				return
			}
			limit = value
		}
		order := c.DefaultQuery("order", "desc")
		if order != "asc" && order != "desc" {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "order must be asc or desc")
			return
		}
		stored, ok := storedResponseOrNotFound(c, store, c.Param("response"))
		if !ok {
			return
		}
		items := responseChainItems(c.Request.Context(), store, stored)
		if order == "desc" {
			slices.Reverse(items)
		}
		start, end := 0, len(items)
		for _, cursor := range []string{"after", "before"} {
			value := c.Query(cursor)
			if value == "" {
				continue
			}
			index := slices.IndexFunc(items, func(item json.RawMessage) bool { return itemID(item) == value })
			if index < 0 {
				start, end = 0, 0
				break
			}
			if cursor == "after" {
				start = index + 1
			} else {
				end = index
			}
		}
		page := items[min(start, end):end]
		more := len(page) > limit
		if more && c.Query("before") != "" && c.Query("after") == "" {
			page = page[len(page)-limit:]
		} else if more {
			page = page[:limit]
		}
		list := gin.H{"object": "list", "data": page, "first_id": nil, "last_id": nil, "has_more": more}
		if len(page) > 0 {
			list["first_id"], list["last_id"] = itemID(page[0]), itemID(page[len(page)-1])
		}
		c.JSON(http.StatusOK, fieldorder.Official("responses", list))
	}
}

// ResponsesInputTokensHandler computes input tokens for a Responses request using the generation prompt encoding, counting active session context on continuation or stored prior context otherwise
func ResponsesInputTokensHandler(pool *balancer.AccountPool, store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		var request ResponsesRequest
		if err := decodeRequest(c, &request); err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if _, err := takeModelSuffix(&request.Model); err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		bindScope(c, pool, request.Model)
		if request.Model != "" {
			if err := modelKnown(c.Request.Context(), pool, request.Model); err != nil {
				writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
				return
			}
		}
		bridge, err := responsesToolBridge(request)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		conversationID, err := responsesConversationID(request.Conversation)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if err := continuationInputError("X-Conversation-ID", c.GetHeader("X-Conversation-ID")); err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		contextTokens, continuation := 0, false
		if key := conversationKey(request.PreviousResponseID, conversationID, c.GetHeader("X-Conversation-ID")); key != "" {
			if request.PreviousResponseID == "" {
				key, _ = conversations.resolveAlias(key)
			}
			if _, _, tokens, ok := conversations.get(key); ok {
				contextTokens, continuation = tokens, true
			} else if request.PreviousResponseID != "" || conversationID != "" {
				rebuilt, _ := rebuiltResponsesRequest(c.Request.Context(), store, request, conversationID)
				if rebuilt != nil {
					request = *rebuilt
				} else if request.PreviousResponseID != "" {
					writeResponseNotFound(c, request.PreviousResponseID)
					return
				}
			}
		} else if request.PreviousResponseID != "" || conversationID != "" {
			rebuilt, _ := rebuiltResponsesRequest(c.Request.Context(), store, request, conversationID)
			if rebuilt != nil {
				request = *rebuilt
			} else if request.PreviousResponseID != "" {
				writeResponseNotFound(c, request.PreviousResponseID)
				return
			}
		}
		if len(request.Input) == 0 {
			request.Input = json.RawMessage(`[]`)
		}
		prompt, files, err := buildResponsesPrompt(c, countClient(pool), request, continuation, bridge)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		c.JSON(http.StatusOK, fieldorder.Official("responses", gin.H{"object": "response.input_tokens", "input_tokens": contextTokens + tokencount.Content(prompt) + mediaTokens(files)}))
	}
}
