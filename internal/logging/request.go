package logging

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// StatusClientClosed is the status recorded when the client disconnects or cancels before completion.
const StatusClientClosed = 499

// Request states.
const (
	StateRunning   = "running"
	StateCompleted = "completed"
	StateToolCalls = "tool_calls"
	StateFailed    = "failed"
	StateCancelled = "cancelled"
)

// Stall diagnostic thresholds.
const (
	stallThreshold = 15 * time.Second
	stallRepeat    = 30 * time.Second
)

// requestPhase represents the current waiting stage of a request.
type requestPhase int

const (
	phaseQueued requestPhase = iota
	phasePreparing
	phaseAwaiting
	phaseStreaming
	phaseBackground
	phaseDone
)

// Usage holds token usage for a single request.
type Usage struct {
	InputTokens     int `json:"input_tokens"`
	ReasoningTokens int `json:"reasoning_tokens"`
	ReplyTokens     int `json:"reply_tokens"`
	OutputTokens    int `json:"output_tokens"`
	TotalTokens     int `json:"total_tokens"`
}

// Attempt records a single failed or superseded upstream attempt.
type Attempt struct {
	Account    string `json:"account"`
	Status     int    `json:"status"`
	Error      string `json:"error"`
	DurationMS int64  `json:"duration_ms"`
	// Hedge indicates a backup attempt started after first-event timeout; Superseded indicates cancellation after the other attempt produced the first event.
	Hedge      bool `json:"hedge,omitempty"`
	Superseded bool `json:"superseded,omitempty"`
}

// RequestInfo holds a request's stage, account, usage, and outcome.
type RequestInfo struct {
	ID             string    `json:"id"`
	ResponseID     string    `json:"response_id,omitempty"`
	ConversationID string    `json:"conversation_id,omitempty"`
	State          string    `json:"state"`
	Protocol       string    `json:"protocol,omitempty"`
	Method         string    `json:"method"`
	Path           string    `json:"path"`
	ClientIP       string    `json:"client_ip,omitempty"`
	Model          string    `json:"model,omitempty"`
	ProviderModel  string    `json:"provider_model,omitempty"`
	Thinking       string    `json:"thinking,omitempty"`
	Account        string    `json:"account,omitempty"`
	Stream         bool      `json:"stream"`
	Status         int       `json:"status,omitempty"`
	StartedAt      time.Time `json:"started_at"`
	DurationMS     int64     `json:"duration_ms"`
	QueueMS        int64     `json:"queue_ms,omitempty"`
	FirstEventMS   int64     `json:"first_event_ms,omitempty"`
	Stage          string    `json:"stage,omitempty"`
	Messages       int       `json:"messages,omitempty"`
	Media          int       `json:"media,omitempty"`
	Tools          int       `json:"tools,omitempty"`
	ToolCalls      int       `json:"tool_calls,omitempty"`
	FinishReason   string    `json:"finish_reason,omitempty"`
	Usage          *Usage    `json:"usage,omitempty"`
	Error          string    `json:"error,omitempty"`
	Attempts       []Attempt `json:"attempts,omitempty"`
	UpstreamBytes  int64     `json:"upstream_bytes,omitempty"`
	Heartbeats     int       `json:"heartbeats,omitempty"`
}

// Request tracks a public API request across all stages from ingress to completion.
type Request struct {
	mu             sync.Mutex
	info           RequestInfo
	started        time.Time
	cancel         context.CancelCauseFunc
	begun          bool
	phase          requestPhase
	failed         bool
	canceled       bool
	detached       bool
	detachedCancel context.CancelCauseFunc

	attemptStarted time.Time
	phaseStarted   time.Time
	lastEvent      time.Time
	lastEventKind  string
	lastRead       time.Time
	attemptBytes   int64
	stallLogged    time.Time
	stalled        bool
	finished       bool
	// failedUsage sums token usage across failed attempts.
	failedUsage Usage

	// parent is the original request for a hedge trace; owner is the original request taking over subsequent records once the hedge wins.
	parent *Request
	owner  atomic.Pointer[Request]
}

type requestContextKey struct{}

var active = struct {
	sync.Mutex
	requests map[string]*Request
}{requests: make(map[string]*Request)}

// NewRequest registers an incoming request and returns a context carrying the request tracker and cancellation function.
func NewRequest(parent context.Context, method string, path string, clientIP string) (*Request, context.Context) {
	ctx, cancel := context.WithCancelCause(parent)
	now := time.Now()
	request := &Request{
		info: RequestInfo{
			ID: newRequestID(), State: StateRunning, Method: method, Path: path,
			ClientIP: clientIP, StartedAt: now,
		},
		started: now, cancel: cancel, phaseStarted: now,
	}
	active.Lock()
	active.requests[request.info.ID] = request
	active.Unlock()
	return request, context.WithValue(ctx, requestContextKey{}, request)
}

// FromContext returns the request tracker from ctx, or nil if absent; methods on nil are no-ops.
func FromContext(ctx context.Context) *Request {
	if ctx == nil {
		return nil
	}
	request, _ := ctx.Value(requestContextKey{}).(*Request)
	return request
}

// WithRequest returns a context carrying request as its tracker.
func WithRequest(ctx context.Context, request *Request) context.Context {
	return context.WithValue(ctx, requestContextKey{}, request)
}

// Progress emits a progress log entry attributed to source with the request ID.
func (r *Request) Progress(level string, source string, message string, fields ...any) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.publishLocked(level, source, EventRequestProgress, message, Fields(fields...))
}

// self returns the active tracker: the original request once a hedge wins.
func (r *Request) self() *Request {
	if r == nil {
		return nil
	}
	if owner := r.owner.Load(); owner != nil {
		return owner
	}
	return r
}

// Hedge returns a tracker for a first-event hedge request, reusing the original request ID and info while tracking account, stage, and network counters separately.
func (r *Request) Hedge() *Request {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	return &Request{
		info:    RequestInfo{ID: r.info.ID, State: StateRunning, Protocol: r.info.Protocol, Model: r.info.Model, StartedAt: r.info.StartedAt},
		started: r.started, cancel: func(error) {}, begun: true, phaseStarted: now, parent: r,
	}
}

// AdoptHedge merges a winning hedge's trace into the original request: if reason is non-empty, records the original attempt as superseded; copies account, stage, network counters, and first-event timing from the hedge and routes subsequent hedge logs to the original request.
func (r *Request) AdoptHedge(hedge *Request, reason string) {
	if r == nil || hedge == nil {
		return
	}
	hedge.mu.Lock()
	defer hedge.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if reason != "" {
		r.info.Attempts = append(r.info.Attempts, Attempt{
			Account: r.info.Account, Status: StatusClientClosed, Error: reason, DurationMS: time.Since(r.attemptStarted).Milliseconds(), Superseded: true,
		})
	}
	r.info.Account, r.info.Stage, r.info.Thinking, r.info.Media = hedge.info.Account, hedge.info.Stage, hedge.info.Thinking, hedge.info.Media
	r.info.Heartbeats, r.info.UpstreamBytes = hedge.info.Heartbeats, r.info.UpstreamBytes+hedge.info.UpstreamBytes
	r.info.FirstEventMS = hedge.info.FirstEventMS
	r.attemptStarted, r.attemptBytes, r.lastRead = hedge.attemptStarted, hedge.attemptBytes, hedge.lastRead
	r.lastEvent, r.lastEventKind = hedge.lastEvent, hedge.lastEventKind
	r.phase, r.phaseStarted, r.stallLogged, r.stalled = hedge.phase, hedge.phaseStarted, time.Time{}, false
	hedge.owner.Store(r)
}

// HedgeSuperseded records a hedge attempt canceled after the primary attempt produced the first event.
func (r *Request) HedgeSuperseded(account string, duration time.Duration, reason string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.info.Attempts = append(r.info.Attempts, Attempt{
		Account: account, Status: StatusClientClosed, Error: reason, DurationMS: duration.Milliseconds(), Hedge: true, Superseded: true,
	})
}

// ID returns the request ID.
func (r *Request) ID() string {
	if r == nil {
		return ""
	}
	return r.info.ID
}

// Begin records the protocol, model, and input summary for a generation request and emits a request-started log.
func (r *Request) Begin(protocol string, model string, stream bool, messages int, tools int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.begun = true
	r.info.Protocol, r.info.Model, r.info.Stream = protocol, model, stream
	r.info.Messages, r.info.Tools = messages, tools
	r.phase, r.phaseStarted = phaseQueued, time.Now()
	fields := []any{"", protocol, "", model, "stream", stream, "messages", messages}
	if tools > 0 {
		fields = append(fields, "tools", tools)
	}
	r.publishLocked("INFO", SourceRequest, EventRequestStarted, "request started", Fields(fields...))
	r.mu.Unlock()
}

// SetMedia records the number of media attachments uploaded for the request.
func (r *Request) SetMedia(count int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.Media = count
	r.mu.Unlock()
}

// SetResponseID records the protocol response ID.
func (r *Request) SetResponseID(responseID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.info.ResponseID = responseID
	r.mu.Unlock()
}

// AccountReady records that an account request slot was acquired and an upstream attempt has started.
func (r *Request) AccountReady(account string, model string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.info.Account = account
	if r.info.QueueMS == 0 {
		r.info.QueueMS = now.Sub(r.started).Milliseconds()
	}
	r.attemptStarted, r.attemptBytes, r.lastRead = now, 0, time.Time{}
	r.lastEvent, r.lastEventKind = time.Time{}, ""
	r.info.Heartbeats = 0
	r.setPhaseLocked(phasePreparing, now)
	fields := []any{"model", model}
	if waited := now.Sub(r.started); waited >= time.Second {
		fields = append(fields, "queued", waited)
	}
	if len(r.info.Attempts) > 0 {
		fields = append(fields, "attempt", len(r.info.Attempts)+1)
	}
	r.publishLocked("INFO", account, EventRequestProgress, "account started", Fields(fields...))
}

// Stage logs an upstream preparation stage such as media upload or terms acceptance.
func (r *Request) Stage(stage string, fields ...any) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.info.Stage = stage
	r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, stage, Fields(fields...))
}

// SetThinking records the web thinking level selected from the account's model catalog.
func (r *Request) SetThinking(level string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.Thinking = level
	r.mu.Unlock()
}

// SetStage updates the current stage name without logging; used by stall diagnostics and cancellation logs.
func (r *Request) SetStage(stage string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.Stage = stage
	r.mu.Unlock()
}

// UpstreamResponse records that response headers were received for a generation request.
func (r *Request) UpstreamResponse(status int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if r.stalled {
		r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "request preparation finished", Fields("wait", now.Sub(r.phaseStarted), "status", status))
		r.stalled = false
	}
	r.info.Stage = "awaiting model output"
	r.setPhaseLocked(phaseAwaiting, now)
}

// UpstreamRead records bytes read from the upstream response.
func (r *Request) UpstreamRead(n int) {
	if r = r.self(); r == nil || n <= 0 {
		return
	}
	r.mu.Lock()
	r.info.UpstreamBytes += int64(n)
	r.attemptBytes += int64(n)
	r.lastRead = time.Now()
	r.mu.Unlock()
}

// UpstreamHeartbeat records a heartbeat frame received while waiting upstream.
func (r *Request) UpstreamHeartbeat() {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.Heartbeats++
	r.mu.Unlock()
}

// UpstreamEvent records a decoded semantic event (kind is thought, text, code, media, etc.).
func (r *Request) UpstreamEvent(kind string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if r.info.FirstEventMS == 0 {
		r.info.FirstEventMS = max(1, now.Sub(r.started).Milliseconds())
	}
	switch {
	case r.phase == phaseAwaiting || r.phase == phasePreparing:
		r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "first output received", Fields("", eventName(kind), "wait", now.Sub(r.attemptStarted)))
	case r.stalled:
		r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "model output resumed", Fields("wait", now.Sub(r.lastEvent), "event", eventName(kind)))
	}
	r.stallLogged, r.stalled = time.Time{}, false
	r.lastEvent, r.lastEventKind = now, kind
	r.info.Stage = "receiving output"
	if r.phase != phaseStreaming {
		r.setPhaseLocked(phaseStreaming, now)
	}
}

// Background records that generation moved to the background and the service began polling for the result.
func (r *Request) Background(kind string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.info.Stage = "background generation"
	r.setPhaseLocked(phaseBackground, time.Now())
	r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "moved to background generation", Fields("", kind))
}

// AttemptFailed records a failed upstream attempt; retry indicates switching to another account.
func (r *Request) AttemptFailed(account string, status int, err error, retry bool) {
	if r == nil || err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	message := SanitizeError(err.Error())
	duration := time.Duration(0)
	if !r.attemptStarted.IsZero() {
		duration = time.Since(r.attemptStarted)
	}
	r.info.Attempts = append(r.info.Attempts, Attempt{Account: account, Status: status, Error: message, DurationMS: duration.Milliseconds()})
	if retry {
		r.setPhaseLocked(phaseQueued, time.Now())
		r.publishLocked("WARN", account, EventRequestProgress, "account failover", Fields("model", r.info.Model, "status", status, "elapsed", duration, "reason", message))
	}
}

// SetUsage records token usage as the final reply usage plus the sum of prior failed attempts.
func (r *Request) SetUsage(input int, reasoning int, reply int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	usage := r.failedUsage.plus(input, reasoning, reply)
	r.info.Usage = &usage
	r.mu.Unlock()
}

// AddAttemptUsage accumulates token usage from a failed attempt and updates the request usage.
func (r *Request) AddAttemptUsage(input int, reasoning int, reply int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.failedUsage = r.failedUsage.plus(input, reasoning, reply)
	usage := r.failedUsage
	r.info.Usage = &usage
	r.mu.Unlock()
}

// plus returns usage with one attempt's token counts added.
func (u Usage) plus(input int, reasoning int, reply int) Usage {
	u.InputTokens += input
	u.ReasoningTokens += reasoning
	u.ReplyTokens += reply
	u.OutputTokens += reasoning + reply
	u.TotalTokens += input + reasoning + reply
	return u
}

// SetResult records the actual upstream model, conversation ID, and finish reason.
func (r *Request) SetResult(providerModel string, conversationID string, finishReason string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.info.ProviderModel, r.info.ConversationID = providerModel, conversationID
	if finishReason != "" {
		r.info.FinishReason = finishReason
	}
	r.mu.Unlock()
}

// SetToolCalls records the number of function calls in this output.
func (r *Request) SetToolCalls(count int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.info.ToolCalls = count
	r.mu.Unlock()
}

// Fail records the final failure status and error reason for the request.
func (r *Request) Fail(status int, message string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.failed = true
	r.info.Status = status
	r.info.Error = SanitizeError(message)
	r.mu.Unlock()
}

// ErrCancelled is the cancellation cause when a request is canceled by the service administrator.
var ErrCancelled = errors.New("request cancelled by the service administrator")

// Cancel cancels the request.
func (r *Request) Cancel() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.canceled = true
	detachedCancel := r.detachedCancel
	r.mu.Unlock()
	r.cancel(ErrCancelled)
	if detachedCancel != nil {
		detachedCancel(ErrCancelled)
	}
}

// Detach marks the request as detached from the client connection so it completes normally even if the client disconnects, while admin cancellation still cancels the detached context via cancel.
func (r *Request) Detach(cancel context.CancelCauseFunc) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.detached = true
	r.detachedCancel = cancel
	r.mu.Unlock()
}

// Begun reports whether the request is a generation request.
func (r *Request) Begun() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.begun
}

// Snapshot returns the current request info.
func (r *Request) Snapshot() RequestInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotLocked(time.Now())
}

// Finish finalizes the request with the HTTP status and recorded outcome and emits the completion log; clientGone indicates the client disconnected.
func (r *Request) Finish(httpStatus int, clientGone bool) RequestInfo {
	r.mu.Lock()
	if r.finished {
		info := r.snapshotLocked(time.Now())
		r.mu.Unlock()
		return info
	}
	r.finished = true
	now := time.Now()
	switch {
	case clientGone && !r.detached && (!r.failed || r.info.Status == StatusClientClosed) || r.canceled:
		r.info.State, r.info.Status = StateCancelled, StatusClientClosed
	case r.failed || httpStatus >= 400:
		r.info.State = StateFailed
		if r.info.Status == 0 {
			r.info.Status = httpStatus
		}
	case r.info.ToolCalls > 0:
		r.info.State, r.info.Status = StateToolCalls, httpStatus
	default:
		r.info.State, r.info.Status = StateCompleted, httpStatus
	}
	stage := r.info.Stage
	r.phase = phaseDone
	r.info.Stage = ""
	info := r.snapshotLocked(now)
	if r.begun {
		level, message, fields := finishMessage(info, stage)
		r.publishLocked(level, r.sourceLocked(), EventRequestFinished, message, fields)
	}
	begun := r.begun
	r.mu.Unlock()
	active.Lock()
	delete(active.requests, info.ID)
	active.Unlock()
	if begun {
		recent.Lock()
		recent.requests = append(recent.requests, info)
		if len(recent.requests) > recentLimit {
			recent.requests = recent.requests[len(recent.requests)-recentLimit:]
		}
		recent.Unlock()
	}
	r.cancel(nil)
	return info
}

// finishMessage returns the log level, message name, and fields for the request-finished log.
func finishMessage(info RequestInfo, stage string) (string, string, []Field) {
	duration := time.Duration(info.DurationMS) * time.Millisecond
	fields := []any{"", info.Status, "", info.Model, "", duration}
	switch info.State {
	case StateCancelled:
		if stage != "" {
			fields = append(fields, "stage", stage)
		}
		return "WARN", "request cancelled", Fields(fields...)
	case StateFailed:
		if info.Error != "" {
			fields = append(fields, "reason", info.Error)
		}
		if info.Status < 500 {
			return "WARN", "request failed", Fields(fields...)
		}
		return "ERROR", "request failed", Fields(fields...)
	}
	if info.Usage != nil {
		usage := fmt.Sprintf("in %d · reply %d", info.Usage.InputTokens, info.Usage.ReplyTokens)
		if info.Usage.ReasoningTokens > 0 {
			usage = fmt.Sprintf("in %d · thought %d · reply %d", info.Usage.InputTokens, info.Usage.ReasoningTokens, info.Usage.ReplyTokens)
		}
		fields = append(fields, "", usage)
		if seconds := duration.Seconds(); seconds > 0 {
			fields = append(fields, "", fmt.Sprintf("%.1f tokens/s", float64(info.Usage.OutputTokens)/seconds))
		}
	}
	if info.Thinking != "" {
		fields = append(fields, "thinking", info.Thinking)
	}
	if info.ToolCalls > 0 {
		fields = append(fields, "toolCalls", info.ToolCalls)
	}
	if info.ProviderModel != "" && info.ProviderModel != info.Model {
		fields = append(fields, "providerModel", info.ProviderModel)
	}
	return "INFO", "request completed", Fields(fields...)
}

func (r *Request) snapshotLocked(now time.Time) RequestInfo {
	info := r.info
	info.DurationMS = now.Sub(r.started).Milliseconds()
	info.Attempts = append([]Attempt(nil), r.info.Attempts...)
	if r.info.Usage != nil {
		usage := *r.info.Usage
		info.Usage = &usage
	}
	return info
}

func (r *Request) sourceLocked() string {
	if r.info.Account != "" {
		return r.info.Account
	}
	return SourceRequest
}

func (r *Request) setPhaseLocked(phase requestPhase, now time.Time) {
	r.phase, r.phaseStarted = phase, now
	r.stallLogged, r.stalled = time.Time{}, false
}

func (r *Request) publishLocked(level string, source string, name string, message string, fields []Field) {
	if !Enabled(Level(level)) {
		return
	}
	var info RequestInfo
	if r.parent != nil {
		r.parent.mu.Lock()
		info = r.parent.snapshotLocked(time.Now())
		r.parent.mu.Unlock()
	} else {
		info = r.snapshotLocked(time.Now())
	}
	Publish(Event{Level: level, Source: source, Message: message, Fields: fields, Event: name, Request: &info})
}

// watch logs stall diagnostics when a request remains in a phase longer than the threshold.
func (r *Request) watch(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.begun || r.finished {
		return
	}
	since := r.phaseStarted
	if r.phase == phaseStreaming {
		since = r.lastEvent
	}
	waited := now.Sub(since)
	if waited < stallThreshold || r.phase == phaseBackground {
		return
	}
	if !r.stallLogged.IsZero() && now.Sub(r.stallLogged) < stallRepeat {
		return
	}
	r.stallLogged, r.stalled = now, true
	waited = waited.Truncate(time.Second)
	network := []any{"heartbeats", r.info.Heartbeats, "networkBytes", r.attemptBytes}
	if !r.lastRead.IsZero() {
		network = append(network, "lastNetwork", now.Sub(r.lastRead).Truncate(100*time.Millisecond))
	}
	var message string
	var fields []any
	switch r.phase {
	case phaseQueued:
		message, fields = "waiting for available account", []any{"waited", waited, "stage", r.stageOr("select account"), "model", r.info.Model}
	case phasePreparing:
		message, fields = "waiting on request preparation", []any{"waited", waited, "stage", r.stageOr("send generation request"), "model", r.info.Model}
	case phaseAwaiting:
		message, fields = "awaiting model output", append([]any{"waited", waited, "model", r.info.Model}, network...)
	case phaseStreaming:
		message, fields = "waiting for continued model output", append([]any{"waited", waited, "lastEvent", eventName(r.lastEventKind)}, network...)
	default:
		return
	}
	r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, message, Fields(fields...))
}

func (r *Request) stageOr(fallback string) string {
	if r.info.Stage != "" {
		return r.info.Stage
	}
	return fallback
}

// ActiveRequests returns active generation requests sorted by start time.
func ActiveRequests() []RequestInfo {
	active.Lock()
	requests := make([]*Request, 0, len(active.requests))
	for _, request := range active.requests {
		requests = append(requests, request)
	}
	active.Unlock()
	result := make([]RequestInfo, 0, len(requests))
	for _, request := range requests {
		if request.Begun() {
			result = append(result, request.Snapshot())
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].StartedAt.Before(result[j].StartedAt) })
	return result
}

// recentLimit is the number of recently finished generation requests retained.
const recentLimit = 20

// recent stores recently finished generation requests in completion order.
var recent struct {
	sync.Mutex
	requests []RequestInfo
}

// RecentRequests returns recently finished generation requests, newest first.
func RecentRequests() []RequestInfo {
	recent.Lock()
	defer recent.Unlock()
	result := make([]RequestInfo, len(recent.requests))
	for index, info := range recent.requests {
		result[len(result)-1-index] = info
	}
	return result
}

// ActiveCount returns the number of active generation requests.
func ActiveCount() int {
	return len(ActiveRequests())
}

// CancelRequest cancels the specified active request.
func CancelRequest(id string) bool {
	active.Lock()
	request := active.requests[id]
	active.Unlock()
	if request == nil {
		return false
	}
	request.Cancel()
	return true
}

// Watch checks the stall status of active requests every second until ctx is canceled.
func Watch(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			active.Lock()
			requests := make([]*Request, 0, len(active.requests))
			for _, request := range active.requests {
				requests = append(requests, request)
			}
			active.Unlock()
			for _, request := range requests {
				request.watch(now)
			}
		}
	}
}

func eventName(kind string) string {
	switch kind {
	case "thought":
		return "thought"
	case "text":
		return "text"
	case "code":
		return "code"
	case "media":
		return "media"
	case "image_progress":
		return "image_progress"
	case "":
		return "none"
	}
	return kind
}

func newRequestID() string {
	var value [6]byte
	_, _ = rand.Read(value[:])
	return "req_" + hex.EncodeToString(value[:])
}

// Truncate truncates text to limit runes.
func Truncate(text string, limit int) string {
	text = strings.TrimSpace(text)
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit]) + "…"
}
