package logging

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// StatusClientClosed is recorded when the client disconnects before completion or the request is cancelled.
const StatusClientClosed = 499

// Request states.
const (
	StateRunning   = "running"
	StateCompleted = "completed"
	StateToolCalls = "tool_calls"
	StateFailed    = "failed"
	StateCancelled = "cancelled"
)

// Wait diagnostic thresholds.
const (
	stallThreshold = 15 * time.Second
	stallRepeat    = 30 * time.Second
)

// requestPhase identifies the current wait phase of a request.
type requestPhase int

const (
	phaseQueued requestPhase = iota
	phasePreparing
	phaseAwaiting
	phaseStreaming
	phaseBackground
	phaseDone
)

// Usage holds token usage for a request; AfterFirstTokens is the number of output tokens arriving after the first upstream chunk.
type Usage struct {
	InputTokens      int `json:"input_tokens"`
	ReasoningTokens  int `json:"reasoning_tokens"`
	ReplyTokens      int `json:"reply_tokens"`
	OutputTokens     int `json:"output_tokens"`
	AfterFirstTokens int `json:"after_first_tokens,omitempty"`
	TotalTokens      int `json:"total_tokens"`
}

// Attempt represents a single unsuccessful upstream attempt.
type Attempt struct {
	Account    string `json:"account"`
	Status     int    `json:"status"`
	Error      string `json:"error"`
	DurationMS int64  `json:"duration_ms"`
	// Hedge indicates a backup attempt launched after first-event timeout; Superseded indicates cancellation after the other branch returned a first event first.
	Hedge      bool `json:"hedge,omitempty"`
	Superseded bool `json:"superseded,omitempty"`
	// FailureSource records the origin of a deterministic failure response triggered by this attempt.
	FailureSource string `json:"failure_source,omitempty"`
}

// UpstreamText holds body timing observations for the primary candidate of a successful attempt; timestamps are relative to request start and counts exclude the first chunk.
type UpstreamText struct {
	FirstMS                   int64 `json:"first_ms"`
	LastMS                    int64 `json:"last_ms"`
	SpanUS                    int64 `json:"span_us"`
	AfterFirstEstimatedTokens int   `json:"after_first_estimated_tokens"`
	AfterFirstBytes           int   `json:"after_first_bytes"`
}

// RequestInfo holds the phase, account, usage, and outcome of a request.
type RequestInfo struct {
	ID                  string    `json:"id"`
	ResponseID          string    `json:"response_id,omitempty"`
	ConversationID      string    `json:"conversation_id,omitempty"`
	State               string    `json:"state"`
	Protocol            string    `json:"protocol,omitempty"`
	Method              string    `json:"method"`
	Path                string    `json:"path"`
	ClientIP            string    `json:"client_ip,omitempty"`
	Model               string    `json:"model,omitempty"`
	ProviderModel       string    `json:"provider_model,omitempty"`
	Thinking            string    `json:"thinking,omitempty"`
	Account             string    `json:"account,omitempty"`
	APIKey              string    `json:"api_key,omitempty"`
	APIKeyMask          string    `json:"api_key_mask,omitempty"`
	Stream              bool      `json:"stream"`
	Status              int       `json:"status,omitempty"`
	StartedAt           time.Time `json:"started_at"`
	DurationMS          int64     `json:"duration_ms"`
	QueueMS             int64     `json:"queue_ms,omitempty"`
	FirstEventMS        int64     `json:"first_event_ms,omitempty"`
	AttemptFirstEventMS int64     `json:"attempt_first_event_ms,omitempty"`
	Stage               string    `json:"stage,omitempty"`
	Messages            int       `json:"messages,omitempty"`
	Media               int       `json:"media,omitempty"`
	Tools               int       `json:"tools,omitempty"`
	LocalMCP            bool      `json:"local_mcp,omitempty"`
	ToolCalls           int       `json:"tool_calls,omitempty"`
	FinishReason        string    `json:"finish_reason,omitempty"`
	Usage               *Usage    `json:"usage,omitempty"`
	Error               string    `json:"error,omitempty"`
	FailureSource       string    `json:"failure_source,omitempty"`
	ContinuationMode    string    `json:"continuation_mode,omitempty"`
	RebuildReason       string    `json:"rebuild_reason,omitempty"`
	Attempts            []Attempt `json:"attempts,omitempty"`
	UpstreamBytes       int64     `json:"upstream_bytes,omitempty"`
	Heartbeats          int       `json:"heartbeats,omitempty"`
	SentPromptBytes     int       `json:"sent_prompt_bytes,omitempty"`

	UpstreamText *UpstreamText `json:"upstream_text,omitempty"`
}

// Request tracks a public API request across its full lifecycle from ingress to completion.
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
	results        int // Multiple generations in a single request (e.g. n > 1) cannot represent the whole request with one body sample.
	// failedUsage accumulates token usage from failed attempts.
	failedUsage Usage
	// afterFirstTokens is the number of output tokens arriving after the first upstream chunk in the final attempt.
	afterFirstTokens int

	// parent is the original request for a hedge tracker; owner is the original request that adopted a winning hedge.
	parent *Request
	owner  atomic.Pointer[Request]
}

type requestContextKey struct{}

var active = struct {
	sync.Mutex
	requests map[string]*Request
}{requests: make(map[string]*Request)}

// NewRequest registers an incoming request and returns a context with the request tracker and cancel function.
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

// WithRequest returns a context carrying the given request tracker.
func WithRequest(ctx context.Context, request *Request) context.Context {
	return context.WithValue(ctx, requestContextKey{}, request)
}

// APIKeyID returns an irreversible identifier for an API key, or empty string if key is empty.
func APIKeyID(key string) string {
	if key == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:8])
}

// MaskAPIKey returns a masked display string for an API key: bullets plus the last 4 characters (or half if shorter than 8), or empty if key is empty.
func MaskAPIKey(key string) string {
	if key == "" {
		return ""
	}
	runes := []rune(key)
	return "••••" + string(runes[len(runes)-min(4, len(runes)/2):])
}

// SetAPIKey records the irreversible ID and display mask of the API key used by the request.
func (r *Request) SetAPIKey(id, mask string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.info.APIKey = id
	r.info.APIKeyMask = mask
	r.mu.Unlock()
}

// APIKey returns the irreversible ID and display mask of the API key used by the request.
func (r *Request) APIKey() (string, string) {
	if r == nil {
		return "", ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.info.APIKey, r.info.APIKeyMask
}

// SetLocalMCP records whether the request mounted local tools via Gemini's Custom MCP channel.
func (r *Request) SetLocalMCP(used bool) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.LocalMCP = used
	r.mu.Unlock()
}

// Progress emits a progress log entry tagged with the request ID under source.
func (r *Request) Progress(level string, source string, message string, fields ...any) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.publishLocked(level, source, EventRequestProgress, message, Fields(fields...))
}

// self returns the active tracker: the original request once a hedge has won.
func (r *Request) self() *Request {
	if r == nil {
		return nil
	}
	if owner := r.owner.Load(); owner != nil {
		return owner
	}
	return r
}

// Hedge creates a tracker for a first-event hedge attempt; logs share the original request ID and status while account, stage, and network counters stay isolated on the hedge.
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

// AdoptHedge merges a winning hedge tracker into the original request: if reason is non-empty, the original attempt is recorded as superseded with that reason, and subsequent hedge logs write to the original request.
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
	r.info.AttemptFirstEventMS = hedge.info.AttemptFirstEventMS
	r.attemptStarted, r.attemptBytes, r.lastRead = hedge.attemptStarted, hedge.attemptBytes, hedge.lastRead
	r.lastEvent, r.lastEventKind = hedge.lastEvent, hedge.lastEventKind
	r.phase, r.phaseStarted, r.stallLogged, r.stalled = hedge.phase, hedge.phaseStarted, time.Time{}, false
	hedge.owner.Store(r)
}

// HedgeSuperseded records a hedge attempt that was cancelled after the primary attempt returned a first event first.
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

// Begin records the protocol, model, and input summary for a generation request and emits the request-started log.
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

// SetMedia records the number of uploaded attachments for this request.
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

// AccountReady records that an account slot was acquired and an upstream attempt is starting.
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
	r.info.AttemptFirstEventMS = 0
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

// Stage records an upstream preparation stage such as attachment upload or terms acceptance.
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

// SetStage records the current stage name silently for use by stall diagnostics and cancellation logs.
func (r *Request) SetStage(stage string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.Stage = stage
	r.mu.Unlock()
}

// UpstreamResponse records that the generation request received upstream response headers.
func (r *Request) UpstreamResponse(status int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if r.stalled {
		r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "request preparation finished", Fields("waited", now.Sub(r.phaseStarted), "status", status))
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

// UpstreamEvent records a decoded semantic event such as thought, text, code, or media.
func (r *Request) UpstreamEvent(kind string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	offsetMS := max(1, now.Sub(r.started).Milliseconds())
	if r.info.FirstEventMS == 0 {
		r.info.FirstEventMS = offsetMS
	}
	if r.info.AttemptFirstEventMS == 0 {
		r.info.AttemptFirstEventMS = offsetMS
	}
	switch {
	case r.phase == phaseAwaiting || r.phase == phasePreparing:
		r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "first output received", Fields("", eventName(kind), "waited", now.Sub(r.attemptStarted)))
	case r.stalled:
		r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "model resumed output", Fields("waited", now.Sub(r.lastEvent), "event", eventName(kind)))
	}
	r.stallLogged, r.stalled = time.Time{}, false
	r.lastEvent, r.lastEventKind = now, kind
	r.info.Stage = "receiving output"
	if r.phase != phaseStreaming {
		r.setPhaseLocked(phaseStreaming, now)
	}
}

// Background records that generation moved to the background and the service is polling for the artifact.
func (r *Request) Background(kind string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.info.Stage = "background generation"
	r.setPhaseLocked(phaseBackground, time.Now())
	r.publishLocked("INFO", r.sourceLocked(), EventRequestProgress, "switched to background generation", Fields("", kind))
}

type failureOrigin interface {
	FailureOrigin() string
}

func errorFailureSource(err error) string {
	var origin failureOrigin
	if errors.As(err, &origin) {
		return origin.FailureOrigin()
	}
	return ""
}

// AttemptFailed records a failed upstream attempt.
func (r *Request) AttemptFailed(account string, status int, err error) {
	if r == nil || err == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	message := SanitizeError(err.Error())
	source := errorFailureSource(err)
	duration := time.Duration(0)
	if !r.attemptStarted.IsZero() {
		duration = time.Since(r.attemptStarted)
	}
	r.info.Attempts = append(r.info.Attempts, Attempt{Account: account, Status: status, Error: message, DurationMS: duration.Milliseconds(), FailureSource: source})
	if source != "" {
		r.info.FailureSource = source
	}
}

// RetryLastAttempt emits a retry progress log when another account is acquired after a failed attempt.
// Caller guarantees AttemptFailed was called beforehand.
func (r *Request) RetryLastAttempt() {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	last := r.info.Attempts[len(r.info.Attempts)-1]
	r.info.AttemptFirstEventMS = 0
	r.setPhaseLocked(phaseQueued, time.Now())
	r.publishLocked("WARN", last.Account, EventRequestProgress, "attempt failed, retrying", Fields("model", r.info.Model, "status", last.Status, "duration", time.Duration(last.DurationMS)*time.Millisecond, "reason", last.Error))
}

// SetUsage records token usage as the final response usage plus accumulated usage from prior failed attempts.
func (r *Request) SetUsage(input int, reasoning int, reply int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	usage := r.failedUsage.plus(input, reasoning, reply)
	usage.AfterFirstTokens = r.afterFirstTokens
	r.info.Usage = &usage
	r.mu.Unlock()
}

// SetUpstreamText stores only counts and timings, not body text; bursts shorter than 1 ms do not extrapolate a rate.
func (r *Request) SetUpstreamText(first, last time.Time, tokens, bytes int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if first.IsZero() || first.Before(r.started) || last.Before(first) {
		return
	}
	sample := &UpstreamText{
		FirstMS: first.Sub(r.started).Milliseconds(),
		LastMS:  last.Sub(r.started).Milliseconds(),
		SpanUS:  last.Sub(first).Microseconds(),
	}
	if sample.SpanUS >= 1000 && bytes > 0 {
		sample.AfterFirstEstimatedTokens = max(0, tokens)
		sample.AfterFirstBytes = bytes
	}
	r.info.UpstreamText = sample
}

// SetAfterFirstTokens records output tokens arriving after the first upstream chunk in the final attempt.
func (r *Request) SetAfterFirstTokens(tokens int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.afterFirstTokens = max(0, tokens)
	if r.info.Usage != nil {
		r.info.Usage.AfterFirstTokens = r.afterFirstTokens
	}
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

// plus returns the usage with one additional attempt's tokens added.
func (u Usage) plus(input int, reasoning int, reply int) Usage {
	u.InputTokens += input
	u.ReasoningTokens += reasoning
	u.ReplyTokens += reply
	u.OutputTokens += reasoning + reply
	u.TotalTokens += input + reasoning + reply
	return u
}

// SetResult records the actual upstream provider model, conversation ID, and finish reason.
func (r *Request) SetResult(providerModel string, conversationID string, finishReason string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.results++
	r.info.ProviderModel, r.info.ConversationID = providerModel, conversationID
	if finishReason != "" {
		r.info.FinishReason = finishReason
	}
	r.mu.Unlock()
}

// SetToolCalls records the number of function calls emitted in this response.
func (r *Request) SetToolCalls(count int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.info.ToolCalls = count
	r.mu.Unlock()
}

// SetFailureSource records the source of a deterministic failure response for the request.
func (r *Request) SetFailureSource(source string) {
	if r == nil || source == "" {
		return
	}
	r.mu.Lock()
	r.info.FailureSource = source
	r.mu.Unlock()
}

// SetContinuation records the session continuation mode and rebuild reason for the request.
func (r *Request) SetContinuation(mode string, reason string) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	if mode != "" {
		r.info.ContinuationMode = mode
	}
	if reason != "" {
		r.info.RebuildReason = reason
	}
	r.mu.Unlock()
}

// SetSentPromptBytes records the number of prompt bytes actually sent upstream.
func (r *Request) SetSentPromptBytes(bytes int) {
	if r = r.self(); r == nil {
		return
	}
	r.mu.Lock()
	r.info.SentPromptBytes = max(0, bytes)
	r.mu.Unlock()
}

// Fail records the final failure status and reason for the request.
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

// ErrCancelled is the request context cancellation cause when cancelled by an administrator.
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

// Detach marks the request as detached from the client connection so it completes independently; cancel is invoked if an administrator cancels it.
func (r *Request) Detach(cancel context.CancelCauseFunc) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.detached = true
	r.detachedCancel = cancel
	r.mu.Unlock()
}

// Begun reports whether the request was started as a generation request.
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

// Finish finalizes the request based on HTTP status and recorded outcome and emits the finish log; clientGone indicates client disconnect.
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

// finishMessage returns the log level, message, and fields for a finished request.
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
		usage := fmt.Sprintf("input %d · reply %d", info.Usage.InputTokens, info.Usage.ReplyTokens)
		if info.Usage.ReasoningTokens > 0 {
			usage = fmt.Sprintf("input %d · reasoning %d · reply %d", info.Usage.InputTokens, info.Usage.ReasoningTokens, info.Usage.ReplyTokens)
		}
		fields = append(fields, "", usage)
	}
	if sample := info.UpstreamText; sample != nil && info.State == StateCompleted {
		fields = append(fields, "upstream_first_text", time.Duration(sample.FirstMS)*time.Millisecond,
			"post_text_tail", time.Duration(max(0, info.DurationMS-sample.LastMS))*time.Millisecond)
		if seconds := float64(sample.SpanUS) / 1e6; sample.SpanUS >= 1000 && sample.AfterFirstBytes > 0 {
			if sample.AfterFirstEstimatedTokens > 0 {
				fields = append(fields, "upstream_text_est_rate", fmt.Sprintf("%.1f tokens/s", float64(sample.AfterFirstEstimatedTokens)/seconds))
			}
			fields = append(fields, "upstream_text_rate", fmt.Sprintf("%.1f B/s", float64(sample.AfterFirstBytes)/seconds))
		}
	}
	if info.Thinking != "" {
		fields = append(fields, "thinking", info.Thinking)
	}
	if info.ToolCalls > 0 {
		fields = append(fields, "tool_calls", info.ToolCalls)
	}
	if info.ProviderModel != "" && info.ProviderModel != info.Model {
		fields = append(fields, "provider_model", info.ProviderModel)
	}
	return "INFO", "request finished", Fields(fields...)
}

func (r *Request) snapshotLocked(now time.Time) RequestInfo {
	info := r.info
	info.DurationMS = now.Sub(r.started).Milliseconds()
	if info.State != StateCompleted || r.results > 1 {
		info.UpstreamText = nil
	}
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

// watch emits wait diagnostics when a request remains in a phase past stallThreshold.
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
	network := []any{"heartbeats", r.info.Heartbeats, "bytes", r.attemptBytes}
	if !r.lastRead.IsZero() {
		network = append(network, "last_read", now.Sub(r.lastRead).Truncate(100*time.Millisecond))
	}
	var message string
	var fields []any
	switch r.phase {
	case phaseQueued:
		message, fields = "waiting for available account", []any{"waited", waited, "stage", r.stageOr("selecting account"), "model", r.info.Model}
	case phasePreparing:
		message, fields = "waiting during request preparation", []any{"waited", waited, "stage", r.stageOr("sending generation request"), "model", r.info.Model}
	case phaseAwaiting:
		message, fields = "awaiting model output", append([]any{"waited", waited, "model", r.info.Model}, network...)
	case phaseStreaming:
		message, fields = "waiting for model output", append([]any{"waited", waited, "last_event", eventName(r.lastEventKind)}, network...)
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

// Watch checks active requests once per second for stall diagnostics until ctx is cancelled.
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

// Truncate truncates text to limit runes, appending an ellipsis if shortened.
func Truncate(text string, limit int) string {
	text = strings.TrimSpace(text)
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit]) + "…"
}
