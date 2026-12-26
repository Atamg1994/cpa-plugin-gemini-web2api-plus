package gemini

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	http "github.com/bogdanfinn/fhttp"
)

// upstreamIdleTimeout is the maximum time an upstream request may go without sending or receiving data; waiting for response headers counts, headers reset the timer, and active streaming has no total time cap.
var upstreamIdleTimeout = 600 * time.Second

// errUpstreamIdle indicates an upstream request had no I/O activity for too long.
var errUpstreamIdle = errors.New("upstream connection idle timeout")

// doIdle executes do and cancels the request if no data is sent or received for idle duration.
func doIdle(do func(*http.Request) (*http.Response, error), req *http.Request, idle time.Duration) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(req.Context())
	timer := time.AfterFunc(idle, func() { cancel(errUpstreamIdle) })
	req = req.WithContext(ctx)
	if req.Body != nil && req.Body != http.NoBody {
		req.Body = &idleReader{ReadCloser: req.Body, ctx: ctx, timer: timer, idle: idle}
	}
	resp, err := do(req)
	if err != nil {
		timer.Stop()
		cancel(nil)
		return nil, idleError(ctx, idle, err)
	}
	timer.Reset(idle)
	resp.Body = &idleReader{ReadCloser: resp.Body, ctx: ctx, timer: timer, idle: idle, done: func() {
		timer.Stop()
		cancel(nil)
	}}
	return resp, nil
}

// idleReader wraps a request or response body to reset the timer on each read; done stops the timer when the response body closes.
type idleReader struct {
	io.ReadCloser
	ctx   context.Context
	timer *time.Timer
	idle  time.Duration
	done  func()
}

func (r *idleReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.timer.Reset(r.idle)
	}
	if err != nil && err != io.EOF {
		err = idleError(r.ctx, r.idle, err)
	}
	return n, err
}

func (r *idleReader) Close() error {
	if r.done != nil {
		r.done()
	}
	return r.ReadCloser.Close()
}

// idleError returns an error with the idle timeout duration if the request was canceled due to inactivity; other errors are returned unchanged.
func idleError(ctx context.Context, idle time.Duration, err error) error {
	if !errors.Is(context.Cause(ctx), errUpstreamIdle) {
		return err
	}
	return fmt.Errorf("%w (%s)", errUpstreamIdle, idle)
}

// rpcTimeout is the timeout for a single batchexecute RPC.
const rpcTimeout = 600 * time.Second

// streamFirstEventTimeout is the maximum wait before the first content event arrives in a generation stream; heartbeats and non-content events do not count as progress.
var streamFirstEventTimeout = 600 * time.Second

// streamIdleTimeout is the maximum wait since the last content event after the first content event arrives in a generation stream; heartbeats and non-content events do not count as progress.
var streamIdleTimeout = 600 * time.Second

// errStreamIdle indicates the generation stream emitted no semantic events for too long.
var errStreamIdle = errors.New("Gemini Web response produced no new content for too long")

// streamIdleCause records the wait limit that triggered the idle timeout.
type streamIdleCause struct {
	timeout time.Duration
}

func (e *streamIdleCause) Error() string {
	return fmt.Sprintf("Gemini Web response produced no new content for %s", e.timeout)
}

func (e *streamIdleCause) Is(target error) bool {
	return target == errStreamIdle
}

// idleKey is the context key for the stream idle detection state.
type idleKey struct{}

// idleState tracks the timestamp of the last content progress, whether content has started, and the timeout timer.
type idleState struct {
	mu      sync.Mutex
	last    time.Time
	started bool
	stopped bool
	timer   *time.Timer
}

// watchStreamIdle returns a context that cancels if no progress arrives within streamFirstEventTimeout before first content or within streamIdleTimeout afterwards.
func watchStreamIdle(parent context.Context) (context.Context, func()) {
	state := &idleState{last: time.Now()}
	ctx, cancel := context.WithCancelCause(context.WithValue(parent, idleKey{}, state))
	var check func()
	check = func() {
		state.mu.Lock()
		if state.stopped {
			state.mu.Unlock()
			return
		}
		limit := streamFirstEventTimeout
		if state.started {
			limit = streamIdleTimeout
		}
		if remaining := limit - time.Since(state.last); remaining > 0 {
			state.timer.Reset(remaining)
			state.mu.Unlock()
			return
		}
		state.stopped = true
		state.mu.Unlock()
		cancel(&streamIdleCause{timeout: limit})
	}
	state.mu.Lock()
	state.timer = time.AfterFunc(streamFirstEventTimeout, check)
	state.mu.Unlock()
	return ctx, func() {
		state.mu.Lock()
		state.stopped = true
		state.timer.Stop()
		state.mu.Unlock()
		cancel(nil)
	}
}

// progress records content progress for the generation stream and switches the idle limit to streamIdleTimeout after the first content event.
func progress(ctx context.Context) {
	if state, ok := ctx.Value(idleKey{}).(*idleState); ok {
		state.mu.Lock()
		state.last = time.Now()
		if !state.started && !state.stopped {
			state.started = true
			state.timer.Reset(streamIdleTimeout)
		}
		state.mu.Unlock()
	}
}

// streamIdleError returns a retryable upstream error if the stream was canceled due to lack of progress.
func streamIdleError(ctx context.Context) error {
	var cause *streamIdleCause
	if !errors.As(context.Cause(ctx), &cause) {
		return nil
	}
	return &ProtocolError{
		HTTPStatus: 504, Code: 504, Retryable: true, Cause: errStreamIdle,
		Message: cause.Error(),
	}
}
