package gemini

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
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

// streamIdleTimeout is the maximum wait since the last semantic event in a generation stream; heartbeats do not count as progress.
var streamIdleTimeout = 600 * time.Second

// errStreamIdle indicates the generation stream emitted no semantic events for too long.
var errStreamIdle = errors.New("Gemini Web response produced no new content for too long")

// idleKey is the context key for the timestamp of the last stream progress.
type idleKey struct{}

// watchStreamIdle returns a context that cancels if no progress is recorded within streamIdleTimeout.
func watchStreamIdle(parent context.Context) (context.Context, func()) {
	last := &atomic.Int64{}
	last.Store(time.Now().UnixNano())
	ctx, cancel := context.WithCancelCause(context.WithValue(parent, idleKey{}, last))
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if now.Sub(time.Unix(0, last.Load())) >= streamIdleTimeout {
					cancel(errStreamIdle)
					return
				}
			}
		}
	}()
	return ctx, func() {
		close(done)
		cancel(nil)
	}
}

// progress records a progress timestamp for the generation stream.
func progress(ctx context.Context) {
	if last, ok := ctx.Value(idleKey{}).(*atomic.Int64); ok {
		last.Store(time.Now().UnixNano())
	}
}

// streamIdleError returns a retryable upstream error if the stream was canceled due to lack of progress.
func streamIdleError(ctx context.Context) error {
	if !errors.Is(context.Cause(ctx), errStreamIdle) {
		return nil
	}
	return &ProtocolError{
		HTTPStatus: 504, Code: 504, Retryable: true, Cause: errStreamIdle,
		Message: fmt.Sprintf("Gemini Web response produced no new content for %s", streamIdleTimeout),
	}
}
