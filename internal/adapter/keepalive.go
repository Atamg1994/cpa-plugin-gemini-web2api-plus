package adapter

import (
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/gin-gonic/gin"
)

// keepaliveInterval is the maximum silence before emitting a keepalive frame in a streaming response
const keepaliveInterval = 10 * time.Second

// SSE keepalive frames for each protocol
var (
	openAIKeepalive    = []byte(": ping\n\n")
	anthropicKeepalive = []byte("event: ping\ndata: {\"type\": \"ping\"}\n\n")
	geminiKeepalive    = []byte("\n\n")
)

// nonstreamKeepalive and fakeStream are the non-streaming keepalive and fake-streaming toggles from settings
var nonstreamKeepalive, fakeStream atomic.Bool

// SetResponseModes configures the non-streaming keepalive and fake-streaming toggles
func SetResponseModes(keepalive, fake bool) {
	nonstreamKeepalive.Store(keepalive)
	fakeStream.Store(fake)
}

// keepaliveWriter serializes streaming writes and emits keepalive frames when silent past keepaliveInterval; writes while held are buffered
type keepaliveWriter struct {
	gin.ResponseWriter
	// status records the HTTP status set by the handler after headers are flushed, used only for logging and ledger
	status    int
	mu        sync.Mutex
	lastWrite time.Time
	started   time.Time
	frame     []byte
	// pulse, when non-nil, is called on silence instead of a raw keepalive frame and writes via Write
	pulse  func()
	held   bool
	buffer []byte
	stop   chan struct{}
	done   chan struct{}
}

// setPulse switches subsequent silence handling to invoke pulse for emitting sequenced events
func (w *keepaliveWriter) setPulse(pulse func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pulse = pulse
}

// startKeepalive wraps c.Writer and begins sending keepalive frames, returning a stop function that waits for the background writer to exit
func startKeepalive(c *gin.Context, frame []byte) func() {
	_, stop := startStreamWriter(c, frame, false)
	return stop
}

// holdStream behaves like startKeepalive, but defers flushing headers and buffered output until release or keepaliveInterval elapses
func holdStream(c *gin.Context, frame []byte) (*keepaliveWriter, func()) {
	return startStreamWriter(c, frame, true)
}

// startNonstreamKeepalive writes periodic newlines while waiting when non-streaming keepalive is enabled: preserves actual status if completed within keepaliveInterval, otherwise flushes 200 JSON headers; returns a stop function
func startNonstreamKeepalive(c *gin.Context) func() {
	if !nonstreamKeepalive.Load() {
		return func() {}
	}
	c.Header("Content-Type", "application/json; charset=utf-8")
	_, stop := startStreamWriter(c, geminiKeepalive, true)
	return stop
}

// startStreamWriter wraps c.Writer, disables reverse-proxy buffering via headers, and starts keepalive frames, returning the writer and a stop function that flushes any remaining held output
func startStreamWriter(c *gin.Context, frame []byte, held bool) (*keepaliveWriter, func()) {
	c.Header("X-Accel-Buffering", "no")
	now := time.Now()
	writer := &keepaliveWriter{
		ResponseWriter: c.Writer, lastWrite: now, started: now, frame: frame, held: held,
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	c.Writer = writer
	go writer.run()
	var once sync.Once
	return writer, func() {
		once.Do(func() {
			close(writer.stop)
			<-writer.done
			writer.release()
		})
	}
}

// usageOnly reports whether an event only carries initial prompt usage and should not release held streaming output
func usageOnly(event gemini.Event) bool {
	return event.Kind == gemini.EventMetadata && event.Usage != nil && event.Metadata == nil
}

// release flushes buffered output so subsequent writes are emitted directly
func (w *keepaliveWriter) release() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.releaseLocked()
}

func (w *keepaliveWriter) releaseLocked() {
	if !w.held {
		return
	}
	w.held = false
	if _, err := w.ResponseWriter.Write(w.buffer); err == nil {
		_ = http.NewResponseController(w.ResponseWriter).Flush()
	}
	w.buffer = nil
}

// reject discards buffered output, streaming headers, and keepalive frames if still held, returning true so the caller can write a non-streaming error
func (w *keepaliveWriter) reject() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.held {
		return false
	}
	w.held, w.buffer, w.frame, w.pulse = false, nil, nil, nil
	for _, name := range []string{"Content-Type", "Cache-Control", "Connection", "X-Accel-Buffering"} {
		w.Header().Del(name)
	}
	return true
}

func (w *keepaliveWriter) run() {
	defer close(w.done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-w.stop:
			return
		case now := <-ticker.C:
			w.mu.Lock()
			if w.held && now.Sub(w.started) >= keepaliveInterval {
				w.releaseLocked()
			}
			var pulse func()
			if !w.held && now.Sub(w.lastWrite) >= keepaliveInterval {
				if w.pulse != nil {
					pulse = w.pulse
				} else if w.frame != nil {
					w.lastWrite = now
					if _, err := w.ResponseWriter.Write(w.frame); err == nil {
						_ = http.NewResponseController(w.ResponseWriter).Flush()
					}
				}
			}
			w.mu.Unlock()
			if pulse != nil {
				pulse()
			}
		}
	}
}

// WriteHeader sets the response status, recording it locally for logs and ledger if headers were already written
func (w *keepaliveWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.ResponseWriter.Written() {
		w.status = code
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

// Status returns the response status, preferring any status recorded after headers were written
func (w *keepaliveWriter) Status() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.status != 0 {
		return w.status
	}
	return w.ResponseWriter.Status()
}

// Write writes a chunk of streaming output
func (w *keepaliveWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastWrite = time.Now()
	if w.held {
		w.buffer = append(w.buffer, data...)
		return len(data), nil
	}
	return w.ResponseWriter.Write(data)
}

// WriteString writes a string chunk of streaming output
func (w *keepaliveWriter) WriteString(data string) (int, error) {
	return w.Write([]byte(data))
}

// FlushError flushes buffered output
func (w *keepaliveWriter) FlushError() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.held {
		return nil
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

// Flush flushes buffered output
func (w *keepaliveWriter) Flush() {
	_ = w.FlushError()
}
