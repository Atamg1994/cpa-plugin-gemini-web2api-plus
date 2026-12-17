package adapter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
)

// TestGeminiStreamHeartbeatFrames verifies that Gemini SSE keepalive frames during silence do not break google-genai framing: the Go SDK splits events on blank lines, skips empty events, and requires remaining events to start with a data field
func TestGeminiStreamHeartbeatFrames(t *testing.T) {
	for beats := range 4 {
		t.Run(fmt.Sprint(beats), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				recorder := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(recorder)
				c.Request = httptest.NewRequest("POST", "/v1beta/models/m:streamGenerateContent?alt=sse", nil)
				stop := startKeepalive(c, geminiKeepalive)
				silence := time.Duration(beats)*keepaliveInterval + 1500*time.Millisecond
				for _, text := range []string{"one", "two", "three"} {
					time.Sleep(silence)
					fmt.Fprintf(c.Writer, "data: {\"text\":%q}\n\n", text)
				}
				stop()
				body := recorder.Body.Bytes()
				frames := 0
				for _, event := range bytes.Split(body, []byte("\n\n")) {
					if len(event) == 0 {
						continue
					}
					if field, _, _ := bytes.Cut(event, []byte(":")); string(field) != "data" {
						t.Fatalf("event does not start with data field: %q\nbody=%q", event, body)
					}
					frames++
				}
				if frames != 3 {
					t.Fatalf("frames=%d body=%q", frames, body)
				}
			})
		})
	}
}

// TestResponsesKeepaliveSequence verifies that Responses stream keepalives during silence are response.in_progress events carrying the next sequence_number starting from 0
func TestResponsesKeepaliveSequence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
		stream, stop := startStreamWriter(c, openAIKeepalive, false)
		writer := responseSequenceWriter{writer: c.Writer}
		if err := writer.startWith("resp_1", "m", 1, "in_progress", ResponsesRequest{}); err != nil {
			t.Fatal(err)
		}
		stream.setPulse(writer.progress)
		time.Sleep(2*keepaliveInterval + 1500*time.Millisecond)
		if err := writer.textDelta("hi"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(keepaliveInterval + 1500*time.Millisecond)
		stop()
		body := recorder.Body.Bytes()
		sequence, progress := 0, 0
		for _, event := range bytes.Split(body, []byte("\n\n")) {
			if len(event) == 0 {
				continue
			}
			_, payload, ok := bytes.Cut(event, []byte("\ndata: "))
			var decoded struct {
				Type     string `json:"type"`
				Sequence *int   `json:"sequence_number"`
			}
			if !ok || json.Unmarshal(payload, &decoded) != nil || decoded.Sequence == nil || *decoded.Sequence != sequence {
				t.Fatalf("event %d: %q\nbody=%q", sequence, event, body)
			}
			if decoded.Type == "response.in_progress" {
				progress++
			}
			sequence++
		}
		if progress != 4 {
			t.Fatalf("got %d response.in_progress events, want 1 initial plus 3 during silence\nbody=%q", progress, body)
		}
	})
}
