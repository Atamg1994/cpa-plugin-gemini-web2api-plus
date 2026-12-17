package logging

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestUpstreamTextSampleVisibility(t *testing.T) {
	for _, tc := range []struct {
		name   string
		state  string
		multi  bool
		span   time.Duration
		show   bool
		tokens int
	}{
		{"first chunk complete", StateCompleted, false, 0, true, 0},
		{"sub-millisecond", StateCompleted, false, 900 * time.Microsecond, true, 0},
		{"normal completion", StateCompleted, false, time.Second, true, 5},
		{"multiple results", StateCompleted, true, time.Second, false, 0},
		{"cancelled", StateCancelled, false, time.Second, false, 0},
		{"failed", StateFailed, false, time.Second, false, 0},
		{"tool calls", StateToolCalls, false, time.Second, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(0, 0)
			req := &Request{started: start, info: RequestInfo{State: tc.state}}
			req.SetResult("model", "", "stop")
			first := start.Add(500*time.Millisecond + 500*time.Microsecond)
			req.SetUpstreamText(first, first.Add(tc.span), 5, 12)
			if tc.multi {
				req.SetResult("model", "", "length")
			}
			got := req.snapshotLocked(start.Add(10 * time.Second)).UpstreamText
			if (got != nil) != tc.show || got != nil && got.AfterFirstEstimatedTokens != tc.tokens {
				t.Fatalf("unexpected upstream text timing or estimate: %+v", got)
			}
		})
	}
}

func TestFinishMessageUsesUpstreamTextWindow(t *testing.T) {
	cases := []struct {
		name  string
		info  RequestInfo
		want  string
		exist bool
	}{
		{
			name: "thinking and tail excluded from body speed",
			info: RequestInfo{
				State:        StateCompleted,
				Status:       200,
				Model:        "gemini-4-hydrogen",
				FirstEventMS: 500,
				DurationMS:   12500,
				UpstreamText: &UpstreamText{FirstMS: 1500, LastMS: 2500, SpanUS: 1_000_000, AfterFirstEstimatedTokens: 99, AfterFirstBytes: 300},
				Usage:        &Usage{InputTokens: 10, ReplyTokens: 100, OutputTokens: 100, AfterFirstTokens: 11, TotalTokens: 110},
			},
			want:  "99.0 tokens/s",
			exist: true,
		},
		{
			name: "99 tokens in first chunk and 1 token over 1s",
			info: RequestInfo{
				State:        StateCompleted,
				Status:       200,
				Model:        "gemini-4-hydrogen",
				FirstEventMS: 500,
				DurationMS:   1500,
				UpstreamText: &UpstreamText{FirstMS: 500, LastMS: 1500, SpanUS: 1_000_000, AfterFirstEstimatedTokens: 1, AfterFirstBytes: 3},
				Usage:        &Usage{InputTokens: 10, ReplyTokens: 100, OutputTokens: 100, AfterFirstTokens: 99, TotalTokens: 110},
			},
			want:  "1.0 tokens/s",
			exist: true,
		},
		{
			name: "no speed shown when all output arrives in first chunk",
			info: RequestInfo{
				State:        StateCompleted,
				Status:       200,
				Model:        "gemini-4-hydrogen",
				FirstEventMS: 500,
				DurationMS:   501,
				UpstreamText: &UpstreamText{FirstMS: 500, LastMS: 500},
				Usage:        &Usage{InputTokens: 10, ReplyTokens: 100, OutputTokens: 100, AfterFirstTokens: 99, TotalTokens: 110},
			},
			exist: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, fields := finishMessage(tc.info, "")
			hasSpeed := slices.ContainsFunc(fields, func(f Field) bool {
				return f.Value == tc.want
			})
			anySpeed := slices.ContainsFunc(fields, func(f Field) bool {
				return len(f.Value) > 8 && f.Value[len(f.Value)-8:] == "tokens/s"
			})
			if tc.exist && !hasSpeed {
				t.Fatalf("expected speed %q in fields, got: %+v", tc.want, fields)
			}
			if !tc.exist && anySpeed {
				t.Fatalf("expected no speed field, got: %+v", fields)
			}
		})
	}
}

// TestRetryAverageSpeedUsesWinningAttemptFirstEvent verifies that post-retry average speed uses the winning attempt's first event while preserving the request-level first-event latency.
func TestRetryAverageSpeedUsesWinningAttemptFirstEvent(t *testing.T) {
	_, events, cancel := Subscribe(0)
	defer cancel()

	req, _ := NewRequest(context.Background(), "POST", "/v1/chat/completions", "127.0.0.1")
	req.Begin("chat", "gemini-4-hydrogen", false, 1, 0)
	req.AccountReady("acc-1", "gemini-4-hydrogen")

	// First attempt receives thought at 10s then fails.
	req.mu.Lock()
	req.started = time.Now().Add(-10 * time.Second)
	req.mu.Unlock()
	req.UpstreamEvent("thought")
	req.AttemptFailed("acc-1", 502, errors.New("upstream error"))
	req.RetryLastAttempt()

	// Second attempt receives first event at 18s and finishes at 19s with 100 post-first-chunk tokens.
	req.AccountReady("acc-2", "gemini-4-hydrogen")
	req.mu.Lock()
	req.started = time.Now().Add(-18 * time.Second)
	req.mu.Unlock()
	req.UpstreamEvent("text")

	req.mu.Lock()
	req.started = time.Now().Add(-19 * time.Second)
	req.mu.Unlock()
	req.SetUsage(10, 0, 100)
	req.SetAfterFirstTokens(42)
	req.SetUpstreamText(req.started.Add(18*time.Second), req.started.Add(19*time.Second), 100, 300)
	info := req.Finish(200, false)

	if info.FirstEventMS < 9500 || info.FirstEventMS > 10500 {
		t.Fatalf("request FirstEventMS = %d ms, expected ~10000 ms", info.FirstEventMS)
	}

	var finished *Event
	timeout := time.After(time.Second)
	for finished == nil {
		select {
		case ev := <-events:
			if ev.Event == EventRequestFinished && ev.Request != nil && ev.Request.ID == info.ID {
				copyEv := ev
				finished = &copyEv
			}
		case <-timeout:
			t.Fatal("did not receive request finished log event")
		}
	}

	var speedField string
	for _, f := range finished.Fields {
		if strings.HasSuffix(f.Value, " tokens/s") {
			speedField = f.Value
			break
		}
	}
	if speedField == "" {
		t.Fatalf("finished log missing output speed field: %+v", finished.Fields)
	}
	speed, err := strconv.ParseFloat(strings.TrimSuffix(speedField, " tokens/s"), 64)
	if err != nil {
		t.Fatalf("failed to parse speed %q: %v", speedField, err)
	}
	if speed < 90 || speed > 110 {
		t.Fatalf("post-retry average speed = %.1f tokens/s (field %q), expected ~100.0 tokens/s from winning attempt first event", speed, speedField)
	}
}
