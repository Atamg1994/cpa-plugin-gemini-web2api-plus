package adapter

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
)

func TestUpstreamTextSample(t *testing.T) {
	req, _ := logging.NewRequest(context.Background(), "POST", "/test", "")
	start := req.Snapshot().StartedAt
	acc := NewEventAccumulator()
	var sample upstreamTextSample
	receive := func(offset time.Duration, event gemini.Event) {
		t.Helper()
		if err := acc.Apply(event); err != nil {
			t.Fatal(err)
		}
		sample.observe(event, acc, start.Add(offset))
	}

	first := strings.Repeat("First paragraph text. ", 200)
	extra := "Added text. 🚀\n"
	receive(time.Second, gemini.Event{Kind: gemini.EventThought, Snapshot: "thought"})
	receive(2*time.Second, gemini.Event{Kind: gemini.EventText, Candidate: 1, Snapshot: "side"})
	receive(3*time.Second, gemini.Event{Kind: gemini.EventText, Snapshot: " "})
	receive(4*time.Second, gemini.Event{Kind: gemini.EventText, Snapshot: first})
	receive(5*time.Second+125*time.Microsecond, gemini.Event{Kind: gemini.EventText, Operation: gemini.SnapshotAppend, Delta: extra})
	receive(8*time.Second, gemini.Event{Kind: gemini.EventText, Snapshot: first + extra})
	receive(9*time.Second, gemini.Event{Kind: gemini.EventDone, FinishReason: gemini.FinishStop, Usage: &gemini.Usage{CompletionTokens: 999999}})
	req.SetResult("model", "", "stop")
	req.SetUsage(10, 42, acc.Usage.CompletionTokens)
	sample.record(req)
	info := req.Finish(200, false)
	got := info.UpstreamText
	want := tokencount.Text(first+extra) - tokencount.Text(first)
	if got == nil || got.FirstMS != 4000 || got.LastMS != 5000 || got.SpanUS != 1_000_125 ||
		got.AfterFirstBytes != len(extra) || got.AfterFirstEstimatedTokens != want || want <= 0 {
		t.Fatalf("upstream text observation = %+v, want delta %d tokens, %d bytes", got, want, len(extra))
	}
	if info.Usage.ReplyTokens != 999999 || info.Usage.ReasoningTokens != 42 {
		t.Fatalf("observation must not alter usage: %+v", info.Usage)
	}
	receive(10*time.Second, gemini.Event{Kind: gemini.EventText, Snapshot: "rewritten body"})
	if !sample.rewritten {
		t.Fatal("rewritten snapshot must not compute delta speed")
	}
}
