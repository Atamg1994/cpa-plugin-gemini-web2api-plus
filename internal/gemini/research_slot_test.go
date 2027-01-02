package gemini

import (
	"context"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
)

type completeTurnHTTP struct {
	tls_client.HttpClient
}

func (completeTurnHTTP) Do(req *http.Request) (*http.Response, error) {
	cand := make([]any, 13)
	cand[0] = "rc_done"
	cand[1] = []any{"done"}
	cand[8] = []any{2}
	turn := []any{
		[]any{"c_1", "r_1"}, nil,
		[]any{nil, nil, nil, nil, "hash_1"},
		[]any{[]any{cand}},
	}
	inner, _ := json.Marshal([]any{[]any{turn}})
	rec, _ := json.Marshal([]any{[]any{"wrb.fr", "hNvQHb", string(inner)}})
	body := ")]}'\n\n" + strconv.Itoa(len(rec)+1) + "\n" + string(rec) + "\n"
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}

// TestAwaitTurnAfterSlotYield verifies that polling does not release the slot again when already yielded while waiting for the first event, leaving the account with one slot.
func TestAwaitTurnAfterSlotYield(t *testing.T) {
	client, err := NewClient(AccountSource{Concurrency: 1}, "", false)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	release, err := client.AcquireRequest(context.Background())
	if err != nil {
		t.Fatalf("AcquireRequest failed: %v", err)
	}
	release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ctx = WithSlotYieldController(ctx, func() (func(), bool) {
		return func() {}, true
	})
	if err := client.awaitTurn(ctx, NewConversationState(), nil, Model{ID: "gemini-video"}, 0, true, nil, nil, func(Event) error { return nil }); err == nil {
		t.Fatal("expected context canceled error")
	}
	if _, ok := client.TryAcquireRequest(); !ok {
		t.Fatal("the yielded request slot should be free for other requests")
	}
	if _, ok := client.TryAcquireRequest(); ok {
		t.Fatal("the account should still have exactly one request slot")
	}
}

// TestAwaitTurnKeepsHeldSlot verifies that when the caller holds the request slot and polling completes normally, awaitTurn reacquires it and invokes restore before returning, and the slot is free after release.
func TestAwaitTurnKeepsHeldSlot(t *testing.T) {
	prev := turnPollInterval
	turnPollInterval = time.Millisecond
	defer func() { turnPollInterval = prev }()

	client, err := NewClient(AccountSource{Concurrency: 1}, "", false)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	client.httpClient = completeTurnHTTP{client.httpClient}
	client.bootstrap = &Bootstrap{SNlM0e: "at", BL: "bl", FSID: "sid", Language: "en"}
	release, err := client.AcquireRequest(context.Background())
	if err != nil {
		t.Fatalf("AcquireRequest failed: %v", err)
	}

	restored := false
	ctx := WithSlotYieldController(context.Background(), func() (func(), bool) {
		return func() { restored = true }, false
	})
	state := NewConversationStateFrom(ConversationSnapshot{CID: "c_1", RID: "r_1"})
	if err := client.awaitTurn(ctx, state, nil, Model{ID: "gemini-video"}, 0, true, nil, nil, func(Event) error { return nil }); err != nil {
		t.Fatalf("awaitTurn failed: %v", err)
	}
	if !restored {
		t.Fatal("the yield controller should be restored so the request releases its slot when it ends")
	}
	if _, ok := client.TryAcquireRequest(); ok {
		t.Fatal("the request should hold its slot again after polling")
	}
	release()
	if _, ok := client.TryAcquireRequest(); !ok {
		t.Fatal("the slot should be free after the request ends")
	}
}

// TestAwaitTurnCancelDoesNotReacquireSlot verifies under concurrency=1 that canceling a research poll while a normal request holds the yielded slot exits the research goroutine immediately without blocking, leaving the normal request holding the sole slot until it finishes.
func TestAwaitTurnCancelDoesNotReacquireSlot(t *testing.T) {
	prev := turnPollInterval
	turnPollInterval = time.Hour
	defer func() { turnPollInterval = prev }()

	client, err := NewClient(AccountSource{Concurrency: 1}, "", false)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	releaseResearch, err := client.AcquireRequest(context.Background())
	if err != nil {
		t.Fatalf("AcquireRequest research failed: %v", err)
	}

	yielded := make(chan struct{})
	released := false
	ctx, cancel := context.WithCancel(context.Background())
	ctx = WithSlotYieldController(ctx, func() (func(), bool) {
		released = true
		close(yielded)
		return func() { released = false }, false
	})

	done := make(chan error, 1)
	go func() {
		defer func() {
			if !released {
				releaseResearch()
			}
		}()
		done <- client.awaitTurn(ctx, NewConversationStateFrom(ConversationSnapshot{CID: "c_1", RID: "r_1"}), nil, Model{ID: "gemini-deep-research"}, 0, true, nil, nil, func(Event) error { return nil })
	}()

	<-yielded
	// Wait for awaitTurn to release the slot so the normal request can acquire it.
	releaseNormal, err := client.AcquireRequest(context.Background())
	if err != nil {
		t.Fatalf("AcquireRequest normal failed: %v", err)
	}
	// Cancel the research request: the goroutine must exit before the normal request releases the slot.
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected context canceled error from awaitTurn")
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled awaitTurn blocked waiting to reacquire request slot")
	}
	// Normal request still holds exclusive access to the only request slot.
	if _, ok := client.TryAcquireRequest(); ok {
		t.Fatal("normal request should still hold exclusive access to the slot")
	}
	// After the normal request ends, the third request acquires exactly one slot.
	releaseNormal()
	releaseThird, ok := client.TryAcquireRequest()
	if !ok {
		t.Fatal("third request should acquire the slot after normal request finishes")
	}
	if _, ok := client.TryAcquireRequest(); ok {
		t.Fatal("account should still have exactly one request slot")
	}
	releaseThird()
}
