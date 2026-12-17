package gemini

import (
	"context"
	"testing"
)

// TestAwaitTurnAfterSlotYield verifies that when the request slot was already yielded while waiting for the first event, polling does not release another slot and the account keeps a single request slot.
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
	if err := client.awaitTurn(ctx, NewConversationState(), nil, Model{ID: "gemini-video"}, 0, nil, nil, func(Event) error { return nil }); err == nil {
		t.Fatal("expected context canceled error")
	}
	if _, ok := client.TryAcquireRequest(); !ok {
		t.Fatal("the yielded request slot should be free for other requests")
	}
	if _, ok := client.TryAcquireRequest(); ok {
		t.Fatal("the account should still have exactly one request slot")
	}
}

// TestAwaitTurnKeepsHeldSlot verifies that when the caller holds a request slot, polling re-acquires it and invokes the restore function before returning, and the slot is free after the request finishes.
func TestAwaitTurnKeepsHeldSlot(t *testing.T) {
	client, err := NewClient(AccountSource{Concurrency: 1}, "", false)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	release, err := client.AcquireRequest(context.Background())
	if err != nil {
		t.Fatalf("AcquireRequest failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	restored := false
	ctx = WithSlotYieldController(ctx, func() (func(), bool) {
		return func() { restored = true }, false
	})
	_ = client.awaitTurn(ctx, NewConversationState(), nil, Model{ID: "gemini-video"}, 0, nil, nil, func(Event) error { return nil })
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
