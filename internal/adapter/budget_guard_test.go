package adapter

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

func TestBudgetGuardOnlyEscalatesOnCannedFailureReply(t *testing.T) {
	SetAdaptiveResponseBudget(true)
	t.Cleanup(func() {
		budgetGuardMu.Lock()
		budgetGuardEntries = map[string]budgetGuardEntry{}
		budgetGuardMu.Unlock()
	})

	sess, model := "test-sess-1", "gemini-helium"

	// Non-canned errors (timeouts, cancellations, generic errors) must NOT escalate.
	if lvl := recordBudgetGuardOutcome(sess, model, &firstEventTimeoutError{}); lvl != 0 {
		t.Fatalf("expected timeout not to escalate, got level %d", lvl)
	}
	if lvl := recordBudgetGuardOutcome(sess, model, context.DeadlineExceeded); lvl != 0 {
		t.Fatalf("expected deadline exceeded not to escalate, got level %d", lvl)
	}
	if lvl := recordBudgetGuardOutcome(sess, model, errors.New("network reset")); lvl != 0 {
		t.Fatalf("expected generic error not to escalate, got level %d", lvl)
	}

	// Canned Gemini Web failure reply escalates 1 -> 2 -> 3 (capped at 3).
	if lvl := recordBudgetGuardOutcome(sess, model, gemini.ErrUpstreamFailureText); lvl != 1 {
		t.Fatalf("expected level 1, got %d", lvl)
	}
	if lvl := recordBudgetGuardOutcome(sess, model, gemini.ErrUpstreamFailureText); lvl != 2 {
		t.Fatalf("expected level 2, got %d", lvl)
	}
	if lvl := recordBudgetGuardOutcome(sess, model, gemini.ErrUpstreamFailureText); lvl != 3 {
		t.Fatalf("expected level 3, got %d", lvl)
	}
	if lvl := recordBudgetGuardOutcome(sess, model, gemini.ErrUpstreamFailureText); lvl != 3 {
		t.Fatalf("expected level capped at 3, got %d", lvl)
	}

	// Prompt contains escalated instruction.
	prompt := applyBudgetGuardToPrompt("<|im_start|>user\nhi\n<|im_end|>\n<|im_start|>assistant\n", budgetGuardLevel(sess, model))
	if !strings.Contains(prompt, "ADAPTIVE RECOVERY LEVEL 3") {
		t.Fatalf("expected level 3 directive in prompt, got: %s", prompt)
	}

	// Success resets back to 0.
	if lvl := recordBudgetGuardOutcome(sess, model, nil); lvl != 0 {
		t.Fatalf("expected reset to 0 on success, got %d", lvl)
	}
}
