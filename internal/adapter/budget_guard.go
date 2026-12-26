package adapter

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

const (
	budgetGuardMaxLevel = 3
	budgetGuardTTL      = 30 * time.Minute
	budgetGuardMaxKeys  = 512
)

type budgetGuardEntry struct {
	level   int
	updated time.Time
}

var (
	adaptiveResponseBudget atomic.Bool
	budgetGuardMu          sync.Mutex
	budgetGuardEntries     = map[string]budgetGuardEntry{}
)

func init() {
	adaptiveResponseBudget.Store(true)
}

// SetAdaptiveResponseBudget enables or disables adaptive per-session response budget hints
// after canned upstream failure replies (gemini.ErrUpstreamFailureText).
func SetAdaptiveResponseBudget(enabled bool) {
	adaptiveResponseBudget.Store(enabled)
}

// AdaptiveResponseBudgetEnabled reports whether adaptive response budget hints are active.
func AdaptiveResponseBudgetEnabled() bool {
	return adaptiveResponseBudget.Load()
}

func budgetGuardKey(sessionKey, model string) string {
	key := strings.TrimSpace(sessionKey)
	if key != "" {
		return "s:" + key
	}
	return "m:" + strings.TrimSpace(model)
}

func budgetGuardLevel(sessionKey, model string) int {
	if !adaptiveResponseBudget.Load() {
		return 0
	}
	key := budgetGuardKey(sessionKey, model)
	now := time.Now()
	budgetGuardMu.Lock()
	defer budgetGuardMu.Unlock()
	entry, ok := budgetGuardEntries[key]
	if !ok {
		return 0
	}
	if now.Sub(entry.updated) > budgetGuardTTL {
		delete(budgetGuardEntries, key)
		return 0
	}
	return entry.level
}

func recordBudgetGuardOutcome(sessionKey, model string, err error) int {
	if !adaptiveResponseBudget.Load() {
		return 0
	}
	key := budgetGuardKey(sessionKey, model)
	now := time.Now()
	budgetGuardMu.Lock()
	defer budgetGuardMu.Unlock()

	if err == nil {
		delete(budgetGuardEntries, key)
		return 0
	}
	if !isBudgetFailureError(err) {
		return budgetGuardEntries[key].level
	}

	if len(budgetGuardEntries) >= budgetGuardMaxKeys {
		for k, v := range budgetGuardEntries {
			if now.Sub(v.updated) > budgetGuardTTL {
				delete(budgetGuardEntries, k)
			}
		}
		if len(budgetGuardEntries) >= budgetGuardMaxKeys {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range budgetGuardEntries {
				if oldestKey == "" || v.updated.Before(oldestTime) {
					oldestKey, oldestTime = k, v.updated
				}
			}
			if oldestKey != "" {
				delete(budgetGuardEntries, oldestKey)
			}
		}
	}

	entry := budgetGuardEntries[key]
	if now.Sub(entry.updated) > budgetGuardTTL {
		entry.level = 0
	}
	if entry.level < budgetGuardMaxLevel {
		entry.level++
	}
	entry.updated = now
	budgetGuardEntries[key] = entry
	return entry.level
}

func isBudgetFailureError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, gemini.ErrUpstreamFailureText)
}

// budgetGuardInstruction returns the baseline pacing guidance plus an escalated
// recovery directive when recent turns in the same session hit upstream generation limits.
func budgetGuardInstruction(level int) string {
	const base = "Response Budget & Incremental Work: Combined thinking/reasoning and output share the Gemini Web response limit (~32k tokens). Keep internal reasoning brief and decisive — do not repeat or re-audit items already checked. Work in small incremental steps: prefer 1-2 targeted edits per turn rather than modifying 3-4 files or rewriting entire large files at once. When reading files, read only the few needed sections."
	if level <= 0 {
		return base
	}
	switch level {
	case 1:
		return base + "\n[ADAPTIVE RECOVERY LEVEL 1]: The previous attempt aborted on the server (likely excessive reasoning or response size). Shrink this turn: do at most 1-2 small tool calls, keep reasoning very short, and make only one focused edit."
	case 2:
		return base + "\n[ADAPTIVE RECOVERY LEVEL 2]: Two consecutive attempts aborted on the server. STRICT LIMIT: perform at most 1 small, targeted tool call (under ~2000 chars of output) with minimal reasoning. Do NOT re-audit the codebase or edit multiple files in one turn."
	default:
		return base + "\n[ADAPTIVE RECOVERY LEVEL 3 - ULTRA-COMPACT]: Multiple consecutive attempts aborted. Do NOT attempt large changes or long reasoning. Either make 1 tiny single-block edit/read OR ask the user in 1-2 sentences which single small piece to handle first."
	}
}

func applyBudgetGuardToPrompt(prompt string, level int) string {
	if !adaptiveResponseBudget.Load() {
		return prompt
	}
	if strings.Contains(prompt, "Response Budget & Incremental Work:") {
		if level <= 0 {
			return prompt
		}
		return correctedPrompt(prompt, budgetGuardInstruction(level))
	}
	return correctedPrompt(prompt, budgetGuardInstruction(level))
}
