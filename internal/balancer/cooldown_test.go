package balancer

import (
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

// TestCooldownRules verifies cooldown rules: concurrent failures during cooldown do not increment the counter, shorter cooldowns do not overwrite longer ones, deadlines compare against wall clock time, and consecutive 1060 errors cool down for ACCOUNT_COOLDOWN, 5, 15, 30, and 60 minutes before resetting on success.
func TestCooldownRules(t *testing.T) {
	rateLimited := &gemini.ProtocolError{HTTPStatus: 429, Code: 1095}
	restricted := &gemini.ProtocolError{HTTPStatus: 403, Code: 1060}
	pool := NewAccountPool(2*time.Minute, time.Minute)
	for _, id := range []string{"concurrent", "longer", "ladder"} {
		pool.Register(id, AccountInfo{}, false)
		pool.MarkReady(id)
	}
	remaining := func(id string) time.Duration {
		return time.Until(pool.entry(id).Cooldown.until).Round(time.Minute)
	}

	for range 3 {
		pool.ReportFailure("concurrent", "m", rateLimited)
	}
	if got := remaining("concurrent"); got != time.Minute || pool.entry("concurrent").ConsecutiveFails != 1 {
		t.Fatalf("concurrent failures during cooldown incremented counter: cooldown %v, consecutive %d", got, pool.entry("concurrent").ConsecutiveFails)
	}
	if until := pool.entry("concurrent").Cooldown.until; strings.Contains(until.String(), "m=") {
		t.Fatalf("cooldown deadline retains monotonic clock reading: %v", until)
	}

	pool.ReportFailure("longer", "m", restricted)
	pool.ReportFailure("longer", "m", rateLimited)
	if got, reason := remaining("longer"), pool.entry("longer").Cooldown.reason; got != 2*time.Minute || reason != "ip_restricted" {
		t.Fatalf("shorter cooldown overwrote longer cooldown: cooldown %v, reason %s", got, reason)
	}

	for _, want := range []time.Duration{2 * time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour, time.Hour} {
		pool.entry("ladder").Cooldown.until = time.Now().Add(-time.Second)
		pool.ReportFailure("ladder", "m", restricted)
		if got := remaining("ladder"); got != want {
			t.Fatalf("consecutive 1060 #%d cooled down for %v, want %v", pool.entry("ladder").ConsecutiveFails, got, want)
		}
	}
	pool.ReportSuccess("ladder", "m")
	pool.ReportFailure("ladder", "m", restricted)
	if got := remaining("ladder"); got != 2*time.Minute {
		t.Fatalf("post-success 1060 cooled down for %v, want reset to 2m0s", got)
	}
}
