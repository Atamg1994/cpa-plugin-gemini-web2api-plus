package balancer

import (
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

func newUsageClient(t *testing.T, id string, usage *gemini.UsageInfo) *gemini.Client {
	t.Helper()
	client, err := gemini.NewClient(gemini.AccountSource{ID: id, Concurrency: 1, DisableTelemetry: true}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if usage != nil {
		client.SetCachedUsage(usage)
	}
	return client
}

func makeUsage(cur, weekly float64, fetchedAt time.Time, resetAt time.Time) *gemini.UsageInfo {
	return &gemini.UsageInfo{
		Tier:      "pro",
		TierCode:  2,
		Current:   &gemini.UsageWindow{UsedRatio: cur, ResetAt: resetAt},
		Weekly:    &gemini.UsageWindow{UsedRatio: weekly, ResetAt: resetAt},
		FetchedAt: fetchedAt,
	}
}

func TestLeastUsedPicksLowestCurrentRatio(t *testing.T) {
	pool := NewAccountPool(time.Minute, time.Hour)
	pool.SetStrategy(LeastUsed)
	pool.index = 0
	now := time.Now()
	reset := now.Add(3 * time.Hour)

	pool.Add(newUsageClient(t, "a", makeUsage(0.80, 0.50, now, reset)), "a")
	pool.Add(newUsageClient(t, "b", makeUsage(0.48, 0.30, now, reset)), "b")
	pool.Add(newUsageClient(t, "c", makeUsage(0.19, 0.20, now, reset)), "c")
	pool.Add(newUsageClient(t, "d", makeUsage(0.12, 0.20, now, reset)), "d")

	_, got := pool.NextForModelExcluding("", "", nil)
	if got != "d" {
		t.Fatalf("picked %q, want d", got)
	}
}

func TestLeastUsedBreaksTieByWeeklyAndRoundRobin(t *testing.T) {
	pool := NewAccountPool(time.Minute, time.Hour)
	pool.SetStrategy(LeastUsed)
	pool.index = 0
	now := time.Now()
	reset := now.Add(3 * time.Hour)

	// a, b, and c have 5-hour usage within the 5% band, but a has high weekly usage, so traffic should alternate between b and c.
	pool.Add(newUsageClient(t, "a", makeUsage(0.10, 0.70, now, reset)), "a")
	pool.Add(newUsageClient(t, "b", makeUsage(0.12, 0.20, now, reset)), "b")
	pool.Add(newUsageClient(t, "c", makeUsage(0.13, 0.22, now, reset)), "c")

	counts := map[string]int{}
	for range 6 {
		_, got := pool.NextForModelExcluding("", "", nil)
		counts[got]++
	}
	if counts["a"] != 0 {
		t.Fatalf("high-weekly account a was picked %d times, want 0", counts["a"])
	}
	if counts["b"] != 3 || counts["c"] != 3 {
		t.Fatalf("counts = %v, want b=3 c=3", counts)
	}
}

func TestLeastUsedDispatchWeightSpreadsAndResetsOnRefresh(t *testing.T) {
	pool := NewAccountPool(time.Minute, time.Hour)
	pool.SetStrategy(LeastUsed)
	pool.index = 0
	t0 := time.Now().Add(-time.Minute)
	reset := time.Now().Add(3 * time.Hour)

	low := newUsageClient(t, "low", makeUsage(0.10, 0.20, t0, reset))
	mid := newUsageClient(t, "mid", makeUsage(0.16, 0.20, t0, reset))
	high := newUsageClient(t, "high", makeUsage(0.80, 0.20, t0, reset))
	pool.Add(low, "low")
	pool.Add(mid, "mid")
	pool.Add(high, "high")

	// Initially low is 6% below mid (outside the 5% band); after several dispatches, temporary weight brings low into mid's band and spills over to mid.
	counts := map[string]int{}
	for range 6 {
		_, got := pool.NextForModelExcluding("", "", nil)
		counts[got]++
	}
	if counts["low"] == 0 || counts["mid"] == 0 || counts["high"] != 0 {
		t.Fatalf("counts before refresh = %v, want both low and mid used and high=0", counts)
	}

	// Once official usage refreshes (FetchedAt changes), temporary dispatch counts reset and selection strictly returns to low.
	t1 := time.Now()
	low.SetCachedUsage(makeUsage(0.10, 0.20, t1, reset))
	mid.SetCachedUsage(makeUsage(0.30, 0.20, t1, reset))
	_, got := pool.NextForModelExcluding("", "", nil)
	if got != "low" {
		t.Fatalf("after refresh picked %q, want low", got)
	}
	if pool.entry("low").dispatches != 1 {
		t.Fatalf("low dispatches after refresh and one pick = %d, want 1", pool.entry("low").dispatches)
	}
}

func TestLeastUsedTreatsExpiredResetAsZero(t *testing.T) {
	pool := NewAccountPool(time.Minute, time.Hour)
	pool.SetStrategy(LeastUsed)
	pool.index = 0
	now := time.Now()

	// a's 5-hour window is past its reset time, so it should compare as 0%.
	pool.Add(newUsageClient(t, "a", makeUsage(0.90, 0.20, now, now.Add(-time.Minute))), "a")
	pool.Add(newUsageClient(t, "b", makeUsage(0.20, 0.20, now, now.Add(2*time.Hour))), "b")

	_, got := pool.NextForModelExcluding("", "", nil)
	if got != "a" {
		t.Fatalf("picked %q, want a with expired reset", got)
	}
}

func TestLeastUsedHandlesMissingUsageAndBusyAccount(t *testing.T) {
	pool := NewAccountPool(time.Minute, time.Hour)
	pool.SetStrategy(LeastUsed)
	pool.index = 0
	now := time.Now()
	reset := now.Add(3 * time.Hour)

	low := newUsageClient(t, "low", makeUsage(0.10, 0.10, now, reset))
	noUsage := newUsageClient(t, "no-usage", nil)
	high := newUsageClient(t, "high", makeUsage(0.80, 0.80, now, reset))
	// Give no-usage the same pro tier so context windows match.
	noUsage.SetCachedUsage(&gemini.UsageInfo{Tier: "pro", TierCode: 2, FetchedAt: now})

	pool.Add(low, "low")
	pool.Add(noUsage, "no-usage")
	pool.Add(high, "high")

	// When low is busy, prefer idle no-usage (45% average) over high (80%).
	release, ok := low.TryAcquireRequest()
	if !ok {
		t.Fatal("failed to acquire low")
	}
	defer release()

	_, got := pool.NextForModelExcluding("", "", nil)
	if got != "no-usage" {
		t.Fatalf("picked %q, want no-usage when low is busy", got)
	}
}
