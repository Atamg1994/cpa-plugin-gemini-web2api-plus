package adapter

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
)

// firstEventSampleLimit is the number of recent primary-request first-event samples kept per model
const firstEventSampleLimit = 200

// firstEventSampleAge is the maximum age of first-event samples included in statistics
const firstEventSampleAge = 24 * time.Hour

// firstEventMinSamples is the minimum sample count required before adaptive hedging triggers
const firstEventMinSamples = 20

// hedgeLimit is the maximum number of concurrent hedge requests
const hedgeLimit = 4

// hedgeRecheck is the retry interval for launching a hedge request when no idle account is available
const hedgeRecheck = 2 * time.Second

// slotYieldAfter is how long to wait without a first event before yielding the account request slot, matching upstream rate-limit recovery duration
var slotYieldAfter = time.Minute

// FirstEventHedge configures first-event hedging: Auto uses each model's 24h primary-request first-event p95, otherwise After > 0 sets a fixed delay and 0 disables hedging; Models lists eligible model IDs
type FirstEventHedge struct {
	Auto   bool
	After  time.Duration
	Models []string
}

// hedgeSettings holds the current first-event hedge configuration
var hedgeSettings atomic.Pointer[FirstEventHedge]

func init() {
	hedgeSettings.Store(&FirstEventHedge{Auto: true, Models: config.SplitList(config.Defaults["FIRST_EVENT_HEDGE_MODELS"])})
}

// SetFirstEventHedge replaces the first-event hedge configuration, taking effect on the next request
func SetFirstEventHedge(value FirstEventHedge) {
	value.Models = slices.Clone(value.Models)
	hedgeSettings.Store(&value)
}

// activeHedges tracks the number of in-flight hedge requests
var activeHedges atomic.Int32

// firstEventSample records how long a primary request waited from send until its first event or supersession by a hedge
type firstEventSample struct {
	at   time.Time
	wait time.Duration
}

// firstEventStats stores recent primary-request first-event wait times per model (hedge requests excluded)
type firstEventStats struct {
	mu      sync.Mutex
	samples map[string][]firstEventSample
}

// firstEvents holds shared first-event samples across all requests
var firstEvents = &firstEventStats{samples: make(map[string][]firstEventSample)}

// observe records a primary-request sample under the model's current canonical ID, keeping only the latest firstEventSampleLimit samples per model
func (stats *firstEventStats) observe(model string, at time.Time, wait time.Duration) {
	model = gemini.CanonicalModelID(model)
	stats.mu.Lock()
	defer stats.mu.Unlock()
	samples := append(stats.samples[model], firstEventSample{at: at, wait: wait})
	stats.samples[model] = samples[max(0, len(samples)-firstEventSampleLimit):]
}

// p95 returns the nearest-rank p95 wait time and sample count within firstEventSampleAge for the model's current canonical ID
func (stats *firstEventStats) p95(model string, now time.Time) (time.Duration, int) {
	model = gemini.CanonicalModelID(model)
	stats.mu.Lock()
	var waits []time.Duration
	for _, sample := range stats.samples[model] {
		if now.Sub(sample.at) <= firstEventSampleAge {
			waits = append(waits, sample.wait)
		}
	}
	stats.mu.Unlock()
	if len(waits) == 0 {
		return 0, 0
	}
	slices.Sort(waits)
	return waits[(len(waits)*95+99)/100-1], len(waits)
}

// seed backfills primary-request samples within firstEventSampleAge from the request ledger: superseded primary attempts use their waited duration, and entries with only failed hedges or no attempt records use first-event minus queue time
func (stats *firstEventStats) seed(store *requestdb.Store) {
	now := time.Now()
	page, err := store.Records(context.Background(), requestdb.UsageRecordQuery{From: now.Add(-firstEventSampleAge), To: now, Limit: firstEventSampleLimit * 50})
	if err != nil {
		logging.Warn(logging.SourceService, "Failed to load first-event samples", "reason", err)
		return
	}
	slices.Reverse(page.Items)
	for _, record := range page.Items {
		model := config.MapModel(record.Model)
		superseded := slices.IndexFunc(record.Attempts, func(attempt logging.Attempt) bool { return attempt.Superseded && !attempt.Hedge })
		switch {
		case superseded >= 0:
			stats.observe(model, record.Time, time.Duration(record.Attempts[superseded].DurationMS)*time.Millisecond)
		case record.FirstEventMS > 0 && !slices.ContainsFunc(record.Attempts, func(attempt logging.Attempt) bool { return !attempt.Hedge }):
			stats.observe(model, record.Time, time.Duration(record.FirstEventMS-record.QueueMS)*time.Millisecond)
		}
	}
}

// FirstEventP95 returns the 24h primary-request first-event p95 wait time and sample count for a model; ready indicates enough samples exist for auto mode
func FirstEventP95(model string) (p95 time.Duration, samples int, ready bool) {
	p95, samples = firstEvents.p95(model, time.Now())
	return p95, samples, samples >= firstEventMinSamples
}

// hedgeDelay returns how long a primary request should wait before launching a hedge request, or false when hedging is disabled
func hedgeDelay(model string) (time.Duration, bool) {
	settings := hedgeSettings.Load()
	model = gemini.CanonicalModelID(model)
	if !slices.ContainsFunc(settings.Models, func(id string) bool { return gemini.CanonicalModelID(id) == model }) {
		return 0, false
	}
	if !settings.Auto {
		return settings.After, settings.After > 0
	}
	p95, samples := firstEvents.p95(model, time.Now())
	return p95, samples >= firstEventMinSamples
}

// errSuperseded indicates the other attempt returned the first event first and this attempt was cancelled
var errSuperseded = errors.New("other attempt returned first event first")

// attemptRunner executes a generation attempt on the specified account, passing events to emit
type attemptRunner func(ctx context.Context, client *gemini.Client, accountID string, emit func(gemini.Event) error) (generationResult, error)

// generationAttempt represents an in-flight upstream generation attempt
type generationAttempt struct {
	accountID string
	hedge     bool
	trace     *logging.Request
	started   time.Time
	cancel    context.CancelFunc
	// claimed is closed when this attempt wins client output ownership
	claimed chan struct{}
	done    chan struct{}
	result  generationResult
	err     error
	// panicked holds any recovered panic value and stack trace, to be rethrown on the caller goroutine
	panicked any
}

// rethrow re-raises any panic captured during the attempt on the caller goroutine for gin Recovery to return 500
func (attempt *generationAttempt) rethrow() {
	if attempt.panicked != nil {
		panic(attempt.panicked)
	}
}

// outputGate ensures whichever of the primary or hedge attempt emits the first content event exclusively owns client output
type outputGate struct {
	mu     sync.Mutex
	racing bool
	winner *generationAttempt
	// usageSent records that initial prompt usage has been emitted so duplicate events from the other attempt are suppressed
	usageSent bool
}

// contentEvent reports whether an event represents actual reply content starting from candidate 0
func contentEvent(event gemini.Event) bool {
	switch event.Kind {
	case gemini.EventText, gemini.EventThought, gemini.EventCode, gemini.EventMedia, gemini.EventImageProgress:
		return event.Candidate == 0
	}
	return false
}

// emitter returns the event sink for an attempt: claims client output on the first content event and flushes buffered events, cancels on loss, or forwards primary events directly when not racing
func (g *outputGate) emitter(attempt *generationAttempt, onEvent func(gemini.Event) error) func(gemini.Event) error {
	var pending []gemini.Event
	forward := func(event gemini.Event) error {
		if usageOnly(event) {
			g.mu.Lock()
			sent := g.usageSent
			g.usageSent = true
			g.mu.Unlock()
			if sent {
				return nil
			}
		}
		if onEvent == nil {
			return nil
		}
		return onEvent(event)
	}
	return func(event gemini.Event) error {
		g.mu.Lock()
		if g.winner == nil && contentEvent(event) {
			g.winner = attempt
			close(attempt.claimed)
		}
		winner, racing := g.winner, g.racing
		g.mu.Unlock()
		switch {
		case winner == attempt:
			for _, held := range pending {
				if err := forward(held); err != nil {
					return err
				}
			}
			pending = nil
			return forward(event)
		case winner != nil:
			attempt.cancel()
			return errSuperseded
		case !racing && !attempt.hedge:
			return forward(event)
		}
		pending = append(pending, event)
		return nil
	}
}

// yieldingRelease returns the finish release func, first-content notification func, and background-poll yield controller, releasing the request slot early if waiting past slotYieldAfter so other requests can use the account
func yieldingRelease(client *gemini.Client, release func()) (func(), func(), gemini.SlotYieldController) {
	var mu sync.Mutex
	var endYield func()
	released := false
	timer := time.AfterFunc(slotYieldAfter, func() {
		mu.Lock()
		defer mu.Unlock()
		if released {
			return
		}
		end, ok := client.YieldRequest()
		if !ok {
			return
		}
		endYield, released = end, true
		release()
	})
	finish := func() {
		timer.Stop()
		mu.Lock()
		defer mu.Unlock()
		if endYield != nil {
			endYield()
		}
		if !released {
			released = true
			release()
		}
	}
	suspend := func() (func(), bool) {
		timer.Stop()
		mu.Lock()
		defer mu.Unlock()
		if released {
			if endYield != nil {
				endYield()
				endYield = nil
			}
			return func() {}, true
		}
		released = true
		return func() {
			mu.Lock()
			defer mu.Unlock()
			released = false
		}, false
	}
	return finish, func() { timer.Stop() }, suspend
}

// startAttempt runs a generation attempt in the background on client, releasing the slot and reporting account status on completion (superseded or panicked attempts do not report)
func startAttempt(ctx context.Context, pool *balancer.AccountPool, gate *outputGate, client *gemini.Client, accountID string, release func(), hedge bool, run attemptRunner, onEvent func(gemini.Event) error, model string) *generationAttempt {
	attemptCtx, cancel := context.WithCancel(ctx)
	attempt := &generationAttempt{
		accountID: accountID, hedge: hedge, trace: logging.FromContext(ctx), started: time.Now(), cancel: cancel,
		claimed: make(chan struct{}), done: make(chan struct{}),
	}
	emit := gate.emitter(attempt, onEvent)
	finish, firstContent, suspend := yieldingRelease(client, release)
	attemptCtx = gemini.WithSlotYieldController(attemptCtx, suspend)
	go func() {
		defer close(attempt.done)
		defer cancel()
		defer finish()
		defer func() {
			if recovered := recover(); recovered != nil {
				attempt.panicked = fmt.Sprintf("%v\n%s", recovered, debug.Stack())
			}
		}()
		attempt.result, attempt.err = run(attemptCtx, client, accountID, func(event gemini.Event) error {
			if contentEvent(event) {
				firstContent()
			}
			return emit(event)
		})
		switch {
		case attempt.err == nil:
			pool.ReportSuccess(accountID, model)
		case attemptCtx.Err() == nil && retryableAccountError(attempt.err) && !isOutputMismatchError(attempt.err):
			if usageLimitError(attempt.err) {
				_, _ = client.FetchUsage(attemptCtx)
			}
			pool.ReportFailure(accountID, model, attempt.err)
		}
	}()
	return attempt
}

// hedgeTarget describes the hedge plan for a primary request: wait threshold, excluded accounts (including primary on race failure), and the hedge runner
type hedgeTarget struct {
	delay    time.Duration
	excluded map[string]struct{}
	run      attemptRunner
}

// raceFirstEvent runs the primary attempt on client; when target is non-nil and waiting exceeds the threshold, it launches a hedge on an idle account, lets the first to emit content continue, cancels the loser, and returns the winner or last failure
func raceFirstEvent(ctx context.Context, pool *balancer.AccountPool, model string, client *gemini.Client, accountID string, release func(), run attemptRunner, onEvent func(gemini.Event) error, target *hedgeTarget) (generationResult, string, error) {
	trace := logging.FromContext(ctx)
	gate := &outputGate{}
	primary := startAttempt(ctx, pool, gate, client, accountID, release, false, run, onEvent, model)
	var hedge *generationAttempt
	var check <-chan time.Time
	if target != nil {
		timer := time.NewTimer(target.delay)
		defer timer.Stop()
		check = timer.C
	}
	defer func() {
		if hedge != nil {
			activeHedges.Add(-1)
		}
	}()
	primaryClaimed, primaryDone := primary.claimed, primary.done
	var hedgeClaimed, hedgeDone chan struct{}
	primaryWins := func() (generationResult, string, error) {
		if hedgeDone != nil {
			hedge.cancel()
			trace.HedgeSuperseded(hedge.accountID, time.Since(hedge.started), "Primary request returned first event first")
			trace.Progress("INFO", primary.accountID, "Primary request won; cancelling hedge request", "hedge_account", hedge.accountID)
		}
		<-primary.done
		primary.rethrow()
		return primary.result, primary.accountID, primary.err
	}
	hedgeWins := func() (generationResult, string, error) {
		waited := time.Since(primary.started)
		reason := ""
		if primaryDone != nil {
			primary.cancel()
			firstEvents.observe(model, time.Now(), waited)
			reason = "Superseded by hedge request after waiting " + waited.Round(time.Second).String() + " for first event"
		}
		trace.AdoptHedge(hedge.trace, reason)
		trace.Progress("INFO", hedge.accountID, "Hedge request won", "primary_waited", waited.Round(time.Millisecond))
		<-hedge.done
		hedge.rethrow()
		return hedge.result, hedge.accountID, hedge.err
	}
	for {
		select {
		case <-primaryClaimed:
			firstEvents.observe(model, time.Now(), time.Since(primary.started))
			return primaryWins()
		case <-hedgeClaimed:
			return hedgeWins()
		case <-primaryDone:
			primary.rethrow()
			if ctx.Err() != nil {
				return primary.result, primary.accountID, primary.err
			}
			if primary.err == nil || hedgeDone == nil {
				return primaryWins()
			}
			primaryClaimed, primaryDone, check = nil, nil, nil
			target.excluded[primary.accountID] = struct{}{}
			trace.AttemptFailed(primary.accountID, upstreamStatus(primary.err), primary.err, false)
			trace.Progress("WARN", primary.accountID, "Primary request failed; waiting for hedge request", "hedge_account", hedge.accountID, "reason", logging.SanitizeError(primary.err.Error()))
		case <-hedgeDone:
			hedge.rethrow()
			if hedge.err == nil {
				return hedgeWins()
			}
			if primaryDone == nil {
				return hedge.result, hedge.accountID, hedge.err
			}
			hedgeClaimed, hedgeDone = nil, nil
			trace.HedgeSuperseded(hedge.accountID, time.Since(hedge.started), "Hedge request failed: "+logging.SanitizeError(hedge.err.Error()))
		case <-check:
			check = nil
			if activeHedges.Add(1) > hedgeLimit {
				activeHedges.Add(-1)
				check = time.After(hedgeRecheck)
				continue
			}
			excluded := map[string]struct{}{accountID: {}}
			for id := range target.excluded {
				excluded[id] = struct{}{}
			}
			hedgeClient, hedgeAccountID, hedgeRelease := pool.TryAcquireIdle(ctx, model, excluded, accountID)
			if hedgeClient == nil {
				activeHedges.Add(-1)
				check = time.After(hedgeRecheck)
				continue
			}
			gate.mu.Lock()
			gate.racing = true
			gate.mu.Unlock()
			trace.Progress("WARN", hedgeAccountID, "Hedge request started", "primary_waited", time.Since(primary.started).Round(time.Millisecond), "threshold", target.delay.Round(time.Millisecond), "primary_account", accountID)
			hedge = startAttempt(logging.WithRequest(ctx, trace.Hedge()), pool, gate, hedgeClient, hedgeAccountID, hedgeRelease, true, target.run, onEvent, model)
			hedgeClaimed, hedgeDone = hedge.claimed, hedge.done
		}
	}
}
