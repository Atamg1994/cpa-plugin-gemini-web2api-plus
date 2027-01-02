package adapter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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

// firstEventSampleLimit is the number of recent primary first-event latency samples retained per model
const firstEventSampleLimit = 200

// firstEventSampleAge is the maximum age of first-event samples included in statistics
const firstEventSampleAge = 24 * time.Hour

// firstEventMinSamples is the minimum number of samples required for adaptive hedging; hedging does not trigger below this threshold
const firstEventMinSamples = 20

// hedgeLimit is the maximum number of concurrent hedged requests
const hedgeLimit = 4

// hedgeRecheck is the retry interval before attempting to launch a hedge again when no idle account is available
const hedgeRecheck = 2 * time.Second

// slotYieldAfter is how long to wait without a first event before yielding the account's request slot, matching upstream rate-limit recovery time
var slotYieldAfter = time.Minute

// FirstEventHedge configures first-event request hedging: Auto uses each model's 24h primary first-event p95 wait; otherwise After > 0 sets a fixed delay threshold (0 disables); Models lists the model IDs eligible for hedging
type FirstEventHedge struct {
	Auto   bool
	After  time.Duration
	Models []string
}

// hedgeSettings holds the active first-event hedging configuration
var hedgeSettings atomic.Pointer[FirstEventHedge]

func init() {
	hedgeSettings.Store(&FirstEventHedge{Models: config.SplitList(config.Defaults["FIRST_EVENT_HEDGE_MODELS"])})
}

// firstEventTimeout is the maximum duration (ns) a single attempt waits for the first upstream event (0 means unlimited)
var firstEventTimeout atomic.Int64

// SetFirstEventTimeout sets the maximum duration a single attempt waits for the first upstream event (0 disables), taking effect on the next request
func SetFirstEventTimeout(timeout time.Duration) {
	firstEventTimeout.Store(int64(max(timeout, 0)))
}

// backgroundJobKey marks a request as running in the background, exempt from FIRST_EVENT_TIMEOUT
type backgroundJobKey struct{}

// withBackgroundJob marks ctx as belonging to a background generation job
func withBackgroundJob(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundJobKey{}, true)
}

// isBackgroundJob reports whether ctx belongs to a background generation job
func isBackgroundJob(ctx context.Context) bool {
	background, _ := ctx.Value(backgroundJobKey{}).(bool)
	return background
}

// firstEventTimeoutError is the timeout reason when an attempt receives no upstream content event within FIRST_EVENT_TIMEOUT
type firstEventTimeoutError struct {
	timeout time.Duration
}

// Error returns the timeout description
func (e *firstEventTimeoutError) Error() string {
	return fmt.Sprintf("upstream did not return first event within %s (FIRST_EVENT_TIMEOUT)", e.timeout)
}

// SetFirstEventHedge replaces the first-event hedging configuration, taking effect on the next request
func SetFirstEventHedge(value FirstEventHedge) {
	value.Models = slices.Clone(value.Models)
	hedgeSettings.Store(&value)
}

// activeHedges tracks the number of currently running hedged requests
var activeHedges atomic.Int32

// firstEventSample records how long a primary request waited from send until first event or replacement by a hedge
type firstEventSample struct {
	at   time.Time
	wait time.Duration
}

// firstEventStats stores recent primary first-event wait durations per model; hedged attempts are excluded
type firstEventStats struct {
	mu      sync.Mutex
	samples map[string][]firstEventSample
}

// firstEvents holds the shared first-event latency samples across all requests
var firstEvents = &firstEventStats{samples: make(map[string][]firstEventSample)}

// observe records one primary request sample under the model's canonical ID, retaining the latest firstEventSampleLimit samples per model
func (stats *firstEventStats) observe(model string, at time.Time, wait time.Duration) {
	model = gemini.CanonicalModelID(model)
	stats.mu.Lock()
	defer stats.mu.Unlock()
	samples := append(stats.samples[model], firstEventSample{at: at, wait: wait})
	stats.samples[model] = samples[max(0, len(samples)-firstEventSampleLimit):]
}

// p95 returns the nearest-rank p95 wait and sample count within firstEventSampleAge for the model's canonical ID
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

// seed populates primary request samples within firstEventSampleAge from the request ledger: superseded primaries use their waited duration; otherwise records with only lost hedges or no attempt entries use FirstEventMS minus QueueMS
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

// FirstEventP95 returns the 24h primary first-event p95 latency and sample count for model; ready is true when enough samples exist for auto hedging
func FirstEventP95(model string) (p95 time.Duration, samples int, ready bool) {
	p95, samples = firstEvents.p95(model, time.Now())
	return p95, samples, samples >= firstEventMinSamples
}

// hedgeDelay returns how long a primary request for model waits before launching a hedge, or false if hedging is disabled
func hedgeDelay(model string) (time.Duration, bool) {
	settings := hedgeSettings.Load()
	model = gemini.CanonicalModelID(model)
	group := gemini.ModelGroup(model)
	if !slices.ContainsFunc(settings.Models, func(id string) bool {
		return gemini.CanonicalModelID(id) == model || gemini.ModelGroup(id) == group
	}) {
		return 0, false
	}
	if !settings.Auto {
		return settings.After, settings.After > 0
	}
	p95, samples := firstEvents.p95(model, time.Now())
	return p95, samples >= firstEventMinSamples
}

// errSuperseded indicates that the other attempt returned the first event sooner and this attempt was cancelled
var errSuperseded = errors.New("other attempt returned first event first")

// attemptRunner runs a single generation attempt on the given account, passing events to emit
type attemptRunner func(ctx context.Context, client *gemini.Client, accountID string, emit func(gemini.Event) error) (generationResult, error)

// generationAttempt tracks an in-flight upstream generation attempt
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
	// panicked stores the panic value and stack trace when an attempt panics, to be rethrown on the caller goroutine
	panicked any
}

// rethrow rethrows any panic captured during the attempt on the caller goroutine so gin Recovery returns 500
func (attempt *generationAttempt) rethrow() {
	if attempt.panicked != nil {
		panic(attempt.panicked)
	}
}

// outputGate grants exclusive client output ownership to whichever of the primary or hedged attempt produces the first content event
type outputGate struct {
	mu       sync.Mutex
	canHedge bool
	racing   bool
	winner   *generationAttempt
	// usageSent tracks whether initial input usage has been emitted so the other attempt does not duplicate it
	usageSent bool
}

// contentEvent reports whether an event represents upstream beginning to output answer content
func contentEvent(event gemini.Event) bool {
	switch event.Kind {
	case gemini.EventText, gemini.EventThought, gemini.EventCode, gemini.EventMedia, gemini.EventImageProgress:
		return event.Candidate == 0
	}
	return false
}

// emitter returns the event callback for an attempt: competes for output ownership on the first content event, flushes buffered events on win, cancels on loss, and passes primary events directly when not racing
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
		case !racing && !attempt.hedge && (!g.canHedge || !usageOnly(event)):
			return forward(event)
		}
		pending = append(pending, event)
		return nil
	}
}

// yieldingRelease returns the cleanup release function, the first-content notification callback, and the background polling yield coordinator: releases the request slot early if first-event wait exceeds slotYieldAfter so other requests can use the account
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

// startAttempt runs a generation attempt asynchronously on client, releasing the slot and reporting account status on completion; superseded, first-event-timed-out, or panicked attempts do not report account failures
func startAttempt(ctx context.Context, pool *balancer.AccountPool, gate *outputGate, client *gemini.Client, accountID string, release func(), hedge bool, allowYield bool, run attemptRunner, onEvent func(gemini.Event) error, model string, onDone func()) *generationAttempt {
	attemptCtx, cancelCause := context.WithCancelCause(ctx)
	cancel := func() { cancelCause(context.Canceled) }
	attempt := &generationAttempt{
		accountID: accountID, hedge: hedge, trace: logging.FromContext(ctx), started: time.Now(), cancel: cancel,
		claimed: make(chan struct{}), done: make(chan struct{}),
	}
	var late *firstEventTimeoutError
	stopTimeout := func() {}
	if timeout := time.Duration(firstEventTimeout.Load()); timeout > 0 && !isBackgroundJob(ctx) {
		late = &firstEventTimeoutError{timeout: timeout}
		var mu sync.Mutex
		stopped := false
		timer := time.AfterFunc(timeout, func() {
			mu.Lock()
			defer mu.Unlock()
			if !stopped {
				cancelCause(late)
			}
		})
		stopTimeout = func() {
			mu.Lock()
			stopped = true
			mu.Unlock()
			timer.Stop()
		}
	}
	emit := gate.emitter(attempt, onEvent)
	finish := release
	firstContent := func() {}
	// When slot yielding is disabled, return alreadyReleased=true so awaitTurn keeps the slot until attempt completion.
	var suspend gemini.SlotYieldController = func() (func(), bool) { return func() {}, true }
	if allowYield {
		finish, firstContent, suspend = yieldingRelease(client, release)
	}
	attemptCtx = gemini.WithSlotYieldController(attemptCtx, suspend)
	go func() {
		defer close(attempt.done)
		if onDone != nil {
			defer onDone()
		}
		defer stopTimeout()
		defer cancel()
		defer finish()
		defer func() {
			if recovered := recover(); recovered != nil {
				attempt.panicked = fmt.Sprintf("%v\n%s", recovered, debug.Stack())
			}
		}()
		firstContentSeen := false
		attempt.result, attempt.err = run(attemptCtx, client, accountID, func(event gemini.Event) error {
			if contentEvent(event) || event.Kind == gemini.EventMCPTool {
				firstContentSeen = true
				firstContent()
				stopTimeout()
			}
			return emit(event)
		})
		stopTimeout()
		if late != nil && !firstContentSeen && ctx.Err() == nil && errors.Is(context.Cause(attemptCtx), late) {
			var protocolErr *gemini.ProtocolError
			if attempt.err == nil || !errors.As(attempt.err, &protocolErr) {
				attempt.err = &gemini.ProtocolError{
					HTTPStatus: http.StatusGatewayTimeout,
					Code:       http.StatusGatewayTimeout,
					Message:    late.Error(),
					Retryable:  true,
					Cause:      late,
				}
			}
		}
		switch {
		case attempt.err == nil && attemptCtx.Err() == nil:
			pool.ReportSuccessAt(accountID, model, attempt.started)
		case attemptCtx.Err() == nil && retryableAccountError(attempt.err) && !isOutputMismatchError(attempt.err):
			if usageLimitError(attempt.err) {
				_, _ = client.FetchUsage(attemptCtx)
			}
			pool.ReportFailureContext(ctx, accountID, model, attempt.err)
		}
	}()
	return attempt
}

// hedgeTarget specifies the hedge plan for a primary request: wait threshold, excluded accounts (joined by the primary account if it fails mid-race), and hedge runner
type hedgeTarget struct {
	delay    time.Duration
	excluded map[string]struct{}
	run      attemptRunner
}

// raceFirstEvent runs the primary request on client; when target is non-nil and the first-event wait exceeds target.delay, it starts a hedge on an idle account; whichever emits the first content event continues outputting while the other is cancelled; returns the winning or last-failing result, accountID, whether hedge won, and error.
func raceFirstEvent(ctx context.Context, pool *balancer.AccountPool, model string, client *gemini.Client, accountID string, release func(), allowYield bool, run attemptRunner, onEvent func(gemini.Event) error, target *hedgeTarget) (generationResult, string, bool, error) {
	trace := logging.FromContext(ctx)
	gate := &outputGate{canHedge: target != nil}
	primary := startAttempt(ctx, pool, gate, client, accountID, release, false, allowYield, run, onEvent, model, nil)
	var hedge *generationAttempt
	var check <-chan time.Time
	if target != nil {
		timer := time.NewTimer(target.delay)
		defer timer.Stop()
		check = timer.C
	}
	primaryClaimed, primaryDone := primary.claimed, primary.done
	var hedgeClaimed, hedgeDone chan struct{}
	primaryWins := func() (generationResult, string, bool, error) {
		if hedgeDone != nil {
			hedge.cancel()
			trace.HedgeSuperseded(hedge.accountID, time.Since(hedge.started), "primary returned first event sooner")
			trace.Progress("INFO", primary.accountID, "Primary request won; cancelling hedge", "hedge_account", hedge.accountID)
		}
		<-primary.done
		primary.rethrow()
		return primary.result, primary.accountID, false, primary.err
	}
	hedgeWins := func() (generationResult, string, bool, error) {
		waited := time.Since(primary.started)
		reason := ""
		if primaryDone != nil {
			primary.cancel()
			firstEvents.observe(model, time.Now(), waited)
			reason = "superseded by hedge after waiting " + waited.Round(time.Second).String() + " for first event"
		}
		trace.AdoptHedge(hedge.trace, reason)
		trace.Progress("INFO", hedge.accountID, "Hedge request won", "primary_waited", waited.Round(time.Millisecond))
		<-hedge.done
		hedge.rethrow()
		return hedge.result, hedge.accountID, true, hedge.err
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
				if hedgeDone != nil {
					hedge.cancel()
				}
				return primary.result, primary.accountID, false, primary.err
			}
			if primary.err == nil || hedgeDone == nil {
				return primaryWins()
			}
			primaryClaimed, primaryDone, check = nil, nil, nil
			target.excluded[primary.accountID] = struct{}{}
			trace.AttemptFailed(primary.accountID, upstreamStatus(primary.err), primary.err)
			trace.Progress("WARN", primary.accountID, "Primary request failed; waiting for hedge", "hedge_account", hedge.accountID, "reason", logging.SanitizeError(primary.err.Error()))
		case <-hedgeDone:
			hedge.rethrow()
			if hedge.err == nil {
				return hedgeWins()
			}
			if primaryDone == nil {
				return hedge.result, hedge.accountID, true, hedge.err
			}
			hedgeClaimed, hedgeDone = nil, nil
			trace.HedgeSuperseded(hedge.accountID, time.Since(hedge.started), "hedge failed: "+logging.SanitizeError(hedge.err.Error()))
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
			hedgeClient, hedgeAccountID, hedgeRelease := pool.TryAcquireIdle(ctx, model, excluded)
			if hedgeClient == nil {
				activeHedges.Add(-1)
				check = time.After(hedgeRecheck)
				continue
			}
			gate.mu.Lock()
			gate.racing = true
			gate.mu.Unlock()
			trace.Progress("WARN", hedgeAccountID, "Launching hedge request", "primary_waited", time.Since(primary.started).Round(time.Millisecond), "threshold", target.delay.Round(time.Millisecond), "primary_account", accountID)
			hedge = startAttempt(logging.WithRequest(ctx, trace.Hedge()), pool, gate, hedgeClient, hedgeAccountID, hedgeRelease, true, true, target.run, onEvent, model, func() {
				activeHedges.Add(-1)
			})
			hedgeClaimed, hedgeDone = hedge.claimed, hedge.done
		}
	}
}
