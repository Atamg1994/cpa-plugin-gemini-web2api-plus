package balancer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
)

type pinnedAccountContextKey struct{}

// WithPinnedAccountID attaches the specified account ID to the request context.
func WithPinnedAccountID(ctx context.Context, accountID string) context.Context {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, pinnedAccountContextKey{}, accountID)
}

// PinnedAccountIDFromContext returns the pinned account ID from the request context.
func PinnedAccountIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	val, _ := ctx.Value(pinnedAccountContextKey{}).(string)
	return strings.TrimSpace(val)
}

// SourceGuest is the source identifier for the guest session.
const SourceGuest = "guest"

// Account states.
const (
	StateInitializing = "initializing"
	StateReady        = "ready"
	StateCooldown     = "cooldown"
	StateAuthRequired = "auth_required"
	StateUnavailable  = "unavailable"
	StateDisabled     = "disabled"
)

// AccountInfo describes an account's credential source and network exit.
type AccountInfo struct {
	// Source is "chrome" (Chrome Profile import, renewable), "cookie" (Cookie header import), or "guest" (unauthenticated guest session).
	Source string
	// Profile is the Chrome profile directory name for Chrome imports.
	Profile string
	// Proxy is the proxy URL actually used by the account.
	Proxy string
	// ProxySource is the proxy source: "fixed" (account fixed proxy), "direct" (direct connection), "pool" (proxy pool), or "system" (system proxy).
	ProxySource string
	// Path is the auth state file path.
	Path string
}

type cooldown struct {
	until  time.Time
	reason string
	// cause is the upstream error that triggered the cooldown.
	cause string
}

type accountEntry struct {
	Client           *gemini.Client
	AccountID        string
	Info             AccountInfo
	State            string
	LastError        string
	LastErrorAt      time.Time
	LastUsed         time.Time
	ReadyAt          time.Time
	Cooldown         cooldown
	ModelCooldowns   map[string]cooldown
	ConsecutiveFails int
	// registered is the account's registration sequence number.
	registered int
}

// ModelCooldown represents a cooldown for a single model.
type ModelCooldown struct {
	Model  string    `json:"model"`
	Until  time.Time `json:"until"`
	Reason string    `json:"reason"`
}

// AccountStatus holds an account's scheduling state, tier, cooldowns, and recent error.
type AccountStatus struct {
	AccountID        string            `json:"account_id"`
	State            string            `json:"state"`
	Enabled          bool              `json:"enabled"`
	Source           string            `json:"source,omitempty"`
	Profile          string            `json:"profile,omitempty"`
	Proxy            string            `json:"proxy,omitempty"`
	ProxySource      string            `json:"proxy_source,omitempty"`
	FixedProxy       string            `json:"fixed_proxy,omitempty"`
	Tier             string            `json:"tier,omitempty"`
	ContextWindow    int               `json:"context_window,omitempty"`
	Models           []string          `json:"models"`
	Pending          int               `json:"pending"`
	LastUsed         *time.Time        `json:"last_used,omitempty"`
	ReadyAt          *time.Time        `json:"ready_at,omitempty"`
	CooldownUntil    *time.Time        `json:"cooldown_until,omitempty"`
	CooldownReason   string            `json:"cooldown_reason,omitempty"`
	ModelCooldowns   []ModelCooldown   `json:"model_cooldowns,omitempty"`
	ConsecutiveFails int               `json:"consecutive_failures"`
	LastError        string            `json:"last_error,omitempty"`
	LastErrorAt      *time.Time        `json:"last_error_at,omitempty"`
	Usage            *gemini.UsageInfo `json:"usage,omitempty"`
}

// PoolStatus summarizes the account pool state.
type PoolStatus struct {
	Total        int             `json:"total"`
	Available    int             `json:"available"`
	CoolingDown  int             `json:"cooling_down"`
	Initializing int             `json:"initializing"`
	AuthRequired int             `json:"auth_required"`
	Unavailable  int             `json:"unavailable"`
	Disabled     int             `json:"disabled"`
	Accounts     []AccountStatus `json:"accounts"`
	// Guest is the status of the guest session, excluded from account counts.
	Guest *AccountStatus `json:"guest,omitempty"`
}

// Ready reports whether a ready account or guest session is available to serve requests.
func (s PoolStatus) Ready() bool {
	return s.Available > 0 || s.Guest != nil && s.Guest.State == StateReady
}

// AccountUsageStatus holds an account's official web usage info.
type AccountUsageStatus struct {
	AccountID string            `json:"account_id"`
	State     string            `json:"state"`
	Usage     *gemini.UsageInfo `json:"usage,omitempty"`
	Error     string            `json:"error,omitempty"`
}

// PoolUsageStatus summarizes official web usage across the pool.
type PoolUsageStatus struct {
	Accounts []AccountUsageStatus `json:"accounts"`
}

type sessionBinding struct {
	AccountID string
	ExpiresAt time.Time
}

// Scheduling strategies.
const (
	// RoundRobin distributes requests across accounts in rotation.
	RoundRobin = "round-robin"
	// FillFirst prefers earlier accounts in order that have an idle request slot.
	FillFirst = "fill-first"
)

// AccountPool schedules requests across healthy accounts and manages account states, cooldowns, and explicit session affinity.
type AccountPool struct {
	strategy      string
	entries       []*accountEntry
	sessions      map[string]sessionBinding
	index         uint64
	cooldown      time.Duration
	sessionTTL    time.Duration
	lastSessionGC time.Time
	mu            sync.Mutex
	transport     func()
	// captcha is invoked when an account is blocked by a captcha challenge page.
	captcha func(accountID string, proxy string, pooled bool)
	// changed is closed and replaced whenever account states, cooldowns, or request slots change, waking waiting requests.
	changed chan struct{}
	// queues holds per-queue-key FIFO wake channels for waiting requests.
	queues map[string][]chan struct{}
	// restored holds cooldowns loaded from the previous run for accounts not yet ready; applied when the account becomes ready.
	restored map[string][]Cooldown
	// saveCooldowns persists all cooldowns whenever cooldowns change.
	saveCooldowns func([]Cooldown)
	// persistMu serializes taking a cooldown snapshot and saving it.
	persistMu sync.Mutex
	// apiKeyAccounts maps each API key to its allowed account IDs; unlisted keys may use all accounts.
	apiKeyAccounts map[string][]string
	// modelAccounts maps each model to its allowed account IDs; unlisted models may use all accounts.
	modelAccounts map[string][]string
	// order lists account IDs in preference order for fill-first.
	order []string
	// registered counts registered accounts and serves as the next registration sequence number.
	registered int
}

// Cooldown represents a cooldown for an account or one of its models; empty Model means the whole account.
type Cooldown struct {
	Account string
	Model   string
	Until   time.Time
	Reason  string
}

// NewAccountPool creates an account pool starting round-robin from a random offset.
func NewAccountPool(cooldown time.Duration, sessionTTL time.Duration) *AccountPool {
	return &AccountPool{
		sessions:   make(map[string]sessionBinding),
		cooldown:   cooldown,
		sessionTTL: sessionTTL,
		index:      rand.Uint64(),
		changed:    make(chan struct{}),
		queues:     make(map[string][]chan struct{}),
		restored:   make(map[string][]Cooldown),
	}
}

// RestoreCooldowns restores cooldowns saved from the previous run, deferring accounts that are not yet ready until they become ready.
func (p *AccountPool) RestoreCooldowns(cooldowns []Cooldown) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, value := range cooldowns {
		if entry := p.entry(value.Account); entry != nil && entry.State == StateReady {
			entry.restore(value)
			continue
		}
		p.restored[value.Account] = append(p.restored[value.Account], value)
	}
}

// OnCooldownChange registers the callback used to save all cooldowns when cooldowns change.
func (p *AccountPool) OnCooldownChange(save func([]Cooldown)) {
	p.mu.Lock()
	p.saveCooldowns = save
	p.mu.Unlock()
}

// Cooldowns returns active account and model cooldowns, including pending cooldowns for accounts not yet ready.
func (p *AccountPool) Cooldowns() []Cooldown {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cooldownsLocked(time.Now())
}

func (p *AccountPool) cooldownsLocked(now time.Time) []Cooldown {
	var cooldowns []Cooldown
	for _, values := range p.restored {
		for _, value := range values {
			if now.Before(value.Until) {
				cooldowns = append(cooldowns, value)
			}
		}
	}
	for _, entry := range p.entries {
		if now.Before(entry.Cooldown.until) {
			cooldowns = append(cooldowns, Cooldown{Account: entry.AccountID, Until: entry.Cooldown.until, Reason: entry.Cooldown.reason})
		}
		for model, value := range entry.ModelCooldowns {
			if now.Before(value.until) {
				cooldowns = append(cooldowns, Cooldown{Account: entry.AccountID, Model: model, Until: value.until, Reason: value.reason})
			}
		}
	}
	return cooldowns
}

// persistCooldowns passes all active cooldowns to the callback registered via OnCooldownChange after a cooldown change.
func (p *AccountPool) persistCooldowns() {
	p.persistMu.Lock()
	defer p.persistMu.Unlock()
	p.mu.Lock()
	save, cooldowns := p.saveCooldowns, p.cooldownsLocked(time.Now())
	p.mu.Unlock()
	if save != nil {
		save(cooldowns)
	}
}

// restore applies a single saved cooldown.
func (e *accountEntry) restore(value Cooldown) {
	if value.Model == "" {
		e.Cooldown = cooldown{until: value.Until, reason: value.Reason}
		return
	}
	e.ModelCooldowns[value.Model] = cooldown{until: value.Until, reason: value.Reason}
}

// SetStrategy sets the scheduling strategy for sessionless requests.
func (p *AccountPool) SetStrategy(strategy string) {
	p.mu.Lock()
	p.strategy = strategy
	p.mu.Unlock()
}

// SetTimings updates the failure cooldown duration and explicit session TTL.
func (p *AccountPool) SetTimings(cooldown time.Duration, sessionTTL time.Duration) {
	p.mu.Lock()
	p.cooldown, p.sessionTTL = cooldown, sessionTTL
	p.mu.Unlock()
}

// Register registers an account as disabled if disabled is true, or initializing otherwise.
func (p *AccountPool) Register(accountID string, info AccountInfo, disabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	state := StateInitializing
	if disabled {
		state = StateDisabled
	}
	if entry := p.entry(accountID); entry != nil {
		entry.Info, entry.State = info, state
		p.sortLocked()
		p.notifyLocked()
		return
	}
	p.entries = append(p.entries, &accountEntry{AccountID: accountID, Info: info, State: state, ModelCooldowns: make(map[string]cooldown), registered: p.registered})
	p.registered++
	p.sortLocked()
}

// Add adds an account whose protocol client is already initialized.
func (p *AccountPool) Add(client *gemini.Client, accountID string) {
	p.Register(accountID, AccountInfo{}, false)
	p.SetClient(accountID, client)
	p.MarkReady(accountID)
}

// SetClient sets the protocol client for an account.
func (p *AccountPool) SetClient(accountID string, client *gemini.Client) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil {
		entry.Client = client
		client.SetReleaseHook(p.notify)
		p.notifyLocked()
	}
}

// MarkReady marks an account as ready and clears its errors and cooldowns.
func (p *AccountPool) MarkReady(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil || entry.State == StateDisabled {
		return
	}
	entry.State, entry.ReadyAt = StateReady, time.Now()
	entry.LastError, entry.LastErrorAt = "", time.Time{}
	entry.Cooldown, entry.ConsecutiveFails = cooldown{}, 0
	for _, value := range p.restored[accountID] {
		entry.restore(value)
	}
	delete(p.restored, accountID)
	p.notifyLocked()
}

// MarkFailed marks an account as unavailable or auth_required and records the reason, returning whether the state changed.
func (p *AccountPool) MarkFailed(accountID string, err error) bool {
	cooled := false
	defer func() {
		if cooled {
			p.persistCooldowns()
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil || entry.State == StateDisabled {
		return false
	}
	state := StateUnavailable
	if gemini.IsAuthenticationError(err) {
		state = StateAuthRequired
	}
	p.reportTransport(err)
	if errors.Is(err, gemini.ErrCaptcha) {
		if p.captcha != nil {
			cooled = p.coolExitLocked(entry.Info.Proxy, time.Now().Add(CaptchaCooldown))
		}
		p.reportCaptcha(entry)
	}
	changed := entry.State != state || entry.LastError != errorText(err)
	entry.State = state
	entry.LastError, entry.LastErrorAt = errorText(err), time.Now()
	p.notifyLocked()
	return changed
}

// RecordError records an account's latest background error without changing its scheduling state.
func (p *AccountPool) RecordError(accountID string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil {
		entry.LastError, entry.LastErrorAt = errorText(err), time.Now()
	}
	p.reportTransport(err)
}

// OnTransportError sets the callback invoked when an account encounters a connection, TLS, or proxy error.
func (p *AccountPool) OnTransportError(fn func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.transport = fn
}

// reportTransport invokes the OnTransportError callback if err is a connection, TLS, or proxy error; caller holds p.mu.
func (p *AccountPool) reportTransport(err error) {
	if p.transport != nil && errors.Is(err, gemini.ErrTransport) {
		p.transport()
	}
}

// SetDisabled disables or enables an account; enabling transitions it back to initializing.
func (p *AccountPool) SetDisabled(accountID string, disabled bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil {
		return
	}
	defer p.notifyLocked()
	if disabled {
		entry.State = StateDisabled
		return
	}
	if entry.State == StateDisabled {
		entry.State = StateInitializing
	}
}

// SetInfo updates an account's source, proxy, and auth file metadata without changing its state.
func (p *AccountPool) SetInfo(accountID string, info AccountInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil {
		entry.Info = info
	}
}

// Remove deletes an account and clears its session bindings.
func (p *AccountPool) Remove(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for index, entry := range p.entries {
		if entry.AccountID == accountID {
			p.entries = append(p.entries[:index], p.entries[index+1:]...)
			break
		}
	}
	for key, binding := range p.sessions {
		if binding.AccountID == accountID {
			delete(p.sessions, key)
		}
	}
	p.notifyLocked()
}

// Client returns an account's protocol client.
func (p *AccountPool) Client(accountID string) *gemini.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil {
		return entry.Client
	}
	return nil
}

// AcquireForModel selects a schedulable account for the model and acquires a request slot, returning the client, account ID, and release function; requests with the same queue key wait in FIFO order, and the head retries when any account frees a slot, becomes ready, or changes state; returns a nil client when no account is schedulable.
func (p *AccountPool) AcquireForModel(ctx context.Context, sessionKey string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string, func(), error) {
	excludedAccountIDs = p.scopeExcluded(ctx, modelID, excludedAccountIDs)
	pinnedID := PinnedAccountIDFromContext(ctx)
	key, wake := p.joinQueue(pinnedID, sessionKey, modelID, excludedAccountIDs)
	defer p.leaveQueue(key, wake)
	accountID := ""
	for {
		if p.queueHead(key, wake) {
			var client *gemini.Client
			if pinnedID != "" {
				client, accountID = p.nextForPinned(pinnedID, sessionKey, modelID, excludedAccountIDs)
			} else {
				client, accountID = p.NextForModelExcluding(sessionKey, modelID, excludedAccountIDs)
			}
			if client == nil {
				return nil, accountID, nil, nil
			}
			if release, ok := client.TryAcquireRequest(); ok {
				return client, accountID, release, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, accountID, nil, ctx.Err()
		case <-wake:
		}
	}
}

// nextForPinned uses the pinned account (or guest) if it is not in excludedAccountIDs and is schedulable, falling back to general selection otherwise.
func (p *AccountPool) nextForPinned(pinnedID string, sessionKey string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string) {
	p.mu.Lock()
	now := time.Now()
	p.cleanupSessions(now)
	if sessionKey != "" {
		if binding, ok := p.sessions[sessionKey]; ok && now.Before(binding.ExpiresAt) {
			entry := p.entry(binding.AccountID)
			_, excluded := excludedAccountIDs[binding.AccountID]
			if entry != nil && !excluded && p.schedulable(entry, now, modelID) {
				entry.LastUsed = now
				p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
				p.mu.Unlock()
				return entry.Client, entry.AccountID
			}
			p.mu.Unlock()
			return nil, binding.AccountID
		}
	}
	if _, excluded := excludedAccountIDs[pinnedID]; !excluded {
		if entry := p.entry(pinnedID); entry != nil && p.schedulable(entry, now, modelID) {
			entry.LastUsed = now
			if sessionKey != "" {
				p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
			}
			p.mu.Unlock()
			return entry.Client, entry.AccountID
		}
	}
	p.mu.Unlock()
	return p.NextForModelExcluding(sessionKey, modelID, excludedAccountIDs)
}

// joinQueue appends a request to the tail of its queue key and returns the key and wake channel; the key consists of the model, session-bound account, and excluded accounts.
func (p *AccountPool) joinQueue(pinnedID string, sessionKey string, modelID string, excludedAccountIDs map[string]struct{}) (string, chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	bound := ""
	if sessionKey != "" {
		if binding, ok := p.sessions[sessionKey]; ok && time.Now().Before(binding.ExpiresAt) {
			bound = binding.AccountID
		}
	}
	if bound == "" {
		bound = pinnedID
	}
	key := modelID + "\x00" + bound + "\x00" + strings.Join(slices.Sorted(maps.Keys(excludedAccountIDs)), ",")
	wake := make(chan struct{}, 1)
	p.queues[key] = append(p.queues[key], wake)
	return key, wake
}

// leaveQueue removes a queued request and wakes the next one if it was at the head.
func (p *AccountPool) leaveQueue(key string, wake chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	waiters := p.queues[key]
	index := slices.Index(waiters, wake)
	if index < 0 {
		return
	}
	waiters = slices.Delete(waiters, index, index+1)
	if len(waiters) == 0 {
		delete(p.queues, key)
		return
	}
	p.queues[key] = waiters
	if index == 0 {
		signal(waiters[0])
	}
}

// queueHead reports whether a queued request is at the head of its queue.
func (p *AccountPool) queueHead(key string, wake chan struct{}) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.queues[key][0] == wake
}

// signal wakes a queued request without blocking.
func signal(wake chan struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

// notify wakes requests waiting on accounts.
func (p *AccountPool) notify() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.notifyLocked()
}

// notifyLocked wakes callers waiting on state changes and the head of each queue; caller holds p.mu.
func (p *AccountPool) notifyLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
	for _, waiters := range p.queues {
		signal(waiters[0])
	}
}

// NextForModelExcluding selects the session-bound account or an eligible non-excluded account; if the session-bound account is excluded or unschedulable, returns a nil client alongside that account ID.
func (p *AccountPool) NextForModelExcluding(sessionKey string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	p.cleanupSessions(now)

	if sessionKey != "" {
		if binding, ok := p.sessions[sessionKey]; ok && now.Before(binding.ExpiresAt) {
			entry := p.entry(binding.AccountID)
			_, excluded := excludedAccountIDs[binding.AccountID]
			if entry != nil && !excluded && p.schedulable(entry, now, modelID) {
				entry.LastUsed = now
				p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
				return entry.Client, entry.AccountID
			}
			return nil, binding.AccountID
		}
	}

	entry := p.nextAvailable(now, modelID, excludedAccountIDs)
	if entry == nil {
		return nil, ""
	}

	entry.LastUsed = now
	if sessionKey != "" {
		p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
	}
	return entry.Client, entry.AccountID
}

// SessionIdle reports whether the session-bound account is schedulable for the model and has a free request slot.
func (p *AccountPool) SessionIdle(sessionKey string, modelID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	binding, ok := p.sessions[sessionKey]
	if !ok || !now.Before(binding.ExpiresAt) {
		return false
	}
	entry := p.entry(binding.AccountID)
	return entry != nil && p.schedulable(entry, now, modelID) && !entry.Client.Busy()
}

// RetryAfter returns the earliest cooldown expiration for the model among accounts allowed for the API key and model, or zero if an uncooled logged-in account exists or no account is cooling down.
func (p *AccountPool) RetryAfter(ctx context.Context, modelID string) time.Time {
	excluded := p.scopeExcluded(ctx, modelID, nil)
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	var earliest time.Time
	for _, entry := range p.entries {
		if _, skip := excluded[entry.AccountID]; skip || entry.Client == nil || entry.State != StateReady || !entry.supportsModel(modelID) {
			continue
		}
		until := p.blockedUntil(entry, now, modelID)
		if until.IsZero() {
			if entry.guest() {
				continue
			}
			return time.Time{}
		}
		if earliest.IsZero() || until.Before(earliest) {
			earliest = until
		}
	}
	return earliest
}

// ReportSuccess clears failure state for an account and model.
func (p *AccountPool) ReportSuccess(accountID string, modelID string) {
	cleared := false
	defer func() {
		if cleared {
			p.persistCooldowns()
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()

	if entry := p.entry(accountID); entry != nil {
		_, modelCooling := entry.ModelCooldowns[modelID]
		cleared = !entry.Cooldown.until.IsZero() || modelCooling
		entry.ConsecutiveFails = 0
		entry.Cooldown = cooldown{}
		delete(entry.ModelCooldowns, modelID)
		p.notifyLocked()
	}
}

// ReportFailure moves an account or model into cooldown by error type, marks auth_required on session expiry, and only records transport errors.
func (p *AccountPool) ReportFailure(accountID string, modelID string, err error) {
	cooled := false
	defer func() {
		if cooled {
			p.persistCooldowns()
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()
	defer p.notifyLocked()

	entry := p.entry(accountID)
	if entry == nil {
		return
	}
	now := time.Now()
	entry.LastError, entry.LastErrorAt = errorText(err), now
	if errors.Is(err, gemini.ErrTransport) {
		logging.Warn(accountID, "transport error, account not cooled down", "reason", err)
		p.reportTransport(err)
		return
	}
	if gemini.TransientError(err) {
		logging.Warn(accountID, "transient upstream failure, account not cooled down", "reason", err)
		return
	}
	if gemini.IsAuthenticationError(err) {
		entry.ConsecutiveFails++
		entry.State = StateAuthRequired
		logging.Warn(accountID, "account requires re-authentication", "reason", err)
		return
	}
	modelScope, reason := failureScope(err)
	existing := entry.Cooldown
	if modelScope && modelID != "" {
		existing = entry.ModelCooldowns[modelID]
	}
	cooling := now.Before(existing.until)
	if !cooling {
		entry.ConsecutiveFails++
	}
	fails := max(entry.ConsecutiveFails, 1)
	until := now.Add(p.cooldown)
	switch reason {
	case "rate_limited":
		until = now.Add(rateLimitBackoff(min(p.cooldown, rateLimitCooldown), fails))
	case "ip_restricted":
		until = now.Add(ipRestrictedBackoff(p.cooldown, fails))
	case "captcha":
		until = now.Add(CaptchaCooldown)
	}
	if reset := usageReset(entry.Client, err); !reset.IsZero() {
		until = reset
	}
	until = until.Round(0)
	if cooling && !until.After(existing.until) {
		return
	}
	value := cooldown{until: until, reason: reason, cause: entry.LastError}
	cooled = true
	if modelScope && modelID != "" {
		entry.ModelCooldowns[modelID] = value
		logging.Warn(accountID, "model cooldown", "model", modelID, "until", until, "reason", reasonTexts[reason])
		return
	}
	entry.Cooldown = value
	logging.Warn(accountID, "account cooldown", "until", until, "reason", reasonTexts[reason])
	if reason == "captcha" {
		if p.captcha != nil {
			p.coolExitLocked(entry.Info.Proxy, until)
		}
		p.reportCaptcha(entry)
	}
}

// reasonTexts maps cooldown reason codes to human-readable descriptions used in logs and unavailability messages.
var reasonTexts = map[string]string{
	"rate_limited":   "rate limited",
	"ip_restricted":  "exit IP restricted",
	"captcha":        "captcha challenge",
	"model_mismatch": "model downgraded",
	"upstream_error": "upstream error",
}

// CaptchaCooldown is how long an exit is suspended after being blocked by a captcha challenge page.
const CaptchaCooldown = 2 * time.Hour

// OnCaptcha sets the callback invoked when an account is blocked by a captcha challenge page; arguments are account ID, exit proxy (empty for direct), and whether the exit came from the proxy pool.
func (p *AccountPool) OnCaptcha(fn func(accountID string, proxy string, pooled bool)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.captcha = fn
}

// reportCaptcha invokes the OnCaptcha callback in the background; caller holds p.mu.
func (p *AccountPool) reportCaptcha(entry *accountEntry) {
	if p.captcha != nil {
		go p.captcha(entry.AccountID, entry.Info.Proxy, entry.Info.ProxySource == "pool")
	}
}

// CoolExit cools down all accounts and the guest session using the same exit until until due to a captcha block; proxy is the exit URL or empty for direct.
func (p *AccountPool) CoolExit(proxy string, until time.Time) {
	p.mu.Lock()
	cooled := p.coolExitLocked(proxy, until)
	p.notifyLocked()
	p.mu.Unlock()
	if cooled {
		p.persistCooldowns()
	}
}

// coolExitLocked cools down accounts and the guest session using proxy until until, skipping entries already in the same captcha cooldown window; caller holds p.mu.
func (p *AccountPool) coolExitLocked(proxy string, until time.Time) bool {
	cooled := false
	until = until.Round(0)
	for _, entry := range p.entries {
		if entry.Info.Proxy != proxy || !until.After(entry.Cooldown.until) {
			continue
		}
		if entry.Cooldown.reason == "captcha" && until.Sub(entry.Cooldown.until) < time.Minute {
			continue
		}
		entry.Cooldown = cooldown{until: until, reason: "captcha"}
		cooled = true
		logging.Warn(entry.AccountID, "account cooldown", "until", until, "reason", reasonTexts["captcha"])
	}
	return cooled
}

// CaptchaCooldownUntil returns the expiration time of an account's captcha cooldown, or zero if not in a captcha cooldown.
func (p *AccountPool) CaptchaCooldownUntil(accountID string) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil || entry.Cooldown.reason != "captcha" || !time.Now().Before(entry.Cooldown.until) {
		return time.Time{}
	}
	return entry.Cooldown.until
}

// rateLimitCooldown is the initial cooldown duration for upstream rate limits.
const rateLimitCooldown = time.Minute

// rateLimitMaxCooldown is the maximum cooldown duration for consecutive rate limits.
const rateLimitMaxCooldown = 10 * time.Minute

// rateLimitBackoff returns the cooldown duration for the fails-th consecutive failure, doubling from base.
func rateLimitBackoff(base time.Duration, fails int) time.Duration {
	return min(base<<min(fails-1, 4), rateLimitMaxCooldown)
}

// ipRestrictedSteps lists cooldown durations from the second consecutive temporary exit IP restriction onward.
var ipRestrictedSteps = []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour}

// ipRestrictedBackoff returns the cooldown duration for the fails-th consecutive temporary exit IP restriction: base on first failure, then 5, 15, 30, and 60 minutes, never shorter than base.
func ipRestrictedBackoff(base time.Duration, fails int) time.Duration {
	if fails <= 1 {
		return base
	}
	return max(base, ipRestrictedSteps[min(fails-2, len(ipRestrictedSteps)-1)])
}

// failureScope returns whether an error only affects the current model and the cooldown reason code.
func failureScope(err error) (bool, string) {
	var protocolErr *gemini.ProtocolError
	if errors.As(err, &protocolErr) {
		switch protocolErr.Code {
		case 1037:
			return true, "usage_limit"
		case 1095:
			return false, "rate_limited"
		case 1060:
			return false, "ip_restricted"
		}
	}
	switch {
	case errors.Is(err, gemini.ErrCaptcha):
		return false, "captcha"
	case errors.Is(err, gemini.ErrModelMismatch):
		return true, "model_mismatch"
	case errors.Is(err, gemini.ErrVideoQuota):
		return true, "usage_limit"
	case errors.As(err, &protocolErr) && protocolErr.HTTPStatus == 429:
		return true, "rate_limited"
	}
	return false, "upstream_error"
}

// usageReset returns the cooldown expiration for usage limits and model downgrades: video quota errors prefer the reset timestamp from the response, while other usage limits and model downgrades use the reset timestamp of an exhausted official usage window.
func usageReset(client *gemini.Client, err error) time.Time {
	if reset := gemini.VideoQuotaReset(err); reset.After(time.Now()) {
		return reset
	}
	var protocolErr *gemini.ProtocolError
	limited := errors.As(err, &protocolErr) && protocolErr.Code == 1037 || errors.Is(err, gemini.ErrModelMismatch)
	if !limited {
		return time.Time{}
	}
	return usageExhausted(client, time.Now())
}

// BindSession binds a successful response identifier to the account that produced it.
func (p *AccountPool) BindSession(sessionKey string, accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if sessionKey == "" {
		return
	}
	now := time.Now()
	if entry := p.entry(accountID); entry == nil || entry.Client == nil {
		return
	}
	p.sessions[sessionKey] = sessionBinding{AccountID: accountID, ExpiresAt: now.Add(p.sessionTTL)}
}

// ClearSession ends explicit session affinity.
func (p *AccountPool) ClearSession(sessionKey string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.sessions, sessionKey)
}

// Size returns the number of accounts and guest session currently available to serve requests.
func (p *AccountPool) Size() int {
	status := p.Status()
	if status.Guest != nil && status.Guest.State == StateReady {
		return status.Available + 1
	}
	return status.Available
}

// CatalogAccount is a ready account or one whose model catalog has been loaded; Ready indicates readiness.
type CatalogAccount struct {
	ID     string
	Client *gemini.Client
	Ready  bool
	// Guest indicates the guest session, used only when no logged-in account is available.
	Guest bool
}

// CatalogAccounts returns accounts that are ready or have loaded their model catalog, used to aggregate the catalog.
func (p *AccountPool) CatalogAccounts() []CatalogAccount {
	p.mu.Lock()
	defer p.mu.Unlock()

	accounts := make([]CatalogAccount, 0, len(p.entries))
	for _, entry := range p.entries {
		if entry.Client == nil || entry.State != StateReady && len(entry.Client.Models()) == 0 {
			continue
		}
		accounts = append(accounts, CatalogAccount{ID: entry.AccountID, Client: entry.Client, Ready: entry.State == StateReady, Guest: entry.guest()})
	}
	return accounts
}

// ModelAccounts returns the count of currently schedulable accounts per model, counting only bound accounts when a model has bindings.
func (p *AccountPool) ModelAccounts() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	counts := make(map[string]int)
	for _, entry := range p.entries {
		if entry.Client == nil || entry.State != StateReady {
			continue
		}
		for _, model := range entry.Client.Models() {
			if scope, bound := p.modelBinding(model.ID); bound && !slices.Contains(scope, entry.AccountID) {
				continue
			}
			if p.blockedUntil(entry, now, model.ID).IsZero() {
				counts[model.ID]++
			}
		}
	}
	return counts
}

// ModelAvailability describes a target model's scheduling status in the pool.
type ModelAvailability struct {
	// Catalog indicates at least one account is ready or has loaded its model catalog.
	Catalog bool
	// Known indicates at least one account's catalog includes the model.
	Known bool
	// Ready indicates an account is available to schedule the model.
	Ready bool
	// Reasons lists unavailability reasons for accounts supporting the model when none are ready.
	Reasons []string
	// Pending lists states of non-disabled accounts that have not yet loaded their model catalog.
	Pending []string
}

// ModelAvailability returns the scheduling status of modelID across accounts allowed for the request's API key and target model.
func (p *AccountPool) ModelAvailability(ctx context.Context, modelID string) ModelAvailability {
	excluded := p.scopeExcluded(ctx, modelID, nil)
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	var availability ModelAvailability
	for _, entry := range p.entries {
		if _, skip := excluded[entry.AccountID]; skip {
			continue
		}
		if entry.Client == nil || entry.State != StateReady && len(entry.Client.Models()) == 0 {
			if entry.State != StateDisabled {
				availability.Pending = append(availability.Pending, p.unavailableReason(entry, now, modelID))
			}
			continue
		}
		availability.Catalog = true
		if !entry.supportsModel(modelID) {
			continue
		}
		availability.Known = true
		if p.schedulable(entry, now, modelID) {
			availability.Ready = true
			continue
		}
		availability.Reasons = append(availability.Reasons, p.unavailableReason(entry, now, modelID))
	}
	if availability.Ready {
		availability.Reasons = nil
	}
	return availability
}

// AccountReason returns why an account cannot schedule the model: outside the API key or model binding, cooldown expiration, or account state.
func (p *AccountPool) AccountReason(ctx context.Context, accountID string, modelID string) string {
	key, _ := ctx.Value(apiKeyContextKey{}).(string)
	p.mu.Lock()
	defer p.mu.Unlock()
	if scope, bound := p.apiKeyAccounts[key]; key != "" && bound && !slices.Contains(scope, accountID) {
		return accountID + " is not bound to the current API key"
	}
	if scope, bound := p.modelBinding(modelID); bound && !slices.Contains(scope, accountID) {
		return accountID + " is not bound to model " + modelID
	}
	if entry := p.entry(accountID); entry != nil {
		return p.unavailableReason(entry, time.Now(), modelID)
	}
	return accountID + " removed"
}

// unavailableReason returns why an account cannot schedule the model; caller holds p.mu.
func (p *AccountPool) unavailableReason(e *accountEntry, now time.Time, modelID string) string {
	if until := p.blockedUntil(e, now, modelID); e.State == StateReady && !until.IsZero() {
		value := e.Cooldown
		if model, ok := e.ModelCooldowns[modelID]; ok && !model.until.Before(value.until) {
			value = model
		}
		if until.After(value.until) {
			value = cooldown{until: until, reason: "usage_limit"}
		}
		reason := fmt.Sprintf("%s cooling down until %s (%s", e.AccountID, until.Local().Format(time.TimeOnly), reasonTexts[value.reason])
		if value.cause != "" {
			reason += ": " + value.cause
		}
		return reason + ")"
	}
	return e.AccountID + " " + string(e.State)
}

// Changed returns a channel closed on the next account state change or request slot release.
func (p *AccountPool) Changed() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.changed
}

// Status returns a snapshot of the account pool status.
func (p *AccountPool) Status() PoolStatus {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	status := PoolStatus{Accounts: make([]AccountStatus, 0, len(p.entries))}
	for _, entry := range p.entries {
		account := entry.status(now)
		if entry.guest() {
			status.Guest = &account
			continue
		}
		status.Total++
		switch account.State {
		case StateReady:
			status.Available++
		case StateCooldown:
			status.CoolingDown++
		case StateInitializing:
			status.Initializing++
		case StateAuthRequired:
			status.AuthRequired++
		case StateDisabled:
			status.Disabled++
		default:
			status.Unavailable++
		}
		status.Accounts = append(status.Accounts, account)
	}
	return status
}

// Usage returns the most recently fetched official web usage for each account, refreshing concurrently when refresh is true.
func (p *AccountPool) Usage(ctx context.Context, refresh bool) PoolUsageStatus {
	p.mu.Lock()
	now := time.Now()
	accounts := make([]AccountUsageStatus, 0, len(p.entries))
	clients := make([]*gemini.Client, 0, len(p.entries))
	for _, entry := range p.entries {
		if entry.guest() {
			continue
		}
		account := AccountUsageStatus{AccountID: entry.AccountID, State: entry.status(now).State}
		var client *gemini.Client
		if entry.Client != nil && entry.State != StateDisabled {
			client = entry.Client
			account.Usage = entry.Client.CachedUsage()
		}
		accounts, clients = append(accounts, account), append(clients, client)
	}
	p.mu.Unlock()
	if !refresh {
		return PoolUsageStatus{Accounts: accounts}
	}

	var wait sync.WaitGroup
	for index, client := range clients {
		if client == nil {
			continue
		}
		wait.Add(1)
		go func(index int, client *gemini.Client) {
			defer wait.Done()
			usage, err := client.FetchUsage(ctx)
			if err != nil {
				if errors.Is(err, gemini.ErrUsageUnavailable) {
					accounts[index].Usage = nil
					return
				}
				accounts[index].Error = logging.SanitizeError(err.Error())
				return
			}
			accounts[index].Usage = &usage
		}(index, client)
	}
	wait.Wait()
	return PoolUsageStatus{Accounts: accounts}
}

func (e *accountEntry) status(now time.Time) AccountStatus {
	status := AccountStatus{
		AccountID: e.AccountID, State: e.State, Enabled: e.State != StateDisabled, Source: e.Info.Source, Profile: e.Info.Profile,
		Proxy: proxypool.Redact(e.Info.Proxy), ProxySource: e.Info.ProxySource, Models: []string{}, ConsecutiveFails: e.ConsecutiveFails, LastError: e.LastError,
		LastUsed: timePointer(e.LastUsed), ReadyAt: timePointer(e.ReadyAt), LastErrorAt: timePointer(e.LastErrorAt),
	}
	switch e.Info.ProxySource {
	case "fixed":
		status.FixedProxy = e.Info.Proxy
	case "direct":
		status.FixedProxy = proxypool.Direct
	}
	if e.State == StateReady && now.Before(e.Cooldown.until) {
		status.State = StateCooldown
		status.CooldownUntil, status.CooldownReason = timePointer(e.Cooldown.until), e.Cooldown.reason
	}
	for model, value := range e.ModelCooldowns {
		if now.Before(value.until) {
			status.ModelCooldowns = append(status.ModelCooldowns, ModelCooldown{Model: model, Until: value.until, Reason: value.reason})
		}
	}
	sort.Slice(status.ModelCooldowns, func(i, j int) bool { return status.ModelCooldowns[i].Model < status.ModelCooldowns[j].Model })
	if e.Client != nil {
		status.Pending = e.Client.Pending()
		if e.State != StateInitializing && e.State != StateDisabled {
			for _, model := range e.Client.Models() {
				status.Models = append(status.Models, model.ID)
			}
			status.ContextWindow = e.Client.ContextWindow()
		}
		status.Tier = e.Client.Tier()
		if usage := e.Client.CachedUsage(); usage != nil {
			status.Tier, status.Usage = usage.Tier, usage
		}
	}
	return status
}

// schedulable reports whether the account can currently accept requests for the target model.
func (p *AccountPool) schedulable(e *accountEntry, now time.Time, modelID string) bool {
	return e.Client != nil && e.State == StateReady && p.blockedUntil(e, now, modelID).IsZero() && e.supportsModel(modelID)
}

// blockedUntil returns when the account or model cooldown ends, not earlier than the reset time of an exhausted usage window unless the model is also offered by the guest session, or zero when not blocked; caller holds p.mu.
func (p *AccountPool) blockedUntil(e *accountEntry, now time.Time, modelID string) time.Time {
	var until time.Time
	if now.Before(e.Cooldown.until) {
		until = e.Cooldown.until
	}
	if value, ok := e.ModelCooldowns[modelID]; ok && now.Before(value.until) && value.until.After(until) {
		until = value.until
	}
	if reset := usageExhausted(e.Client, now); reset.After(until) && !e.guest() && !p.quotaFree(e, modelID) {
		until = reset
	}
	return until
}

// quotaFree reports whether the model resolved by the account matches the model resolved by the guest session, which official web falls back to once quota is exhausted; caller holds p.mu.
func (p *AccountPool) quotaFree(e *accountEntry, modelID string) bool {
	model, err := e.Client.ResolveModel(modelID)
	if err != nil {
		return false
	}
	for _, entry := range p.entries {
		if entry.guest() && entry.Client != nil {
			served, err := entry.Client.ResolveModel(modelID)
			return err == nil && served.ID == model.ID
		}
	}
	return false
}

// usageExhausted returns the latest reset time among exhausted 5-hour or weekly usage windows for the account, or zero if none are exhausted.
func usageExhausted(client *gemini.Client, now time.Time) time.Time {
	if client == nil {
		return time.Time{}
	}
	usage := client.CachedUsage()
	if usage == nil {
		return time.Time{}
	}
	var reset time.Time
	for _, window := range []*gemini.UsageWindow{usage.Current, usage.Weekly} {
		if window != nil && window.UsedRatio >= 1 && window.ResetAt.After(now) && window.ResetAt.After(reset) {
			reset = window.ResetAt
		}
	}
	return reset
}

func timePointer(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	copy := value
	return &copy
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return logging.SanitizeError(err.Error())
}

// nextAvailable prefers logged-in accounts and falls back to the guest session when none are schedulable.
func (p *AccountPool) nextAvailable(now time.Time, modelID string, excludedAccountIDs map[string]struct{}) *accountEntry {
	if entry := p.nextFrom(now, modelID, excludedAccountIDs, false); entry != nil {
		return entry
	}
	return p.nextFrom(now, modelID, excludedAccountIDs, true)
}

// nextFrom selects among accounts or the guest session: preferring accounts with free request slots first, then all accounts, choosing among those with the largest context window according to the scheduling strategy.
func (p *AccountPool) nextFrom(now time.Time, modelID string, excludedAccountIDs map[string]struct{}, guest bool) *accountEntry {
	if len(p.entries) == 0 {
		return nil
	}

	eligible := func(entry *accountEntry) bool {
		_, excluded := excludedAccountIDs[entry.AccountID]
		return !excluded && entry.guest() == guest && p.schedulable(entry, now, modelID)
	}
	start := p.index
	if p.strategy == FillFirst {
		start = 0
	}
	for _, idleOnly := range []bool{true, false} {
		candidate := func(entry *accountEntry) bool {
			return eligible(entry) && (!idleOnly || !entry.Client.Busy())
		}
		maxContextWindow := -1
		for _, entry := range p.entries {
			if candidate(entry) {
				maxContextWindow = max(maxContextWindow, entry.Client.ContextWindow())
			}
		}
		for offset := uint64(0); offset < uint64(len(p.entries)); offset++ {
			idx := (start + offset) % uint64(len(p.entries))
			entry := p.entries[idx]
			if candidate(entry) && entry.Client.ContextWindow() == maxContextWindow {
				p.index = idx + 1
				return entry
			}
		}
	}
	return nil
}

// guest reports whether the entry is the guest session.
func (e *accountEntry) guest() bool {
	return e.Info.Source == SourceGuest
}

func (e *accountEntry) supportsModel(modelID string) bool {
	if modelID == "" {
		return true
	}
	if e.Client == nil {
		return false
	}
	model, err := e.Client.ResolveModel(modelID)
	return err == nil && !config.IsModelHidden(model.ID, model.PredefinedGem)
}

func (p *AccountPool) entry(accountID string) *accountEntry {
	for _, entry := range p.entries {
		if entry.AccountID == accountID {
			return entry
		}
	}
	return nil
}

// LookupAccount looks up an account's canonical ID, state, and enabled flag without allocation.
func (p *AccountPool) LookupAccount(accountID string) (id string, state string, enabled bool, ok bool) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return "", "", false, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, entry := range p.entries {
		if entry.AccountID == accountID || strings.EqualFold(entry.AccountID, accountID) {
			return entry.AccountID, entry.State, entry.State != StateDisabled, true
		}
	}
	return "", "", false, false
}

func (p *AccountPool) cleanupSessions(now time.Time) {
	if !p.lastSessionGC.IsZero() && now.Sub(p.lastSessionGC) < time.Minute {
		return
	}
	for key, binding := range p.sessions {
		if !now.Before(binding.ExpiresAt) {
			delete(p.sessions, key)
		}
	}
	p.lastSessionGC = now
}
