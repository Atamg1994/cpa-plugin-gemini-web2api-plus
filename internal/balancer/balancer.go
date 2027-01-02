package balancer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
)

type pinnedAccountContextKey struct{}

// WithPinnedAccountID attaches a pinned account ID to the request context.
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

// SourceGuest is the source identifier for guest sessions.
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

// AccountInfo describes an account's credential source and network egress.
type AccountInfo struct {
	// Source is "chrome" (imported Chrome profile, renewable), "cookie" (cookie header import), or "guest" (unauthenticated guest session).
	Source string
	// Profile is the Chrome profile directory name when imported from Chrome.
	Profile string
	// Proxy is the proxy URL actually used by the account.
	Proxy string
	// ProxySource indicates the proxy origin: "fixed", "direct", "pool", or "system".
	ProxySource string
	// Path is the path to the auth state file.
	Path string
}

type cooldown struct {
	until  time.Time
	setAt  time.Time
	gen    uint64
	reason string
	// cause is the upstream error that triggered the cooldown.
	cause string
	// exit marks a collateral captcha cooldown inherited from another account or proxy probe on the same egress; prior stores the account's own superseded cooldown.
	exit  bool
	prior *cooldown
}

type accountEntry struct {
	Client      *gemini.Client
	AccountID   string
	Info        AccountInfo
	State       string
	LastError   string
	LastErrorAt time.Time
	// lastErrorBackground indicates LastError was written by background rotation and should be cleared on rotation success without overwriting generation errors.
	lastErrorBackground bool
	LastUsed            time.Time
	ReadyAt             time.Time
	Cooldown            cooldown
	ModelCooldowns      map[string]cooldown
	// modelAvoidUntil only guides new-session account selection and does not affect existing sessions or persistent cooldowns.
	modelAvoidUntil  map[string]time.Time
	ConsecutiveFails int
	// localBusy tracks whether an exclusive local Custom MCP request is currently in flight for this account, preserved across client replacements.
	localBusy bool
	// registered is the account's registration sequence number.
	registered int
	// usageFetchedAt and dispatches track dispatches since the last usage refresh so least-used spreads traffic between refresh intervals.
	usageFetchedAt time.Time
	dispatches     int
}

// ModelCooldown represents a cooldown scoped to a single model.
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
	AvoidedModels    []string          `json:"avoided_models,omitempty"`
	ConsecutiveFails int               `json:"consecutive_failures"`
	LastError        string            `json:"last_error,omitempty"`
	LastErrorAt      *time.Time        `json:"last_error_at,omitempty"`
	Usage            *gemini.UsageInfo `json:"usage,omitempty"`
}

// PoolStatus summarizes the state of the account pool.
type PoolStatus struct {
	Total        int             `json:"total"`
	Available    int             `json:"available"`
	CoolingDown  int             `json:"cooling_down"`
	Initializing int             `json:"initializing"`
	AuthRequired int             `json:"auth_required"`
	Unavailable  int             `json:"unavailable"`
	Disabled     int             `json:"disabled"`
	Accounts     []AccountStatus `json:"accounts"`
	// Guest is the guest session status and is not counted in Total.
	Guest *AccountStatus `json:"guest,omitempty"`
}

// Ready reports whether at least one account or guest session is ready to serve requests.
func (s PoolStatus) Ready() bool {
	return s.Available > 0 || s.Guest != nil && s.Guest.State == StateReady
}

// AccountUsageStatus represents official usage status for a single account.
type AccountUsageStatus struct {
	AccountID string            `json:"account_id"`
	State     string            `json:"state"`
	Usage     *gemini.UsageInfo `json:"usage,omitempty"`
	Error     string            `json:"error,omitempty"`
}

// PoolUsageStatus summarizes official usage across the account pool.
type PoolUsageStatus struct {
	Accounts []AccountUsageStatus `json:"accounts"`
}

type sessionBinding struct {
	AccountID string
	ExpiresAt time.Time
}

// Routing strategies.
const (
	// RoundRobin distributes requests evenly across accounts.
	RoundRobin = "round-robin"
	// FillFirst prefers earlier accounts that have an idle request slot.
	FillFirst = "fill-first"
	// LeastUsed prefers accounts with the lowest official usage ratio.
	LeastUsed = "least-used"
)

// leastUsedBand is the threshold within which least-used treats usage ratios as tied.
const leastUsedBand = 0.05

// leastUsedDispatchWeight is the temporary usage weight added per dispatch between official usage refreshes to avoid concentrating requests on one account.
const leastUsedDispatchWeight = 0.01

// AccountPool schedules requests across healthy accounts while tracking state, cooldowns, and explicit session affinity.
type AccountPool struct {
	strategy      string
	entries       []*accountEntry
	sessions      map[string]sessionBinding
	index         uint64
	cooldown      time.Duration
	cooldownGen   uint64
	sessionTTL    time.Duration
	lastSessionGC time.Time
	mu            sync.Mutex
	transport     func()
	// onReady is invoked asynchronously after a non-guest account becomes ready.
	onReady func(accountID string)
	// onDetach is invoked before an account is disabled or removed.
	onDetach func(accountID string, client *gemini.Client)
	// captcha is invoked when an account hits a captcha challenge page.
	captcha func(accountID string, proxy string, pooled bool)
	// changed is closed and replaced whenever account state, cooldowns, or request slots change to wake waiting requests.
	changed chan struct{}
	// queues holds FIFO wake channels for waiting requests grouped by queue key.
	queues map[string][]chan struct{}
	// restored holds persisted cooldowns for accounts that are not ready yet and are applied when ready.
	restored map[string][]Cooldown
	// saveCooldowns persists all active cooldowns whenever cooldown state changes.
	saveCooldowns func([]Cooldown)
	// persistMu serializes taking a cooldown snapshot and persisting it.
	persistMu sync.Mutex
	// apiKeyAccounts maps API keys to allowed account IDs; unlisted keys may use all accounts.
	apiKeyAccounts map[string][]string
	// modelAccounts maps models to allowed account IDs; unlisted models may use all accounts.
	modelAccounts map[string][]string
	// order lists account IDs in priority order for fill-first routing.
	order []string
	// registered is the count of registered accounts, used as the next registration sequence number.
	registered int
	// catalogVer monotonically increments whenever pool accounts, states, or clients change, backing upper-layer model catalog caching.
	catalogVer atomic.Uint64
}

// Cooldown represents a cooldown for an account or a specific model (empty Model means whole account).
type Cooldown struct {
	Account string
	Model   string
	Until   time.Time
	Reason  string
}

// NewAccountPool creates an account pool starting round-robin from a random index.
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

// RestoreCooldowns restores persisted cooldowns immediately for ready accounts or queues them until ready.
func (p *AccountPool) RestoreCooldowns(cooldowns []Cooldown) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, value := range cooldowns {
		if entry := p.entry(value.Account); entry != nil && entry.State == StateReady {
			p.restoreLocked(entry, value)
			continue
		}
		p.restored[value.Account] = append(p.restored[value.Account], value)
	}
}

// OnCooldownChange registers the callback invoked to persist cooldowns after changes.
func (p *AccountPool) OnCooldownChange(save func([]Cooldown)) {
	p.mu.Lock()
	p.saveCooldowns = save
	p.mu.Unlock()
}

// Cooldowns returns all active account and model cooldowns, including pending restored ones.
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
		for model, value := range entry.activeModelCooldowns(now) {
			cooldowns = append(cooldowns, Cooldown{Account: entry.AccountID, Model: model, Until: value.until, Reason: value.reason})
		}
	}
	return cooldowns
}

// persistCooldowns snapshots all cooldowns and passes them to the registered OnCooldownChange callback.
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

// newCooldownLocked assigns a monotonic generation stamp to every cooldown written in this process.
func (p *AccountPool) newCooldownLocked(now, until time.Time, reason, cause string) cooldown {
	p.cooldownGen++
	return cooldown{until: until, setAt: now, gen: p.cooldownGen, reason: reason, cause: cause}
}

func (p *AccountPool) restoreLocked(entry *accountEntry, value Cooldown) {
	cd := p.newCooldownLocked(time.Now(), value.Until, value.Reason, "")
	if value.Model == "" {
		entry.Cooldown = cd
		return
	}
	if existing, ok := entry.modelCooldown(value.Model); !ok || value.Until.After(existing.until) {
		entry.setModelCooldown(value.Model, cd)
	}
}

// SetStrategy updates the routing strategy for sessionless requests.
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

// Register registers an account as disabled when disabled is true, or initializing otherwise.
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

// Add registers an already-initialized account and marks it ready.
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

// MarkReady marks an account ready and clears its errors and cooldowns.
func (p *AccountPool) MarkReady(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil || entry.State == StateDisabled {
		return
	}
	entry.State, entry.ReadyAt = StateReady, time.Now()
	entry.LastError, entry.LastErrorAt, entry.lastErrorBackground = "", time.Time{}, false
	entry.Cooldown, entry.ConsecutiveFails = cooldown{}, 0
	for _, value := range p.restored[accountID] {
		p.restoreLocked(entry, value)
	}
	delete(p.restored, accountID)
	p.notifyLocked()
	onReady := p.onReady
	if onReady != nil && !entry.guest() {
		go onReady(accountID)
	}
}

// OnReady registers a callback invoked asynchronously when a non-guest account becomes ready.
func (p *AccountPool) OnReady(fn func(accountID string)) {
	p.mu.Lock()
	p.onReady = fn
	p.mu.Unlock()
}

// OnDetach registers a callback invoked before an account is disabled or removed.
func (p *AccountPool) OnDetach(fn func(accountID string, client *gemini.Client)) {
	p.mu.Lock()
	p.onDetach = fn
	p.mu.Unlock()
}

// MarkFailed marks an account unavailable or auth-required, records the error, and reports whether state changed.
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
			cooled = p.coolExitLocked(entry.Info.Proxy, time.Now().Add(CaptchaCooldown), entry.AccountID)
		}
		p.reportCaptcha(entry)
	}
	changed := entry.State != state || entry.LastError != errorText(err)
	entry.State = state
	entry.LastError, entry.LastErrorAt, entry.lastErrorBackground = errorText(err), time.Now(), false
	p.notifyLocked()
	return changed
}

// RecordError records the latest background operation error without changing scheduling state.
func (p *AccountPool) RecordError(accountID string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil && entry.State != StateDisabled {
		entry.LastError, entry.LastErrorAt, entry.lastErrorBackground = errorText(err), time.Now(), true
	}
	p.reportTransport(err)
}

// ClearBackgroundError clears a background rotation error while preserving generation failure errors.
func (p *AccountPool) ClearBackgroundError(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil && entry.State != StateDisabled && entry.lastErrorBackground {
		entry.LastError, entry.LastErrorAt, entry.lastErrorBackground = "", time.Time{}, false
		p.notifyLocked()
	}
}

// OnTransportError registers the callback invoked when an account encounters connection, TLS, or proxy errors.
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

// SetDisabled disables or enables an account; enabling returns it to initializing.
func (p *AccountPool) SetDisabled(accountID string, disabled bool) {
	p.mu.Lock()
	entry := p.entry(accountID)
	if entry == nil {
		p.mu.Unlock()
		return
	}
	var detach func(string, *gemini.Client)
	var client *gemini.Client
	if disabled {
		entry.State = StateDisabled
		detach, client = p.onDetach, entry.Client
	} else if entry.State == StateDisabled {
		entry.State = StateInitializing
	}
	p.notifyLocked()
	p.mu.Unlock()
	if detach != nil {
		detach(accountID, client)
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

// Remove deletes an account and clears any session bindings pointing to it.
func (p *AccountPool) Remove(accountID string) {
	p.mu.Lock()
	var detach func(string, *gemini.Client)
	var client *gemini.Client
	for index, entry := range p.entries {
		if entry.AccountID == accountID {
			detach, client = p.onDetach, entry.Client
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
	p.mu.Unlock()
	if detach != nil {
		detach(accountID, client)
	}
}

// Client returns the protocol client for an account.
func (p *AccountPool) Client(accountID string) *gemini.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry := p.entry(accountID); entry != nil {
		return entry.Client
	}
	return nil
}

// LocalBusy reports whether accountID currently has an in-flight exclusive local Custom MCP request.
func (p *AccountPool) LocalBusy(accountID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	return entry != nil && entry.localBusy
}

// AcquireForModel selects an account eligible for modelID and acquires a request slot.
func (p *AccountPool) AcquireForModel(ctx context.Context, sessionKey string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string, func(), error) {
	client, accountID, release, _, err := p.acquireForModel(ctx, sessionKey, "", modelID, excludedAccountIDs)
	return client, accountID, release, err
}

// AcquireForGeneration behaves like AcquireForModel and additionally reserves exclusive local-tool execution for -local models, returning localExclusive=true when applicable.
func (p *AccountPool) AcquireForGeneration(ctx context.Context, sessionKey string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string, func(), bool, error) {
	return p.acquireForModel(ctx, sessionKey, "", modelID, excludedAccountIDs)
}

// AcquireForConversation uses the account recorded in the conversation snapshot,
// even when the routing cache lost its binding. Busy accounts wait in their own
// queue. When this account cannot be used, return nil without selecting another.
func (p *AccountPool) AcquireForConversation(ctx context.Context, accountID string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string, func(), error) {
	if accountID == "" {
		return nil, "", nil, nil
	}
	client, resolvedID, release, _, err := p.acquireForModel(ctx, "", accountID, modelID, excludedAccountIDs)
	return client, resolvedID, release, err
}

func (p *AccountPool) acquireForModel(ctx context.Context, sessionKey string, requiredAccount string, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string, func(), bool, error) {
	baseExclusions := excludedAccountIDs
	excludedAccountIDs = p.scopeExcluded(ctx, modelID, baseExclusions)
	pinnedID := ""
	if requiredAccount == "" {
		pinnedID = PinnedAccountIDFromContext(ctx)
	}
	queueAccount := requiredAccount
	if queueAccount == "" {
		queueAccount = pinnedID
	}
	key, wake := p.joinQueue(sessionKey, queueAccount, modelID, excludedAccountIDs)
	defer p.leaveQueue(key, wake)
	accountID := requiredAccount
	for {
		if err := ctx.Err(); err != nil {
			return nil, accountID, nil, false, err
		}
		if p.queueHead(key, wake) {
			client, id, release, localExclusive, busy := p.tryAcquireForGeneration(ctx, sessionKey, requiredAccount, pinnedID, modelID, baseExclusions)
			accountID = id
			if !busy {
				return client, accountID, release, localExclusive, nil
			}
		}
		var recovered <-chan time.Time
		if until := p.nextRecovery(modelID, excludedAccountIDs); !until.IsZero() {
			recovered = time.After(time.Until(until))
		}
		select {
		case <-ctx.Done():
			return nil, accountID, nil, false, ctx.Err()
		case <-wake:
		case <-recovered:
		}
	}
}

// tryAcquireForGeneration atomically selects an account under the pool lock and acquires its request slot (plus exclusive localBusy lock for -local models).
func (p *AccountPool) tryAcquireForGeneration(ctx context.Context, sessionKey string, requiredAccount string, pinnedID string, modelID string, baseExclusions map[string]struct{}) (*gemini.Client, string, func(), bool, bool) {
	excludedAccountIDs := p.scopeExcluded(ctx, modelID, baseExclusions)
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	p.cleanupSessions(now)

	var entry *accountEntry
	switch {
	case requiredAccount != "":
		if _, excluded := excludedAccountIDs[requiredAccount]; !excluded {
			if req := p.entry(requiredAccount); req != nil && p.schedulable(req, now, modelID) {
				entry = req
			}
		}
		if entry == nil {
			return nil, requiredAccount, nil, false, false
		}
	case sessionKey != "":
		if binding, ok := p.sessions[sessionKey]; ok && now.Before(binding.ExpiresAt) {
			bound := p.entry(binding.AccountID)
			_, excluded := excludedAccountIDs[binding.AccountID]
			if bound == nil || excluded || !p.schedulable(bound, now, modelID) {
				return nil, binding.AccountID, nil, false, false
			}
			entry = bound
		}
	}
	if entry == nil && pinnedID != "" {
		if _, excluded := excludedAccountIDs[pinnedID]; !excluded {
			if pinned := p.entry(pinnedID); pinned != nil && p.schedulable(pinned, now, modelID) {
				entry = pinned
			}
		}
	}
	if entry == nil {
		entry = p.nextAvailable(now, modelID, excludedAccountIDs)
		if entry == nil {
			return nil, "", nil, false, false
		}
	}

	client := entry.Client
	if client.HasCustomAppModel(modelID) {
		if entry.localBusy {
			return nil, entry.AccountID, nil, false, true
		}
		releaseReq, ok := client.TryAcquireRequest()
		if !ok {
			return nil, entry.AccountID, nil, false, true
		}
		entry.localBusy = true
		entry.LastUsed = now
		noteDispatch(entry)
		if sessionKey != "" && requiredAccount == "" {
			p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
		}
		accountID := entry.AccountID
		release := func() {
			p.mu.Lock()
			if cur := p.entry(accountID); cur != nil {
				cur.localBusy = false
			}
			p.mu.Unlock()
			// Release request slot outside the pool lock so notifyRelease wakes queued waiters with localBusy already cleared.
			releaseReq()
		}
		return client, accountID, release, true, false
	}

	releaseReq, ok := client.TryAcquireRequest()
	if !ok {
		return nil, entry.AccountID, nil, false, true
	}
	entry.LastUsed = now
	noteDispatch(entry)
	if sessionKey != "" && requiredAccount == "" {
		p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
	}
	return client, entry.AccountID, releaseReq, false, false
}

// nextForPinned prefers pinnedID (or guest) when eligible and not excluded, otherwise falls back to standard selection.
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
				noteDispatch(entry)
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
			noteDispatch(entry)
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

func (p *AccountPool) nextRequiredAccount(accountID, modelID string, excluded map[string]struct{}) *gemini.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	now := time.Now()
	if _, skip := excluded[accountID]; skip || entry == nil || !p.schedulable(entry, now, modelID) {
		return nil
	}
	entry.LastUsed = now
	noteDispatch(entry)
	return entry.Client
}

// nextRecovery returns the earliest cooldown expiration among non-excluded ready accounts supporting modelID.
func (p *AccountPool) nextRecovery(modelID string, excludedAccountIDs map[string]struct{}) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	var earliest time.Time
	for _, entry := range p.entries {
		if _, skip := excludedAccountIDs[entry.AccountID]; skip || entry.Client == nil || entry.State != StateReady || !entry.supportsModel(modelID) {
			continue
		}
		if until := p.blockedUntil(entry, now, modelID); !until.IsZero() && (earliest.IsZero() || until.Before(earliest)) {
			earliest = until
		}
	}
	return earliest
}

// joinQueue enqueues the request for the queue key determined by model, bound/required account, and excluded accounts.
func (p *AccountPool) joinQueue(sessionKey string, requiredAccount string, modelID string, excludedAccountIDs map[string]struct{}) (string, chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	bound := ""
	if sessionKey != "" {
		if binding, ok := p.sessions[sessionKey]; ok && time.Now().Before(binding.ExpiresAt) {
			bound = binding.AccountID
		}
	}
	if bound == "" {
		bound = requiredAccount
	}
	key := modelID + "\x00" + bound + "\x00" + strings.Join(slices.Sorted(maps.Keys(excludedAccountIDs)), ",")
	wake := make(chan struct{}, 1)
	p.queues[key] = append(p.queues[key], wake)
	return key, wake
}

// leaveQueue removes a waiting request from its queue and wakes the next waiter if it was at the head.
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

// queueHead reports whether the waiting request is currently at the head of its queue.
func (p *AccountPool) queueHead(key string, wake chan struct{}) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.queues[key][0] == wake
}

// signal wakes a waiting request without blocking.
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

// CatalogVersion returns the monotonically increasing pool catalog/state version.
func (p *AccountPool) CatalogVersion() uint64 {
	return p.catalogVer.Load()
}

// AccountIDs returns a lightweight slice of all registered non-guest account IDs.
func (p *AccountPool) AccountIDs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]string, 0, len(p.entries))
	for _, entry := range p.entries {
		if entry.guest() {
			continue
		}
		ids = append(ids, entry.AccountID)
	}
	return ids
}

// AccountProxy returns the real unredacted proxy URL and source (fixed/direct/pool) for an account.
func (p *AccountPool) AccountProxy(accountID string) (proxy string, source string, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil {
		return "", "", false
	}
	return entry.Info.Proxy, entry.Info.ProxySource, true
}

// CandidateClassification classifies candidate accounts into eligible and blocked sets for host SessionAffinitySelector filtering.
type CandidateClassification struct {
	Eligible         map[string]struct{}
	Blocked          map[string]struct{}
	EarliestCooldown time.Time
}

// ClassifyCandidates partitions known accounts in candidateIDs into eligible and blocked lowercased IDs for modelID.
func (p *AccountPool) ClassifyCandidates(ctx context.Context, modelID string, candidateIDs map[string]struct{}) CandidateClassification {
	excluded := p.scopeExcluded(ctx, modelID, nil)
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	result := CandidateClassification{
		Eligible: make(map[string]struct{}, len(candidateIDs)),
		Blocked:  make(map[string]struct{}),
	}
	supportsOrUninitialized := func(entry *accountEntry) bool {
		if modelID == "" || entry.Client == nil {
			return entry.Client != nil
		}
		if len(entry.Client.Models()) == 0 {
			return true
		}
		return entry.supportsModel(modelID)
	}
	for _, entry := range p.entries {
		if entry.guest() {
			continue
		}
		accKey := strings.ToLower(strings.TrimSpace(entry.AccountID))
		if _, ok := candidateIDs[accKey]; !ok {
			continue
		}
		_, scopeBlocked := excluded[entry.AccountID]
		if scopeBlocked {
			result.Blocked[accKey] = struct{}{}
			continue
		}
		if entry.State == StateDisabled || entry.State == StateAuthRequired || entry.State == StateUnavailable || entry.Client == nil {
			result.Blocked[accKey] = struct{}{}
			continue
		}
		if !supportsOrUninitialized(entry) {
			result.Blocked[accKey] = struct{}{}
			continue
		}
		if until := p.blockedUntil(entry, now, modelID); !until.IsZero() {
			result.Blocked[accKey] = struct{}{}
			if result.EarliestCooldown.IsZero() || until.Before(result.EarliestCooldown) {
				result.EarliestCooldown = until
			}
			continue
		}
		if entry.State == StateReady {
			result.Eligible[accKey] = struct{}{}
		}
	}
	return result
}

// PickCandidate chooses an account from candidateIDs using the pool's scheduling strategy (including least-used, context window, and cooldowns).
func (p *AccountPool) PickCandidate(ctx context.Context, modelID string, candidateIDs map[string]struct{}) (accountID string, earliestCooldown time.Time) {
	return p.PickCandidateForSession(ctx, "", modelID, candidateIDs)
}

// PickCandidateForSession preserves multi-turn session affinity for sessionKey when eligible, otherwise falls back to pool scheduling and updates the binding.
func (p *AccountPool) PickCandidateForSession(ctx context.Context, sessionKey string, modelID string, candidateIDs map[string]struct{}) (accountID string, earliestCooldown time.Time) {
	excluded := p.scopeExcluded(ctx, modelID, nil)
	p.mu.Lock()
	defer p.mu.Unlock()

	if excluded == nil {
		excluded = make(map[string]struct{}, len(p.entries))
	} else {
		cloned := make(map[string]struct{}, len(excluded)+len(p.entries))
		for k := range excluded {
			cloned[k] = struct{}{}
		}
		excluded = cloned
	}
	for _, entry := range p.entries {
		if entry.guest() {
			excluded[entry.AccountID] = struct{}{}
			continue
		}
		if _, ok := candidateIDs[strings.ToLower(strings.TrimSpace(entry.AccountID))]; !ok {
			excluded[entry.AccountID] = struct{}{}
		}
	}

	now := time.Now()
	p.cleanupSessions(now)
	supportsOrUninitialized := func(entry *accountEntry) bool {
		if modelID == "" || entry.Client == nil {
			return entry.Client != nil
		}
		if len(entry.Client.Models()) == 0 {
			return true
		}
		return entry.supportsModel(modelID)
	}
	eligible := func(entry *accountEntry) bool {
		_, skip := excluded[entry.AccountID]
		return !skip && !entry.guest() && entry.Client != nil && entry.State == StateReady &&
			p.blockedUntil(entry, now, modelID).IsZero() && supportsOrUninitialized(entry)
	}
	sessionKey = strings.TrimSpace(sessionKey)
	if sessionKey != "" {
		if binding, ok := p.sessions[sessionKey]; ok && now.Before(binding.ExpiresAt) {
			if entry := p.entry(binding.AccountID); entry != nil && eligible(entry) {
				p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
				return entry.AccountID, time.Time{}
			}
		}
	}
	start := p.index
	if p.strategy == FillFirst {
		start = 0
	}
	for _, pass := range []int{0, 1, 2} {
		available := func(entry *accountEntry) bool {
			if !eligible(entry) {
				return false
			}
			isLocal := entry.Client.HasCustomAppModel(modelID)
			switch pass {
			case 0:
				return !entry.Client.Busy() && (!isLocal || !entry.localBusy)
			case 1:
				return isLocal && !entry.localBusy
			default:
				return true
			}
		}
		maxContextWindow := -1
		preferredWindow := -1
		for _, entry := range p.entries {
			if available(entry) {
				window := entry.Client.ContextWindow()
				maxContextWindow = max(maxContextWindow, window)
				if !now.Before(entry.modelAvoidUntil[modelID]) {
					preferredWindow = max(preferredWindow, window)
				}
			}
		}
		if maxContextWindow < 0 {
			continue
		}
		// Avoid high-demand accounts only among equal context-window candidates without downgrading context.
		candidate := func(entry *accountEntry) bool {
			return available(entry) && (preferredWindow != maxContextWindow ||
				!now.Before(entry.modelAvoidUntil[modelID]))
		}
		if p.strategy == LeastUsed && maxContextWindow >= 0 {
			if entry, idx := p.pickLeastUsed(now, start, candidate, maxContextWindow); entry != nil {
				p.index = idx + 1
				if sessionKey != "" {
					p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
				}
				return entry.AccountID, time.Time{}
			}
		}
		for offset := uint64(0); offset < uint64(len(p.entries)); offset++ {
			idx := (start + offset) % uint64(len(p.entries))
			entry := p.entries[idx]
			if candidate(entry) && entry.Client.ContextWindow() == maxContextWindow {
				p.index = idx + 1
				if sessionKey != "" {
					p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
				}
				return entry.AccountID, time.Time{}
			}
		}
	}

	var earliest time.Time
	for _, entry := range p.entries {
		if _, skip := excluded[entry.AccountID]; skip || entry.Client == nil || entry.State != StateReady || !supportsOrUninitialized(entry) {
			continue
		}
		if until := p.blockedUntil(entry, now, modelID); !until.IsZero() && (earliest.IsZero() || until.Before(earliest)) {
			earliest = until
		}
	}
	return "", earliest
}

// notifyLocked wakes callers waiting on pool changes and the head of each queue; caller holds p.mu.
func (p *AccountPool) notifyLocked() {
	p.catalogVer.Add(1)
	close(p.changed)
	p.changed = make(chan struct{})
	for wake := range p.queueHeadsLocked() {
		signal(wake)
	}
}

// queueHeadsLocked yields queues with a pinned/bound account first, waking only the head of each queue.
func (p *AccountPool) queueHeadsLocked() iter.Seq[chan struct{}] {
	return func(yield func(chan struct{}) bool) {
		for _, pinned := range [...]bool{true, false} {
			for key, waiters := range p.queues {
				_, tail, _ := strings.Cut(key, "\x00")
				bound, _, _ := strings.Cut(tail, "\x00")
				if (bound != "") == pinned && !yield(waiters[0]) {
					return
				}
			}
		}
	}
}

// NextForModelExcluding selects the session-bound account or an unexcluded capable account; if the bound account is excluded or unschedulable, returns nil client alongside that account ID.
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
				noteDispatch(entry)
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
	noteDispatch(entry)
	if sessionKey != "" {
		p.sessions[sessionKey] = sessionBinding{AccountID: entry.AccountID, ExpiresAt: now.Add(p.sessionTTL)}
	}
	return entry.Client, entry.AccountID
}

// RetryAfter returns the earliest cooldown expiration among eligible accounts for the API key and model, or zero if an uncooled signed-in account exists or none are cooling down.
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

// CooldownDuration returns the pool's configured default cooldown duration.
func (p *AccountPool) CooldownDuration() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cooldown
}

// ReportSuccess clears failure state for the account and model.
func (p *AccountPool) ReportSuccess(accountID string, modelID string) {
	p.ReportSuccessAt(accountID, modelID, time.Now())
}

// ReportSuccessAt clears only cooldowns that already existed when this attempt started.
func (p *AccountPool) ReportSuccessAt(accountID string, modelID string, startedAt time.Time) {
	cleared := false
	defer func() {
		if cleared {
			p.persistCooldowns()
		}
	}()
	p.mu.Lock()
	defer p.mu.Unlock()

	if entry := p.entry(accountID); entry != nil && entry.State != StateDisabled {
		newer := startedAt.Before(entry.Cooldown.setAt)
		if !newer && !entry.Cooldown.until.IsZero() {
			entry.Cooldown = cooldown{}
			cleared = true
		}
		targetKey := entry.cooldownModelKey(modelID)
		for model, cd := range entry.ModelCooldowns {
			if startedAt.Before(cd.setAt) {
				newer = true
			} else if model == modelID || entry.cooldownModelKey(model) == targetKey {
				delete(entry.ModelCooldowns, model)
				cleared = true
			}
		}
		if !newer {
			entry.ConsecutiveFails = 0
		}
		if cleared {
			p.notifyLocked()
		}
	}
}

// ReportFailure puts the account or model into cooldown by error type, marks auth_required on session expiry, or only logs transport errors.
func (p *AccountPool) ReportFailure(accountID string, modelID string, err error) {
	p.ReportFailureContext(context.Background(), accountID, modelID, err)
}

// ReportFailureContext behaves like ReportFailure, merging cooldown and failure details into the request trace timeline when ctx carries one.
func (p *AccountPool) ReportFailureContext(ctx context.Context, accountID string, modelID string, err error) {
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
	if entry == nil || entry.State == StateDisabled {
		return
	}
	warn := func(message string, fields ...any) {
		if trace := logging.FromContext(ctx); trace != nil {
			trace.Progress("WARN", accountID, message, fields...)
			return
		}
		logging.Warn(accountID, message, fields...)
	}
	now := time.Now()
	entry.LastError, entry.LastErrorAt, entry.lastErrorBackground = errorText(err), now, false
	if gemini.IsHighDemandModelMismatch(err) {
		if entry.modelAvoidUntil == nil {
			entry.modelAvoidUntil = make(map[string]time.Time)
		}
		for model, until := range entry.modelAvoidUntil {
			if !now.Before(until) {
				delete(entry.modelAvoidUntil, model)
			}
		}
		entry.modelAvoidUntil[modelID] = now.Add(5 * time.Second)
		warn("upstream high-demand fallback; briefly deprioritizing for new sessions", "model", modelID)
		return
	}
	if errors.Is(err, gemini.ErrTransport) {
		warn("transport error; account not cooled down", "reason", err)
		p.reportTransport(err)
		return
	}
	if gemini.TransientError(err) {
		warn("transient upstream failure; account not cooled down", "reason", err)
		return
	}
	if gemini.IsAuthenticationError(err) {
		entry.ConsecutiveFails++
		entry.State = StateAuthRequired
		warn("account requires re-authentication", "reason", err)
		return
	}
	modelScope, reason := failureScope(err)
	if modelScope && modelID != "" {
		modelID = entry.cooldownModelKey(modelID)
	}
	if errors.Is(err, gemini.ErrImageQuota) && modelID != gemini.ImageModelID && modelID != gemini.GIFModelID {
		modelID = gemini.ImageModelID
	}
	existing := entry.Cooldown
	if modelScope && modelID != "" {
		existing, _ = entry.modelCooldown(modelID)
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
	value := p.newCooldownLocked(now, until, reason, entry.LastError)
	cooled = true
	if modelScope && modelID != "" {
		key := entry.setModelCooldown(modelID, value)
		warn("model cooldown", "model", key, "until", until, "reason", reasonTexts[reason])
		return
	}
	entry.Cooldown = value
	warn("account cooldown", "until", until, "reason", reasonTexts[reason])
	if reason == "captcha" {
		if p.captcha != nil {
			p.coolExitLocked(entry.Info.Proxy, until, entry.AccountID)
		}
		p.reportCaptcha(entry)
	}
}

// reasonTexts maps cooldown reason codes to human-readable descriptions in logs and account unavailable reasons.
var reasonTexts = map[string]string{
	"rate_limited":   "rate limited",
	"ip_restricted":  "egress IP restricted",
	"captcha":        "captcha challenge",
	"model_mismatch": "model downgraded",
	"upstream_error": "upstream error",
}

// CaptchaCooldown is how long an egress is disabled after hitting a captcha challenge page.
const CaptchaCooldown = 2 * time.Hour

// OnCaptcha registers the callback invoked when an account hits a captcha challenge, passing account ID, egress proxy (empty if direct), and whether it came from the proxy pool.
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

// CoolExit cools down all accounts and guest sessions sharing the same egress proxy until until due to a captcha challenge; proxy is empty for direct egress, and accountID is the challenged account (empty for proxy probe).
func (p *AccountPool) CoolExit(proxy string, until time.Time, accountID string) {
	p.mu.Lock()
	cooled := p.coolExitLocked(proxy, until, accountID)
	p.notifyLocked()
	p.mu.Unlock()
	if cooled {
		p.persistCooldowns()
	}
}

// ReleaseExit clears collateral exit captcha cooldowns on proxy for accounts other than accountID, restoring any unexpired account-specific cooldown that had been superseded.
func (p *AccountPool) ReleaseExit(proxy string, accountID string) {
	p.mu.Lock()
	released := false
	now := time.Now()
	for _, entry := range p.entries {
		if entry.Info.Proxy == proxy && entry.AccountID != accountID && entry.Cooldown.exit {
			prior := entry.Cooldown.prior
			entry.Cooldown = cooldown{}
			if prior != nil && now.Before(prior.until) {
				entry.Cooldown = *prior
			}
			released = true
		}
	}
	p.notifyLocked()
	p.mu.Unlock()
	if released {
		p.persistCooldowns()
	}
}

// coolExitLocked cools down accounts and guest sessions on proxy until until without duplicating an active captcha cooldown window; accounts other than accountID are marked collateral exit cooldowns keeping any prior unexpired cooldown; caller holds p.mu.
func (p *AccountPool) coolExitLocked(proxy string, until time.Time, accountID string) bool {
	cooled := false
	now := time.Now()
	until = until.Round(0)
	for _, entry := range p.entries {
		if entry.Info.Proxy != proxy || !until.After(entry.Cooldown.until) {
			continue
		}
		if entry.Cooldown.reason == "captcha" && until.Sub(entry.Cooldown.until) < time.Minute {
			continue
		}
		next := p.newCooldownLocked(now, until, "captcha", "")
		next.exit = entry.AccountID != accountID
		if next.exit && now.Before(entry.Cooldown.until) {
			prior := entry.Cooldown
			if prior.exit {
				prior = cooldown{}
				if entry.Cooldown.prior != nil {
					prior = *entry.Cooldown.prior
				}
			}
			if now.Before(prior.until) {
				next.prior = &prior
			}
		}
		entry.Cooldown = next
		cooled = true
		logging.Warn(entry.AccountID, "account cooldown", "until", until, "reason", reasonTexts["captcha"])
	}
	return cooled
}

// CaptchaCooldownUntil returns when an account's captcha cooldown expires, or zero if not in a captcha cooldown.
func (p *AccountPool) CaptchaCooldownUntil(accountID string) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil || entry.Cooldown.reason != "captcha" || !time.Now().Before(entry.Cooldown.until) {
		return time.Time{}
	}
	return entry.Cooldown.until
}

// rateLimitCooldown is the initial cooldown duration for upstream rate limiting.
const rateLimitCooldown = time.Minute

// rateLimitMaxCooldown is the upper bound for consecutive rate-limit cooldowns.
const rateLimitMaxCooldown = 10 * time.Minute

// rateLimitBackoff returns the cooldown duration for the fails-th consecutive failure, doubling from base.
func rateLimitBackoff(base time.Duration, fails int) time.Duration {
	return min(base<<min(fails-1, 4), rateLimitMaxCooldown)
}

// ipRestrictedSteps lists cooldown durations starting from the second consecutive egress IP restriction.
var ipRestrictedSteps = []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour}

// ipRestrictedBackoff returns the cooldown duration for the fails-th consecutive egress IP restriction: base on first, then 5, 15, 30, 60 minutes (never shorter than base).
func ipRestrictedBackoff(base time.Duration, fails int) time.Duration {
	if fails <= 1 {
		return base
	}
	return max(base, ipRestrictedSteps[min(fails-2, len(ipRestrictedSteps)-1)])
}

// failureScope reports whether an error only affects the current model and returns the cooldown reason code.
func failureScope(err error) (bool, string) {
	var protocolErr *gemini.ProtocolError
	if errors.As(err, &protocolErr) {
		switch protocolErr.Code {
		case 1033:
			return false, "upstream_error"
		case 1037:
			return true, "usage_limit"
		case 1061:
			return true, "upstream_error"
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
	case errors.Is(err, gemini.ErrVideoQuota), errors.Is(err, gemini.ErrImageQuota):
		return true, "usage_limit"
	case errors.As(err, &protocolErr) && protocolErr.HTTPStatus == 429:
		return true, "rate_limited"
	}
	return false, "upstream_error"
}

// usageReset returns the cooldown expiration for usage-limit and model-mismatch errors, preferring the reset timestamp in the error notice or falling back to the exhausted usage window reset time.
func usageReset(client *gemini.Client, err error) time.Time {
	if gemini.IsHighDemandModelMismatch(err) {
		return time.Time{}
	}
	if reset := gemini.VideoQuotaReset(err); reset.After(time.Now()) {
		return reset
	}
	if reset := gemini.ImageQuotaReset(err); reset.After(time.Now()) {
		return reset
	}
	if reset := gemini.ModelMismatchReset(err); reset.After(time.Now()) {
		return reset
	}
	if reset := gemini.ModelMismatchReset(err); reset.After(time.Now()) {
		return reset
	}
	var protocolErr *gemini.ProtocolError
	limited := errors.As(err, &protocolErr) && protocolErr.Code == 1037 || errors.Is(err, gemini.ErrModelMismatch)
	if !limited {
		return time.Time{}
	}
	return usageExhausted(client, time.Now())
}

// BindSession binds a successful response key to the account that produced it.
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

// ClearSession removes account affinity for an explicit session.
func (p *AccountPool) ClearSession(sessionKey string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.sessions, sessionKey)
}

// ClearSessionIfBound does not remove a newer binding made by another request.
func (p *AccountPool) ClearSessionIfBound(sessionKey, accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if binding, ok := p.sessions[sessionKey]; ok && binding.AccountID == accountID {
		delete(p.sessions, sessionKey)
	}
}

// Size returns the number of accounts and guest sessions currently able to serve requests.
func (p *AccountPool) Size() int {
	status := p.Status()
	if status.Guest != nil && status.Guest.State == StateReady {
		return status.Available + 1
	}
	return status.Available
}

// CatalogAccount represents an account that is ready or has loaded a model catalog.
type CatalogAccount struct {
	ID     string
	Client *gemini.Client
	Ready  bool
	// Guest indicates the guest session, used only when no signed-in accounts are available.
	Guest bool
}

// CatalogAccounts returns accounts that are ready or have a loaded model catalog for aggregating available models.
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

// OtherAccounts returns the IDs of all accounts and guest sessions other than accountID for single-account selection.
func (p *AccountPool) OtherAccounts(accountID string) map[string]struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	others := make(map[string]struct{}, len(p.entries))
	for _, entry := range p.entries {
		if entry.AccountID != accountID {
			others[entry.AccountID] = struct{}{}
		}
	}
	return others
}

// CatalogAccountsFor returns accounts that are ready or have a loaded model catalog within the request's API key and account scope.
func (p *AccountPool) CatalogAccountsFor(ctx context.Context) []CatalogAccount {
	excluded := p.scopeExcluded(ctx, "", nil)
	return slices.DeleteFunc(p.CatalogAccounts(), func(account CatalogAccount) bool {
		_, out := excluded[account.ID]
		return out
	})
}

// ModelAccounts returns the number of currently schedulable accounts per model, respecting model account bindings.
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

// ModelAvailability describes scheduling availability of a target model in the pool.
type ModelAvailability struct {
	// Scoped is the number of accounts allowed by the request's API key and model bindings.
	Scoped int
	// Catalog indicates at least one account is ready or has loaded a model catalog.
	Catalog bool
	// Known indicates at least one account's model catalog includes this model.
	Known bool
	// Ready indicates at least one account can be scheduled for this model.
	Ready bool
	// Reasons lists internal per-account reasons why supporting accounts cannot be scheduled.
	Reasons []string
	// Causes lists deduplicated public English reasons without account IDs why supporting accounts cannot be scheduled.
	Causes []string
	// Pending lists reasons for enabled accounts without a model catalog and not needing sign-in.
	Pending []string
	// PendingStates lists the state of each account in Pending, in the same order.
	PendingStates []string
}

// ModelAvailability returns scheduling availability for modelID across accounts scoped to the API key and model bindings.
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
		availability.Scoped++
		if entry.Client == nil || entry.State != StateReady && len(entry.Client.Models()) == 0 {
			if entry.State != StateDisabled && entry.State != StateAuthRequired {
				availability.Pending = append(availability.Pending, p.unavailableReason(entry, now, modelID))
				availability.PendingStates = append(availability.PendingStates, entry.State)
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
		if cause := p.publicReason(entry, now, modelID); !slices.Contains(availability.Causes, cause) {
			availability.Causes = append(availability.Causes, cause)
		}
	}
	if availability.Ready {
		availability.Reasons, availability.Causes = nil, nil
	}
	return availability
}

// publicReasonTexts maps cooldown reason codes to public English descriptions.
var publicReasonTexts = map[string]string{
	"usage_limit":    "usage limit reached",
	"rate_limited":   "rate limited",
	"ip_restricted":  "egress IP restricted",
	"captcha":        "captcha challenge",
	"model_mismatch": "model downgraded",
	"upstream_error": "upstream error",
}

// publicStateTexts maps account states to public English descriptions.
var publicStateTexts = map[string]string{
	StateInitializing: "initializing",
	StateCooldown:     "cooling down",
	StateAuthRequired: "needs sign-in",
	StateUnavailable:  "unavailable",
	StateDisabled:     "disabled",
}

// publicReason returns the public English reason an account cannot schedule modelID without account IDs or timestamps; caller holds p.mu.
func (p *AccountPool) publicReason(e *accountEntry, now time.Time, modelID string) string {
	if until := p.blockedUntil(e, now, modelID); e.State == StateReady && !until.IsZero() {
		value := e.Cooldown
		if model, ok := e.modelCooldown(modelID); ok && !model.until.Before(value.until) {
			value = model
		}
		if until.After(value.until) {
			value = cooldown{until: until, reason: "usage_limit"}
		}
		reason := cmp.Or(publicReasonTexts[value.reason], "cooling down")
		if value.cause != "" {
			reason += ": " + value.cause
		}
		return reason
	}
	return cmp.Or(publicStateTexts[e.State], e.State)
}

// AccountReason returns why an account cannot schedule modelID: scope mismatch, cooldown expiration, or account state.
func (p *AccountPool) AccountReason(ctx context.Context, accountID string, modelID string) string {
	key, _ := ctx.Value(apiKeyContextKey{}).(string)
	p.mu.Lock()
	defer p.mu.Unlock()
	if scope, bound := p.apiKeyAccounts[key]; key != "" && bound && !slices.Contains(scope, accountID) {
		return accountID + " is not among the accounts bound to this API key"
	}
	if scope, bound := p.modelBinding(modelID); bound && !slices.Contains(scope, accountID) {
		return accountID + " is not among the accounts bound to model " + modelID
	}
	if entry := p.entry(accountID); entry != nil {
		return p.unavailableReason(entry, time.Now(), modelID)
	}
	return accountID + " removed"
}

// PublicAccountReason returns the public English reason an account cannot schedule modelID without account IDs or timestamps.
func (p *AccountPool) PublicAccountReason(ctx context.Context, accountID string, modelID string) string {
	key, _ := ctx.Value(apiKeyContextKey{}).(string)
	p.mu.Lock()
	defer p.mu.Unlock()
	if scope, bound := p.apiKeyAccounts[key]; key != "" && bound && !slices.Contains(scope, accountID) {
		return "not one of the accounts bound to this API key"
	}
	if scope, bound := p.modelBinding(modelID); bound && !slices.Contains(scope, accountID) {
		return "not one of the accounts bound to model " + modelID
	}
	if entry := p.entry(accountID); entry != nil {
		return p.publicReason(entry, time.Now(), modelID)
	}
	return "removed"
}

// unavailableReason returns why an account cannot schedule modelID; caller holds p.mu.
func (p *AccountPool) unavailableReason(e *accountEntry, now time.Time, modelID string) string {
	if until := p.blockedUntil(e, now, modelID); e.State == StateReady && !until.IsZero() {
		value := e.Cooldown
		if model, ok := e.modelCooldown(modelID); ok && !model.until.Before(value.until) {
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

// Status returns a snapshot of the account pool state.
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

// Usage returns the latest cached official usage per account, or refreshes concurrently when refresh is true.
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
		status.FixedProxy = proxypool.Redact(e.Info.Proxy)
	case "direct":
		status.FixedProxy = proxypool.Direct
	}
	if e.State == StateReady && now.Before(e.Cooldown.until) {
		status.State = StateCooldown
		status.CooldownUntil, status.CooldownReason = timePointer(e.Cooldown.until), e.Cooldown.reason
	}
	for model, value := range e.activeModelCooldowns(now) {
		status.ModelCooldowns = append(status.ModelCooldowns, ModelCooldown{Model: model, Until: value.until, Reason: value.reason})
	}
	sort.Slice(status.ModelCooldowns, func(i, j int) bool { return status.ModelCooldowns[i].Model < status.ModelCooldowns[j].Model })
	for model, until := range e.modelAvoidUntil {
		if now.Before(until) {
			status.AvoidedModels = append(status.AvoidedModels, model)
		}
	}
	sort.Strings(status.AvoidedModels)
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

// schedulable reports whether the account can currently accept requests for modelID.
func (p *AccountPool) schedulable(e *accountEntry, now time.Time, modelID string) bool {
	return e.Client != nil && e.State == StateReady && p.blockedUntil(e, now, modelID).IsZero() && e.supportsModel(modelID)
}

// blockedUntil returns when the account or model cooldown expires, also accounting for exhausted usage windows unless the model is also served by guest; caller holds p.mu.
func (p *AccountPool) blockedUntil(e *accountEntry, now time.Time, modelID string) time.Time {
	var until time.Time
	if now.Before(e.Cooldown.until) {
		until = e.Cooldown.until
	}
	if value, ok := e.modelCooldown(modelID); ok && now.Before(value.until) && value.until.After(until) {
		until = value.until
	}
	if reset := usageExhausted(e.Client, now); reset.After(until) && !e.guest() && !p.quotaFree(e, modelID) {
		until = reset
	}
	return until
}

// cooldownModelKey returns the current catalog ID for modelID, or normalizes it via rename records if unavailable.
func (e *accountEntry) cooldownModelKey(modelID string) string {
	if modelID == "" {
		return ""
	}
	if e.Client != nil {
		if model, err := e.Client.ResolveModel(modelID); err == nil {
			return model.ID
		}
	}
	return gemini.CanonicalModelID(modelID)
}

// modelCooldown returns the cooldown matching modelID (including entries recorded under old IDs), taking the latest deadline if multiple match.
func (e *accountEntry) modelCooldown(modelID string) (cooldown, bool) {
	if modelID == "" || len(e.ModelCooldowns) == 0 {
		return cooldown{}, false
	}
	key := e.cooldownModelKey(modelID)
	var latest cooldown
	found := false
	for stored, value := range e.ModelCooldowns {
		if stored != key && e.cooldownModelKey(stored) != key {
			continue
		}
		if !found || value.until.After(latest.until) {
			latest, found = value, true
		}
	}
	return latest, found
}

// deleteModelCooldown deletes all cooldown entries matching modelID (including old IDs) and reports whether any existed.
func (e *accountEntry) deleteModelCooldown(modelID string) bool {
	if modelID == "" || len(e.ModelCooldowns) == 0 {
		return false
	}
	key := e.cooldownModelKey(modelID)
	deleted := false
	for stored := range e.ModelCooldowns {
		if stored == key || e.cooldownModelKey(stored) == key {
			delete(e.ModelCooldowns, stored)
			deleted = true
		}
	}
	return deleted
}

// setModelCooldown writes cooldown under modelID's current ID and removes any stale old-ID entries for the same model.
func (e *accountEntry) setModelCooldown(modelID string, value cooldown) string {
	key := e.cooldownModelKey(modelID)
	e.deleteModelCooldown(key)
	e.ModelCooldowns[key] = value
	return key
}

// activeModelCooldowns returns unexpired model cooldowns merged under each model's current catalog ID, retaining the latest deadline.
func (e *accountEntry) activeModelCooldowns(now time.Time) map[string]cooldown {
	if len(e.ModelCooldowns) == 0 {
		return nil
	}
	merged := make(map[string]cooldown, len(e.ModelCooldowns))
	for model, value := range e.ModelCooldowns {
		if !now.Before(value.until) {
			continue
		}
		key := e.cooldownModelKey(model)
		if existing, ok := merged[key]; !ok || value.until.After(existing.until) {
			merged[key] = value
		}
	}
	return merged
}

// quotaFree reports whether the resolved model matches the guest session's model, which the web client falls back to when quota is exhausted; caller holds p.mu.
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

// usageExhausted returns the latest reset time among exhausted 5-hour or weekly usage windows, or zero if none are exhausted.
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

// nextAvailable prefers signed-in accounts and falls back to the guest session when none are schedulable.
func (p *AccountPool) nextAvailable(now time.Time, modelID string, excludedAccountIDs map[string]struct{}) *accountEntry {
	if entry := p.nextFrom(now, modelID, excludedAccountIDs, false); entry != nil {
		return entry
	}
	return p.nextFrom(now, modelID, excludedAccountIDs, true)
}

// nextFrom selects an account or guest session: prefers accounts with an idle request slot, then all accounts, choosing among the largest context window by strategy.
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
	for _, pass := range []int{0, 1, 2} {
		available := func(entry *accountEntry) bool {
			if !eligible(entry) {
				return false
			}
			isLocal := entry.Client.HasCustomAppModel(modelID)
			switch pass {
			case 0:
				return !entry.Client.Busy() && (!isLocal || !entry.localBusy)
			case 1:
				return isLocal && !entry.localBusy
			default:
				return true
			}
		}
		maxContextWindow := -1
		preferredWindow := -1
		for _, entry := range p.entries {
			if available(entry) {
				window := entry.Client.ContextWindow()
				maxContextWindow = max(maxContextWindow, window)
				if !now.Before(entry.modelAvoidUntil[modelID]) {
					preferredWindow = max(preferredWindow, window)
				}
			}
		}
		if maxContextWindow < 0 {
			continue
		}
		// Only avoid high-demand accounts among equal context-window candidates without downgrading context or changing hard cooldowns.
		candidate := func(entry *accountEntry) bool {
			return available(entry) && (preferredWindow != maxContextWindow ||
				!now.Before(entry.modelAvoidUntil[modelID]))
		}
		if p.strategy == LeastUsed {
			if entry, idx := p.pickLeastUsed(now, start, candidate, maxContextWindow); entry != nil {
				p.index = idx + 1
				return entry
			}
			continue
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

// pickLeastUsed chooses among eligible candidates ordered by lowest effective 5-hour usage, breaking ties by weekly usage within leastUsedBand and then round-robin; accounts without usage data use the batch average.
func (p *AccountPool) pickLeastUsed(now time.Time, start uint64, candidate func(*accountEntry) bool, maxContextWindow int) (*accountEntry, uint64) {
	type scored struct {
		idx      int
		entry    *accountEntry
		cur      float64
		hasCur   bool
		week     float64
		hasWeek  bool
		effCur   float64
		baseWeek float64
	}
	var items []scored
	var curSum, weekSum float64
	var curCount, weekCount int
	for idx, entry := range p.entries {
		if !candidate(entry) || entry.Client.ContextWindow() != maxContextWindow {
			continue
		}
		syncUsageDispatches(entry)
		item := scored{idx: idx, entry: entry}
		if usage := entry.Client.CachedUsage(); usage != nil {
			item.cur, item.hasCur = windowRatio(usage.Current, now)
			item.week, item.hasWeek = windowRatio(usage.Weekly, now)
			if item.hasCur {
				curSum += item.cur
				curCount++
			}
			if item.hasWeek {
				weekSum += item.week
				weekCount++
			}
		}
		items = append(items, item)
	}
	if len(items) == 0 {
		return nil, 0
	}
	if len(items) == 1 {
		return items[0].entry, uint64(items[0].idx)
	}
	avgCur, avgWeek := 0.0, 0.0
	if curCount > 0 {
		avgCur = curSum / float64(curCount)
	}
	if weekCount > 0 {
		avgWeek = weekSum / float64(weekCount)
	}
	minEffCur := 0.0
	for i := range items {
		baseCur := avgCur
		if items[i].hasCur {
			baseCur = items[i].cur
		}
		items[i].effCur = baseCur + float64(items[i].entry.dispatches)*leastUsedDispatchWeight
		items[i].baseWeek = avgWeek
		if items[i].hasWeek {
			items[i].baseWeek = items[i].week
		}
		if i == 0 || items[i].effCur < minEffCur {
			minEffCur = items[i].effCur
		}
	}
	inCurBand := make([]bool, len(items))
	minWeek := 0.0
	firstWeek := true
	for i := range items {
		if items[i].effCur <= minEffCur+leastUsedBand {
			inCurBand[i] = true
			if firstWeek || items[i].baseWeek < minWeek {
				minWeek = items[i].baseWeek
				firstWeek = false
			}
		}
	}
	finalists := make(map[int]*accountEntry, len(items))
	for i := range items {
		if inCurBand[i] && items[i].baseWeek <= minWeek+leastUsedBand {
			finalists[items[i].idx] = items[i].entry
		}
	}
	n := uint64(len(p.entries))
	for offset := uint64(0); offset < n; offset++ {
		idx := (start + offset) % n
		if entry, ok := finalists[int(idx)]; ok {
			return entry, idx
		}
	}
	return nil, 0
}

// syncUsageDispatches resets the temporary dispatch counter once official usage has refreshed.
func syncUsageDispatches(e *accountEntry) {
	if e.Client == nil {
		return
	}
	if usage := e.Client.CachedUsage(); usage != nil && !usage.FetchedAt.Equal(e.usageFetchedAt) {
		e.usageFetchedAt = usage.FetchedAt
		e.dispatches = 0
	}
}

// noteDispatch increments the temporary dispatch counter when the account is idle to prevent requests from piling onto one account between refreshes.
func noteDispatch(e *accountEntry) {
	syncUsageDispatches(e)
	if e.Client != nil && !e.Client.Busy() {
		e.dispatches++
	}
}

// windowRatio returns the current effective used ratio of a window, treating expired resets as 0.
func windowRatio(window *gemini.UsageWindow, now time.Time) (float64, bool) {
	if window == nil {
		return 0, false
	}
	if !window.ResetAt.IsZero() && !window.ResetAt.After(now) {
		return 0, true
	}
	return max(window.UsedRatio, 0), true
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

// LookupAccount looks up an account's canonical ID, state, and enabled flag without allocating.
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
