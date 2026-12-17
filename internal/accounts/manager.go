// Package accounts manages account initialization, recovery, cookie rotation, and runtime additions/removals.
package accounts

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/chromeauth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
)

// Settings holds configuration for the account lifecycle.
type Settings struct {
	// InitTimeout is the timeout for a single account initialization attempt.
	InitTimeout time.Duration
	// RetryInterval is the interval before retrying initialization after a failure.
	RetryInterval time.Duration
	// Proxy is a comma-separated proxy pool assigned to accounts without a fixed proxy and to the guest session.
	Proxy string
	// SaveHistory indicates whether generation requests are saved to official web history.
	SaveHistory bool
	// AuthDir is the directory where accounts imported from the admin API are written.
	AuthDir string
	// Concurrency is the maximum concurrent upstream requests per account.
	Concurrency int
}

// Manager runs initialization, failure recovery, and cookie rotation for each account, and supports runtime additions and removals.
type Manager struct {
	ctx      context.Context
	pool     *balancer.AccountPool
	mu       sync.Mutex
	settings Settings
	accounts map[string]*managed
	order    []string
	// guest is the lifecycle of the guest session.
	guest *managed
	// operations serializes stop and restart calls for the same account.
	operations sync.Map
	// proxies is the shared proxy pool for accounts without a fixed proxy; proxyCheck requests an immediate check.
	proxies    *proxypool.Pool
	proxyCheck chan struct{}
	// guestMu serializes guest session restarts.
	guestMu sync.Mutex
}

type managed struct {
	account   auth.LoadedAccount
	cancel    context.CancelFunc
	done      chan struct{}
	firstDone chan struct{}
}

// operate acquires the per-account operation lock and returns a release function.
func (m *Manager) operate(accountID string) func() {
	lock, _ := m.operations.LoadOrStore(accountID, &sync.Mutex{})
	mutex := lock.(*sync.Mutex)
	mutex.Lock()
	return mutex.Unlock
}

// New creates an account manager; all accounts stop when ctx is canceled.
func New(ctx context.Context, pool *balancer.AccountPool, settings Settings) *Manager {
	manager := &Manager{
		ctx: ctx, pool: pool, settings: settings, accounts: make(map[string]*managed),
		proxies: proxypool.New(config.SplitList(settings.Proxy)), proxyCheck: make(chan struct{}, 1),
	}
	pool.OnTransportError(manager.requestProxyCheck)
	pool.OnCaptcha(manager.handleCaptcha)
	return manager
}

// Pool returns the account pool.
func (m *Manager) Pool() *balancer.AccountPool {
	return m.pool
}

// Settings returns the current account settings.
func (m *Manager) Settings() Settings {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.settings
}

// Start registers and starts all accounts and the guest session, returning after the first initialization round completes.
func (m *Manager) Start(accounts []auth.LoadedAccount) {
	for _, account := range accounts {
		m.proxies.SetFixed(account.ID, fixedProxy(account))
	}
	var wait sync.WaitGroup
	for _, account := range accounts {
		wait.Add(1)
		m.launch(account, nil, nil, wait.Done)
	}
	wait.Add(1)
	m.launchGuest(nil, wait.Done)
	wait.Wait()
	go m.watchProxies()
}

// guestReloadInterval is the interval at which the guest session reloads the homepage and model catalog, matching the default account rotation interval.
const guestReloadInterval = 10 * time.Minute

// launchGuest creates the guest client and starts its lifecycle, calling firstDone when its first init round finishes; if previous is non-nil, it keeps serving requests until the new client finishes its first init round.
func (m *Manager) launchGuest(previous *managed, firstDone func()) {
	settings := m.Settings()
	proxy, source := m.poolProxy(gemini.GuestID)
	info := balancer.AccountInfo{Source: balancer.SourceGuest, Proxy: proxy, ProxySource: source}
	if previous == nil {
		m.pool.Register(gemini.GuestID, info, false)
	} else {
		m.pool.SetInfo(gemini.GuestID, info)
	}
	client, err := gemini.NewGuestClient(proxy, settings.Concurrency)
	if err != nil {
		m.handover(gemini.GuestID, nil, previous)
		m.pool.MarkFailed(gemini.GuestID, err)
		logging.Error(gemini.GuestID, "guest session creation failed", "error", err)
		firstDone()
		return
	}
	if previous == nil {
		m.pool.SetClient(gemini.GuestID, client)
	}
	ctx, cancel := context.WithCancel(m.ctx)
	entry := &managed{cancel: cancel, done: make(chan struct{})}
	m.mu.Lock()
	m.guest = entry
	m.mu.Unlock()
	go func() {
		defer close(entry.done)
		m.runGuest(ctx, proxy, client, previous, firstDone)
	}()
}

// withAccountProxyHint attaches host-proxy troubleshooting guidance when a network or timeout error occurs via a loopback proxy inside a container.
func withAccountProxyHint(proxyURL string, err error) error {
	if errors.Is(err, gemini.ErrTransport) || errors.Is(err, context.DeadlineExceeded) {
		return proxypool.WithLoopbackHint(proxyURL, err)
	}
	return err
}

// runGuest initializes the guest session until it succeeds, then periodically reloads the homepage and model catalog (preserving existing params on failure); swaps out previous when the first init round finishes.
func (m *Manager) runGuest(ctx context.Context, proxy string, client *gemini.Client, previous *managed, firstDone func()) {
	first := sync.OnceFunc(firstDone)
	defer first()
	for {
		settings := m.Settings()
		started := time.Now()
		initContext, cancel := context.WithTimeout(ctx, settings.InitTimeout)
		err := client.Init(initContext)
		cancel()
		if ctx.Err() != nil {
			return
		}
		m.handover(gemini.GuestID, client, previous)
		previous = nil
		if err == nil {
			client.ObserveCatalog()
			m.pool.MarkReady(gemini.GuestID)
			logging.Info(gemini.GuestID, "guest session ready", "models", len(client.Models()), "elapsed", time.Since(started))
			break
		}
		err = withAccountProxyHint(proxy, err)
		retry := retryInterval(settings.RetryInterval, err)
		if m.pool.MarkFailed(gemini.GuestID, err) {
			logging.Warn(gemini.GuestID, "guest session init failed", "elapsed", time.Since(started), "nextRetry", retry, "error", err)
		}
		first()
		if !sleep(ctx, retry) {
			return
		}
	}
	first()
	for sleep(ctx, rotationWait(guestReloadInterval)) {
		if !m.waitCaptchaCooldown(ctx, gemini.GuestID) {
			return
		}
		before := catalogOf(client)
		initContext, cancel := context.WithTimeout(ctx, m.Settings().InitTimeout)
		err := client.Init(initContext)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			err = withAccountProxyHint(proxy, err)
			if errors.Is(err, gemini.ErrCaptcha) {
				m.pool.ReportFailure(gemini.GuestID, "", err)
				if !m.waitCaptchaCooldown(ctx, gemini.GuestID) {
					return
				}
				continue
			}
			m.pool.RecordError(gemini.GuestID, err)
			logging.Warn(gemini.GuestID, "guest session reload failed", "next", guestReloadInterval, "error", err)
			continue
		}
		client.ObserveCatalog()
		logCatalogChange(gemini.GuestID, before, catalogOf(client))
	}
}

// StopGuest stops and removes the guest session from the account pool.
func (m *Manager) StopGuest() {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	m.mu.Lock()
	entry := m.guest
	m.guest = nil
	m.mu.Unlock()
	if entry != nil {
		entry.cancel()
		<-entry.done
	}
	m.pool.Remove(gemini.GuestID)
}

// RelaunchGuest recreates and starts the guest session.
func (m *Manager) RelaunchGuest() {
	m.relaunchGuest()
}

// Add registers and starts a newly imported account, returning after the first init round finishes.
func (m *Manager) Add(account auth.LoadedAccount) error {
	defer m.operate(account.ID)()
	m.mu.Lock()
	entry := m.accounts[account.ID]
	m.mu.Unlock()
	if entry != nil {
		if entry.firstDone != nil {
			select {
			case <-entry.firstDone:
			case <-m.ctx.Done():
				return m.ctx.Err()
			}
		}
		return nil
	}
	firstDone := make(chan struct{})
	var once sync.Once
	m.launch(account, nil, firstDone, func() { once.Do(func() { close(firstDone) }) })
	select {
	case <-firstDone:
	case <-m.ctx.Done():
		return m.ctx.Err()
	}
	return nil
}

// WaitFirstInit waits for an account's first initialization round to finish (if currently initializing).
func (m *Manager) WaitFirstInit(ctx context.Context, accountID string) {
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil || entry.firstDone == nil {
		return
	}
	select {
	case <-entry.firstDone:
	case <-ctx.Done():
	case <-m.ctx.Done():
	}
}

// handover switches the account pool to client during a replacement launch, then stops previous's lifecycle; does nothing if previous is nil.
func (m *Manager) handover(accountID string, client *gemini.Client, previous *managed) {
	if previous == nil {
		return
	}
	if client != nil {
		m.pool.SetClient(accountID, client)
	}
	if previous.cancel != nil {
		previous.cancel()
		<-previous.done
	}
}

// launch creates an account client and starts its lifecycle, calling firstDone when the first init round finishes or the account is disabled; file-backed accounts start with the file's current cookies, renewal material, and settings; if previous is non-nil, it keeps serving requests until the new client finishes its first init round.
func (m *Manager) launch(account auth.LoadedAccount, previous *managed, firstDoneCh chan struct{}, firstDone func()) {
	if account.File != nil {
		account = account.File.Account()
	}
	proxy, source := m.accountProxy(account)
	account.ProxyURL = proxy
	info := balancer.AccountInfo{Source: "cookie", Profile: account.Profile, Proxy: proxy, ProxySource: source}
	if account.OAuth != nil {
		info.Source = "chrome"
	}
	if account.File != nil {
		info.Path = account.File.Path()
	}
	if previous == nil {
		m.pool.Register(account.ID, info, account.Disabled)
	} else {
		m.pool.SetInfo(account.ID, info)
	}
	m.mu.Lock()
	if _, exists := m.accounts[account.ID]; !exists {
		m.order = append(m.order, account.ID)
	}
	if firstDoneCh == nil {
		firstDoneCh = make(chan struct{})
		orig := firstDone
		var once sync.Once
		firstDone = func() {
			once.Do(func() { close(firstDoneCh) })
			if orig != nil {
				orig()
			}
		}
	}
	entry := &managed{account: account, firstDone: firstDoneCh}
	m.accounts[account.ID] = entry
	settings := m.settings
	m.mu.Unlock()
	if account.Disabled {
		m.handover(account.ID, nil, previous)
		firstDone()
		return
	}

	account.Source.Concurrency = settings.Concurrency
	client, err := gemini.NewClient(account.Source, account.ProxyURL, settings.SaveHistory)
	if err != nil {
		m.handover(account.ID, nil, previous)
		m.pool.MarkFailed(account.ID, err)
		logging.Error(account.ID, "account creation failed", "error", err)
		firstDone()
		return
	}
	if previous == nil {
		m.pool.SetClient(account.ID, client)
	}
	ctx, cancel := context.WithCancel(m.ctx)
	entry.cancel, entry.done = cancel, make(chan struct{})
	go func() {
		defer close(entry.done)
		m.run(ctx, account, client, previous, firstDone)
	}()
}

// networkRetryInterval caps the retry interval after a connection failure or initialization timeout.
const networkRetryInterval = 10 * time.Second

// retryInterval returns the retry delay after an init failure: capped at networkRetryInterval for transport/timeout errors, set to balancer.CaptchaCooldown for captcha blocks, and the configured value otherwise.
func retryInterval(configured time.Duration, err error) time.Duration {
	switch {
	case errors.Is(err, gemini.ErrTransport) || errors.Is(err, context.DeadlineExceeded):
		return min(configured, networkRetryInterval)
	case errors.Is(err, gemini.ErrCaptcha):
		return balancer.CaptchaCooldown
	}
	return configured
}

// run initializes the account until it succeeds, then rotates cookies at the interval returned by the rotation page until ctx is canceled; swaps out previous when the first init round finishes.
func (m *Manager) run(ctx context.Context, account auth.LoadedAccount, client *gemini.Client, previous *managed, firstDone func()) {
	first := sync.OnceFunc(firstDone)
	defer first()
	for {
		settings := m.Settings()
		started := time.Now()
		err := initialize(ctx, client, settings.InitTimeout)
		if ctx.Err() != nil {
			return
		}
		m.handover(account.ID, client, previous)
		previous = nil
		if err == nil {
			client.ObserveCatalog()
			m.pool.MarkReady(account.ID)
			logReady(account, client, time.Since(started))
			break
		}
		err = withAccountProxyHint(account.ProxyURL, err)
		retry := retryInterval(settings.RetryInterval, err)
		if m.pool.MarkFailed(account.ID, err) {
			logging.Error(account.ID, "account init failed", "elapsed", time.Since(started), "nextRetry", retry, "error", err)
		} else {
			logging.Debug(account.ID, "account init failed", "error", err)
		}
		first()
		if !sleep(ctx, retry) {
			return
		}
	}
	first()

	rotator := gemini.NewCookieRotator(client)
	for {
		if !m.waitCaptchaCooldown(ctx, account.ID) {
			return
		}
		started := time.Now()
		before := catalogOf(client)
		next, err := rotator.Rotate(ctx)
		if ctx.Err() != nil {
			return
		}
		state := m.state(account.ID)
		switch {
		case err == nil:
			client.ObserveCatalog()
			logCatalogChange(account.ID, before, catalogOf(client))
			if state == balancer.StateAuthRequired || state == balancer.StateUnavailable {
				m.pool.MarkReady(account.ID)
				logging.Info(account.ID, "account recovered and ready", "elapsed", time.Since(started))
			}
			logging.Debug(account.ID, "cookie rotation completed", "elapsed", time.Since(started), "next", next)
		case rotationTooSoon(err):
			logging.Debug(account.ID, "cookie rotation too soon", "next", next)
		case gemini.IsAuthenticationError(err):
			if account.OAuth == nil {
				next = max(next, time.Hour)
			}
			if m.pool.MarkFailed(account.ID, err) {
				logging.Warn(account.ID, "account session expired", "nextCheck", next, "error", err)
			}
		case errors.Is(err, gemini.ErrAccountRestricted):
			if m.pool.MarkFailed(account.ID, err) {
				logging.Warn(account.ID, "account unavailable", "nextCheck", next, "error", err)
			}
		case errors.Is(err, gemini.ErrCaptcha):
			m.pool.ReportFailure(account.ID, "", err)
			continue
		default:
			m.pool.RecordError(account.ID, err)
			logging.Warn(account.ID, "cookie rotation failed", "next", next, "error", err)
		}
		if !sleep(ctx, rotationWait(next)) {
			return
		}
	}
}

// rotationJitter is the maximum random stagger added to periodic rotations so multiple accounts sharing an exit do not rotate or reload at once.
const rotationJitter = 30 * time.Second

// rotationWait adds random stagger to long periodic rotation intervals while preserving short intervals and device-bound active refreshes.
func rotationWait(next time.Duration) time.Duration {
	if next < guestReloadInterval {
		return next
	}
	return next + rand.N(rotationJitter)
}

// waitCaptchaCooldown pauses background requests while the account is in a captcha cooldown, returning when the cooldown expires, is manually cleared, or ctx is canceled.
func (m *Manager) waitCaptchaCooldown(ctx context.Context, accountID string) bool {
	for {
		until := m.pool.CaptchaCooldownUntil(accountID)
		wait := time.Until(until)
		if until.IsZero() || wait <= 0 {
			return true
		}
		changed := m.pool.Changed()
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-changed:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// initialize loads homepage parameters, the model catalog, preferences, and usage; if usage data is unavailable for an account (e.g., Google Workspace), it still becomes ready.
func initialize(ctx context.Context, client *gemini.Client, timeout time.Duration) error {
	initContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := client.Init(initContext); err != nil {
		return err
	}
	if _, err := client.FetchUsage(initContext); err != nil && !errors.Is(err, gemini.ErrUsageUnavailable) {
		return err
	}
	return nil
}

// rotationTooSoon reports whether a rotation failure is a 429 due to rotating too soon after the previous one, excluding captcha blocks.
func rotationTooSoon(err error) bool {
	var protocolErr *gemini.ProtocolError
	return !errors.Is(err, gemini.ErrCaptcha) && errors.As(err, &protocolErr) && protocolErr.Code == 429
}

func logReady(account auth.LoadedAccount, client *gemini.Client, duration time.Duration) {
	fields := []any{"models", len(client.Models()), "window", client.ContextWindow()}
	if tier := client.Tier(); tier != "" {
		fields = append([]any{"tier", tier}, fields...)
	}
	if email := client.Email(); email != "" {
		fields = append([]any{"email", email}, fields...)
	}
	if account.ProxyURL != "" {
		fields = append(fields, "proxy", proxypool.Redact(account.ProxyURL))
	}
	fields = append(fields, "elapsed", duration)
	logging.Info(account.ID, "account ready", fields...)
}

// accountCatalog holds an account's tier and model IDs for detecting changes after periodic reloads.
type accountCatalog struct {
	tier   string
	models []string
}

func catalogOf(client *gemini.Client) accountCatalog {
	catalog := accountCatalog{tier: client.Tier()}
	for _, model := range client.Models() {
		catalog.models = append(catalog.models, model.ID)
	}
	return catalog
}

// logCatalogChange logs a warning when an account's tier changes and an info line listing added/removed models when its catalog changes.
func logCatalogChange(accountID string, before, after accountCatalog) {
	if before.tier != after.tier {
		logging.Warn(accountID, "account subscription tier changed", "tier", before.tier+" → "+after.tier)
	}
	var fields []any
	if added := missingFrom(after.models, before.models); len(added) > 0 {
		fields = append(fields, "added", strings.Join(added, ","))
	}
	if removed := missingFrom(before.models, after.models); len(removed) > 0 {
		fields = append(fields, "removed", strings.Join(removed, ","))
	}
	if len(fields) > 0 {
		logging.Info(accountID, "account model catalog changed", fields...)
	}
}

// missingFrom returns IDs present in ids but absent from others.
func missingFrom(ids, others []string) []string {
	var missing []string
	for _, id := range ids {
		if !slices.Contains(others, id) {
			missing = append(missing, id)
		}
	}
	return missing
}

func (m *Manager) state(accountID string) string {
	for _, account := range m.pool.Status().Accounts {
		if account.AccountID == accountID {
			return account.State
		}
	}
	return ""
}

// stop stops the account's lifecycle goroutine and waits for it to exit.
func (m *Manager) stop(accountID string) (*managed, error) {
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil {
		return nil, fmt.Errorf("account %q does not exist", accountID)
	}
	if entry.cancel != nil {
		entry.cancel()
		<-entry.done
		entry.cancel = nil
	}
	return entry, nil
}

// Remove stops and deletes an account along with its auth state file.
func (m *Manager) Remove(accountID string) error {
	defer m.operate(accountID)()
	entry, err := m.stop(accountID)
	if err != nil {
		return err
	}
	m.pool.Remove(accountID)
	m.proxies.Release(accountID)
	m.mu.Lock()
	delete(m.accounts, accountID)
	for index, id := range m.order {
		if id == accountID {
			m.order = append(m.order[:index], m.order[index+1:]...)
			break
		}
	}
	m.mu.Unlock()
	if entry.account.File != nil {
		path := entry.account.File.Path()
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove auth state %s: %w", path, err)
		}
		_ = os.Remove(filepath.Dir(path))
	}
	logging.Info(accountID, "account removed")
	return nil
}

// SetEnabled enables or disables an account and writes the change back to its auth state.
func (m *Manager) SetEnabled(accountID string, enabled bool) error {
	defer m.operate(accountID)()
	entry, err := m.stop(accountID)
	if err != nil {
		return err
	}
	if entry.account.File != nil {
		if err := entry.account.File.SetDisabled(!enabled); err != nil {
			return err
		}
	}
	entry.account.Disabled = !enabled
	if !enabled {
		m.pool.SetDisabled(accountID, true)
		logging.Info(accountID, "account disabled")
		return nil
	}
	m.pool.SetDisabled(accountID, false)
	logging.Info(accountID, "account enabled")
	return m.restart(entry.account)
}

// SetProxy updates an account's fixed proxy and reinitializes it; empty string assigns from the pool, and "direct" uses a direct connection.
func (m *Manager) SetProxy(accountID string, proxy string) error {
	proxy = strings.TrimSpace(proxy)
	if proxy != "" && proxy != proxypool.Direct {
		if _, err := chromeauth.ValidateProxy(proxy); err != nil {
			return err
		}
	}
	defer m.operate(accountID)()
	entry, err := m.stop(accountID)
	if err != nil {
		return err
	}
	if entry.account.File != nil {
		if err := entry.account.File.SetProxy(proxy); err != nil {
			return err
		}
	}
	entry.account.ProxyURL, _ = m.accountProxy(entry.account)
	logging.Info(accountID, "account proxy updated", "proxy", cmp.Or(proxypool.Redact(entry.account.ProxyURL), "direct"))
	return m.restart(entry.account)
}

// TemporaryClient creates and initializes a standalone client from a disabled account's current auth state without adding it to the pool; the account remains disabled.
func (m *Manager) TemporaryClient(ctx context.Context, accountID string) (*gemini.Client, error) {
	m.mu.Lock()
	entry := m.accounts[accountID]
	settings := m.settings
	m.mu.Unlock()
	if entry == nil {
		return nil, fmt.Errorf("account %q does not exist", accountID)
	}
	account := entry.account
	if account.File != nil {
		account = account.File.Account()
	}
	proxy := fixedProxy(account)
	switch proxy {
	case "":
		proxy = m.importProxy()
	case proxypool.Direct:
		proxy = ""
	}
	account.ProxyURL = proxy
	account.Source.Concurrency = settings.Concurrency
	client, err := gemini.NewClient(account.Source, proxy, settings.SaveHistory)
	if err != nil {
		return nil, err
	}
	if err := initialize(ctx, client, settings.InitTimeout); err != nil {
		client.CloseIdleConnections()
		return nil, withAccountProxyHint(proxy, err)
	}
	return client, nil
}

// Verify reinitializes an account and returns the result.
func (m *Manager) Verify(accountID string) error {
	defer m.operate(accountID)()
	entry, err := m.stop(accountID)
	if err != nil {
		return err
	}
	if entry.account.Disabled {
		return fmt.Errorf("account %q is disabled", accountID)
	}
	logging.Info(accountID, "re-verifying account")
	if err := m.restart(entry.account); err != nil {
		return err
	}
	for _, account := range m.pool.Status().Accounts {
		if account.AccountID == accountID && account.State != balancer.StateReady && account.State != balancer.StateCooldown {
			return errors.New(account.LastError)
		}
	}
	return nil
}

// SetSettings updates account settings and concurrently replaces affected clients while existing clients continue serving until first init completes: proxy pool changes affect accounts whose assigned proxy changed and the guest session; save-history changes affect all accounts; concurrency changes affect all accounts and the guest session.
func (m *Manager) SetSettings(settings Settings) {
	m.mu.Lock()
	previous := m.settings
	m.settings = settings
	ids := append([]string(nil), m.order...)
	m.mu.Unlock()
	if previous.Proxy != settings.Proxy {
		m.proxies.SetProxies(config.SplitList(settings.Proxy))
		m.requestProxyCheck()
	}
	var wait sync.WaitGroup
	for _, id := range ids {
		wait.Add(1)
		go func() {
			defer wait.Done()
			defer m.operate(id)()
			m.mu.Lock()
			entry := m.accounts[id]
			m.mu.Unlock()
			if entry == nil || entry.account.Disabled {
				return
			}
			account := entry.account
			proxyChanged := usesGlobalProxy(account) && m.proxies.Assign(id) != account.ProxyURL
			if proxyChanged || previous.SaveHistory != settings.SaveHistory || previous.Concurrency != settings.Concurrency {
				_ = m.await(func(firstDone func()) { m.launch(account, entry, nil, firstDone) })
			}
		}()
	}
	if previous.Proxy != settings.Proxy || previous.Concurrency != settings.Concurrency {
		wait.Add(1)
		go func() {
			defer wait.Done()
			m.relaunchGuest()
		}()
	}
	wait.Wait()
}

// usesGlobalProxy reports whether an account has no fixed proxy and is assigned from the proxy pool.
func usesGlobalProxy(account auth.LoadedAccount) bool {
	return fixedProxy(account) == ""
}

// restart relaunches an account with a new client and waits for its first init round to finish.
func (m *Manager) restart(account auth.LoadedAccount) error {
	return m.await(func(firstDone func()) { m.launch(account, nil, nil, firstDone) })
}

// await calls launch and waits for its first init round to complete or the service to stop.
func (m *Manager) await(launch func(firstDone func())) error {
	done := make(chan struct{})
	launch(sync.OnceFunc(func() { close(done) }))
	select {
	case <-done:
		return nil
	case <-m.ctx.Done():
		return m.ctx.Err()
	}
}

// IDs returns account IDs in registration order.
func (m *Manager) IDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.order...)
}

// ImportCookie imports and starts an account from a Cookie header, browser-exported JSON, or Netscape cookies.txt.
func (m *Manager) ImportCookie(ctx context.Context, cookies string, id string, proxy string, authUser int) (string, error) {
	path, _, err := chromeauth.ImportCookies(ctx, chromeauth.CookieImportOptions{Cookies: cookies, ID: id, Output: m.Settings().AuthDir, Proxy: proxy, RequestProxy: m.importProxy(), AuthUser: authUser})
	if err != nil {
		return "", err
	}
	return m.addFile(path)
}

// ImportState validates the auth state uploaded by setup --remote, writes it to the auth directory, and adds or updates the account.
func (m *Manager) ImportState(data []byte) (string, error) {
	var state auth.StorageState
	if err := json.Unmarshal(data, &state); err != nil {
		return "", fmt.Errorf("invalid auth state: %w", err)
	}
	state.Metadata.ID = chromeauth.AccountID(state.Metadata.ID)
	path := filepath.Join(m.Settings().AuthDir, state.Metadata.ID, "storage-state.json")
	state.Metadata = auth.Inherit(path, state.Metadata)
	file, err := auth.New(path, state)
	if err != nil {
		return "", err
	}
	if err := file.Write(); err != nil {
		return "", err
	}
	return m.addFile(file.Path())
}

// addFile reads an auth state file; if the account already exists, replaces its client while letting the old client serve until the new client's first init finishes, otherwise adds it.
func (m *Manager) addFile(path string) (string, error) {
	file, err := auth.Load(path)
	if err != nil {
		return "", err
	}
	account := file.Account()
	m.mu.Lock()
	_, exists := m.accounts[account.ID]
	m.mu.Unlock()
	if exists {
		defer m.operate(account.ID)()
		m.mu.Lock()
		previous := m.accounts[account.ID]
		m.mu.Unlock()
		logging.Info(account.ID, "account credentials updated")
		return account.ID, m.await(func(firstDone func()) { m.launch(account, previous, nil, firstDone) })
	}
	logging.Info(account.ID, "account imported")
	return account.ID, m.Add(account)
}

// SetPairingRenewal updates an account's remote pairing renewal credential digest and writes it back.
func (m *Manager) SetPairingRenewal(accountID string, digest string) error {
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil {
		return fmt.Errorf("account %q does not exist", accountID)
	}
	return entry.account.File.SetPairingRenewal(digest)
}

// PairingRenewal returns the saved remote pairing renewal credential digest, or empty if the account does not exist or has no remote pairing.
func (m *Manager) PairingRenewal(accountID string) string {
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil {
		return ""
	}
	return entry.account.File.Metadata().PairingRenewal
}

func sleep(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
