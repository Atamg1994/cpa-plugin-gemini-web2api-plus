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
	"github.com/Mag1cFall/Gemini-Web2API/internal/resident"
)

// Settings holds configuration for account lifecycle management.
type Settings struct {
	// InitTimeout is the timeout for a single account initialization attempt.
	InitTimeout time.Duration
	// RetryInterval is the wait interval before retrying initialization after failure.
	RetryInterval time.Duration
	// Proxy is a comma-separated proxy pool assigned to guest sessions and accounts without a fixed proxy.
	Proxy string
	// SaveHistory controls whether generation requests are saved to official web history.
	SaveHistory bool
	// AuthDir is the directory where imported account auth states are written.
	AuthDir string
	// Concurrency is the maximum number of concurrent upstream requests per account.
	Concurrency int
	// ClientProfile selects the upstream request identity profile ("desktop" or "web").
	ClientProfile string
	// DataDir is the plugin data directory used for persistent WAA interpreter caches and state.
	DataDir string
	// ResidentWorker selects the resident worker backend: "waa" | "browser" | "off" (empty defaults to "off" unless ResidentBrowser is true).
	ResidentWorker string
	// WarmWorkers controls how many accounts to warm at startup (-1 all, 0 lazy, N > 0 first N).
	WarmWorkers int
	// MaxActiveWorkers caps concurrently active resident workers (0 unlimited, N > 0 LRU-evicts excess).
	MaxActiveWorkers int
	// WarmStartupConcurrency limits cold-start warm concurrency (<= 0 defaults to 2).
	WarmStartupConcurrency int
	// WAAShards caps SpiderMonkey OS worker threads (<= 0 auto).
	WAAShards int
	// ResidentBrowser is a legacy option that enables headless Chrome resident mode when ResidentWorker is empty.
	ResidentBrowser bool
	// ChromePath overrides the local Chrome / Chromium / Edge / Brave executable path.
	ChromePath string
	// GuestEnabled controls whether the guest session is enabled.
	GuestEnabled bool
}

// Manager runs initialization, failure recovery, and cookie rotation for each account and supports runtime additions and removals.
type Manager struct {
	ctx      context.Context
	pool     *balancer.AccountPool
	mu       sync.Mutex
	settings Settings
	accounts map[string]*managed
	order    []string
	// guest tracks the guest session lifecycle.
	guest *managed
	// operations serializes stop and restart operations per account.
	operations sync.Map
	// proxies is the shared proxy pool for accounts without a fixed proxy; proxyCheck triggers an immediate pool check.
	proxies    *proxypool.Pool
	proxyCheck chan struct{}
	// guestMu serializes guest session restarts.
	guestMu sync.Mutex
	// initSlots limits concurrent account initializations per egress (proxy URL, or empty for direct), guarded by mu.
	initSlots map[string]chan struct{}
	// proxyCancel and proxyDone manage background proxy watcher pause and exit.
	proxyCancel context.CancelFunc
	proxyDone   chan struct{}
	// paused marks the manager paused, stopping account rotation, guest keepalive, and proxy probing.
	paused bool
	// guestEnabled controls whether guest sessions may start or relaunch.
	guestEnabled bool
	// pausedCooldowns snapshots unexpired runtime cooldowns per account while paused and restores them on Resume.
	pausedCooldowns map[string][]balancer.Cooldown
	// onCredentialsUpdated runs after background cookie rotation persists updated credentials.
	onCredentialsUpdated func(accountID string)
	// onSessionExpired runs when an account transitions to auth_required due to expired session credentials.
	onSessionExpired func(accountID string, err error)
	// resident manages resident BotGuard workers (in-process SpiderMonkey WAA or headless Chrome).
	resident *resident.Manager
}

func buildResidentManagerOptions(settings Settings) resident.ManagerOptions {
	mode := resident.NormalizeWorkerMode(settings.ResidentWorker, settings.ResidentBrowser, resident.WorkerModeOff)
	cacheDir := ""
	if strings.TrimSpace(settings.DataDir) != "" {
		cacheDir = filepath.Join(strings.TrimSpace(settings.DataDir), "waa-cache")
	}
	return resident.ManagerOptions{
		Mode:                   mode,
		WarmWorkers:            settings.WarmWorkers,
		MaxActiveWorkers:       settings.MaxActiveWorkers,
		WarmStartupConcurrency: settings.WarmStartupConcurrency,
		WAAShards:              settings.WAAShards,
		CacheDir:               cacheDir,
		ChromePath:             strings.TrimSpace(settings.ChromePath),
	}
}

// initsPerExit caps concurrent account initializations sharing the same egress.
const initsPerExit = 2

// SetOnCredentialsUpdated registers a callback invoked after background cookie rotation succeeds.
func (m *Manager) SetOnCredentialsUpdated(fn func(accountID string)) {
	m.mu.Lock()
	m.onCredentialsUpdated = fn
	m.mu.Unlock()
}

// SetOnSessionExpired registers a callback invoked when an account's session expires and requires re-login.
func (m *Manager) SetOnSessionExpired(fn func(accountID string, err error)) {
	m.mu.Lock()
	m.onSessionExpired = fn
	m.mu.Unlock()
}

func (m *Manager) notifyCredentialsUpdated(accountID string) {
	m.mu.Lock()
	fn := m.onCredentialsUpdated
	m.mu.Unlock()
	if fn != nil {
		go fn(accountID)
	}
}

func (m *Manager) notifySessionExpired(accountID string, err error) {
	m.mu.Lock()
	fn := m.onSessionExpired
	m.mu.Unlock()
	if fn != nil {
		go fn(accountID, err)
	}
}

type managed struct {
	account   auth.LoadedAccount
	cancel    context.CancelFunc
	done      chan struct{}
	firstDone chan struct{}
}

// operate acquires the per-account operation lock and returns its release function.
func (m *Manager) operate(accountID string) func() {
	lock, _ := m.operations.LoadOrStore(accountID, &sync.Mutex{})
	mutex := lock.(*sync.Mutex)
	mutex.Lock()
	return mutex.Unlock
}

// New creates an account manager that stops all accounts when ctx is cancelled.
func New(ctx context.Context, pool *balancer.AccountPool, settings Settings) *Manager {
	manager := &Manager{
		ctx: ctx, pool: pool, settings: settings, accounts: make(map[string]*managed),
		proxies: proxypool.New(config.SplitList(settings.Proxy)), proxyCheck: make(chan struct{}, 1),
		guestEnabled: settings.GuestEnabled,
		resident:     resident.NewManager(ctx, buildResidentManagerOptions(settings)),
	}
	pool.OnTransportError(manager.requestProxyCheck)
	pool.OnCaptcha(manager.handleCaptcha)
	return manager
}

// SetGuestEnabled updates whether guest sessions are allowed to run.
func (m *Manager) SetGuestEnabled(enabled bool) {
	m.mu.Lock()
	m.guestEnabled = enabled
	m.settings.GuestEnabled = enabled
	m.mu.Unlock()
}

func (m *Manager) isPaused() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.paused
}

func (m *Manager) isGuestEnabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.guestEnabled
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

// ResidentStatus returns the resident worker pool state and per-account warm status.
func (m *Manager) ResidentStatus() resident.PoolStatus {
	if m == nil || m.resident == nil {
		return resident.PoolStatus{Accounts: []resident.AccountStatus{}}
	}
	return m.resident.Status()
}

// Start registers and starts all accounts and the guest session, returning after initial initialization finishes for all; when paused before Start, accounts are registered without launching background workers.
func (m *Manager) Start(accounts []auth.LoadedAccount) {
	for _, account := range accounts {
		m.proxies.SetFixed(account.ID, fixedProxy(account))
	}
	var wait sync.WaitGroup
	for _, account := range accounts {
		wait.Add(1)
		m.launch(account, nil, nil, wait.Done)
	}
	if m.isGuestEnabled() && !m.isPaused() {
		wait.Add(1)
		m.launchGuest(nil, wait.Done)
	}
	wait.Wait()
	m.startProxyWatcher()
}

func (m *Manager) startProxyWatcher() {
	m.mu.Lock()
	if m.paused || m.proxyCancel != nil || m.ctx.Err() != nil {
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(m.ctx)
	done := make(chan struct{})
	m.proxyCancel = cancel
	m.proxyDone = done
	m.mu.Unlock()
	go func() {
		defer close(done)
		m.watchProxies(ctx)
	}()
}

func (m *Manager) stopProxyWatcher() {
	m.mu.Lock()
	cancel := m.proxyCancel
	done := m.proxyDone
	m.proxyCancel = nil
	m.proxyDone = nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// Pause stops all background account workers, guest keepalive, and proxy probing, releasing idle connections and snapshotting unexpired cooldowns.
func (m *Manager) Pause() {
	cooldowns := m.pool.Cooldowns()
	m.mu.Lock()
	if m.paused {
		m.mu.Unlock()
		return
	}
	m.paused = true
	if len(cooldowns) > 0 {
		byAccount := make(map[string][]balancer.Cooldown)
		for _, cd := range cooldowns {
			byAccount[cd.Account] = append(byAccount[cd.Account], cd)
		}
		m.pausedCooldowns = byAccount
	} else {
		m.pausedCooldowns = nil
	}
	ids := append([]string(nil), m.order...)
	m.mu.Unlock()

	m.stopProxyWatcher()

	m.guestMu.Lock()
	m.mu.Lock()
	guest := m.guest
	m.guest = nil
	m.mu.Unlock()
	if guest != nil && guest.cancel != nil {
		guest.cancel()
		<-guest.done
	}
	if client := m.pool.Client(gemini.GuestID); client != nil {
		client.CloseIdleConnections()
	}
	m.pool.Remove(gemini.GuestID)
	m.proxies.Release(gemini.GuestID)
	m.guestMu.Unlock()

	for _, id := range ids {
		unlock := m.operate(id)
		_, _ = m.stop(id)
		if client := m.pool.Client(id); client != nil {
			client.SetResident(nil)
			client.CloseIdleConnections()
		}
		unlock()
	}
	if m.resident != nil {
		m.resident.StopAll()
	}
}

func (m *Manager) takePausedCooldowns(accountID string) []balancer.Cooldown {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.pausedCooldowns) == 0 {
		return nil
	}
	saved := m.pausedCooldowns[accountID]
	delete(m.pausedCooldowns, accountID)
	if len(saved) == 0 {
		return nil
	}
	now := time.Now()
	active := make([]balancer.Cooldown, 0, len(saved))
	for _, cd := range saved {
		if now.Before(cd.Until) {
			active = append(active, cd)
		}
	}
	return active
}

// Resume restarts paused account workers, guest keepalive, and proxy probing, preserving unexpired runtime cooldowns.
func (m *Manager) Resume(guestEnabled bool) {
	m.mu.Lock()
	m.guestEnabled = guestEnabled
	m.settings.GuestEnabled = guestEnabled
	if !m.paused {
		m.mu.Unlock()
		return
	}
	m.paused = false
	ids := append([]string(nil), m.order...)
	m.mu.Unlock()

	for _, id := range ids {
		unlock := m.operate(id)
		m.mu.Lock()
		entry := m.accounts[id]
		pausedNow := m.paused
		hasWorker := entry != nil && entry.cancel != nil
		m.mu.Unlock()
		if !pausedNow && entry != nil && !entry.account.Disabled && !hasWorker && m.ctx.Err() == nil {
			m.launch(entry.account, nil, nil, func() {})
		}
		unlock()
	}
	m.mu.Lock()
	leftover := m.pausedCooldowns
	m.pausedCooldowns = nil
	m.mu.Unlock()
	if len(leftover) > 0 {
		now := time.Now()
		var rest []balancer.Cooldown
		for _, cds := range leftover {
			for _, cd := range cds {
				if now.Before(cd.Until) {
					rest = append(rest, cd)
				}
			}
		}
		if len(rest) > 0 {
			m.pool.RestoreCooldowns(rest)
		}
	}
	if guestEnabled && m.ctx.Err() == nil {
		m.guestMu.Lock()
		m.mu.Lock()
		hasGuest := m.guest != nil
		pausedNow := m.paused
		m.mu.Unlock()
		if !hasGuest && !pausedNow {
			m.launchGuest(nil, func() {})
		}
		m.guestMu.Unlock()
	}
	m.startProxyWatcher()
}

// Close stops all account, guest, and proxy watcher goroutines and closes idle connections and background telemetry on all pooled clients.
func (m *Manager) Close() {
	m.mu.Lock()
	m.paused = true
	m.mu.Unlock()
	m.stopProxyWatcher()

	m.guestMu.Lock()
	m.mu.Lock()
	guest := m.guest
	m.guest = nil
	ids := append([]string(nil), m.order...)
	m.mu.Unlock()
	if guest != nil && guest.cancel != nil {
		guest.cancel()
		<-guest.done
	}
	if client := m.pool.Client(gemini.GuestID); client != nil {
		client.CloseIdleConnections()
	}
	m.guestMu.Unlock()

	closed := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		unlock := m.operate(id)
		_, _ = m.stop(id)
		if client := m.pool.Client(id); client != nil {
			client.CloseIdleConnections()
		}
		closed[id] = struct{}{}
		unlock()
	}
	for _, acc := range m.pool.Status().Accounts {
		if _, ok := closed[acc.AccountID]; ok {
			continue
		}
		if client := m.pool.Client(acc.AccountID); client != nil {
			client.SetResident(nil)
			client.CloseIdleConnections()
		}
	}
	if m.resident != nil {
		m.resident.Close()
	}
}

// guestReloadInterval is how often the guest session reloads the home page and model catalog, matching the default account rotation interval.
const guestReloadInterval = 10 * time.Minute

// chromeWaitInterval is the polling interval when waiting for local Chrome to update rejected renewal material.
var chromeWaitInterval = guestReloadInterval

// launchGuest creates the guest client and starts its lifecycle, calling firstDone after initial init; if previous is non-nil, it stays active until the new client finishes initial init.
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
		logging.Error(gemini.GuestID, "failed to create guest session", "error", err)
		firstDone()
		return
	}
	if previous == nil {
		oldClient := m.pool.Client(gemini.GuestID)
		m.pool.SetClient(gemini.GuestID, client)
		if oldClient != nil && oldClient != client {
			oldClient.CloseIdleConnections()
		}
	}
	m.mu.Lock()
	if m.paused || !m.guestEnabled || m.ctx.Err() != nil {
		m.mu.Unlock()
		client.CloseIdleConnections()
		m.handover(gemini.GuestID, nil, previous)
		firstDone()
		return
	}
	ctx, cancel := context.WithCancel(m.ctx)
	entry := &managed{cancel: cancel, done: make(chan struct{})}
	m.guest = entry
	m.mu.Unlock()
	go func() {
		defer close(entry.done)
		m.runGuest(ctx, proxy, client, previous, firstDone)
	}()
}

// withAccountProxyHint attaches host-proxy troubleshooting guidance when a loopback proxy fails with a connection or timeout error inside a container.
func withAccountProxyHint(proxyURL string, err error) error {
	if errors.Is(err, gemini.ErrTransport) || errors.Is(err, context.DeadlineExceeded) {
		return proxypool.WithLoopbackHint(proxyURL, err)
	}
	return err
}

// runGuest initializes the guest session until ready and then periodically reloads the home page and model catalog, keeping prior parameters on reload failure; swaps out previous after initial init.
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
			logging.Info(gemini.GuestID, "guest session ready", "models", len(client.Models()), "duration", time.Since(started))
			break
		}
		err = withAccountProxyHint(proxy, err)
		retry := retryInterval(settings.RetryInterval, err)
		if m.pool.MarkFailed(gemini.GuestID, err) {
			logging.Warn(gemini.GuestID, "guest session init failed", "duration", time.Since(started), "next_retry", retry, "error", err)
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

// StopGuest stops and removes the guest session from the account and proxy pools.
func (m *Manager) StopGuest() {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	m.mu.Lock()
	m.guestEnabled = false
	m.settings.GuestEnabled = false
	entry := m.guest
	m.guest = nil
	m.mu.Unlock()
	if entry != nil {
		entry.cancel()
		<-entry.done
	}
	if client := m.pool.Client(gemini.GuestID); client != nil {
		client.CloseIdleConnections()
	}
	m.pool.Remove(gemini.GuestID)
	m.proxies.Release(gemini.GuestID)
}

// RelaunchGuest recreates and starts the guest session.
func (m *Manager) RelaunchGuest() {
	m.SetGuestEnabled(true)
	if m.isPaused() {
		return
	}
	m.relaunchGuest()
}

// Add registers and starts a newly imported account, returning once its initial initialization finishes.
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

// WaitFirstInit waits for the account's initial initialization to finish if it is still in progress.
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

// handover switches the pool to client during a replacement launch, stops previous, and closes the old client's idle connections; no-op when previous is nil.
func (m *Manager) handover(accountID string, client *gemini.Client, previous *managed) {
	if previous == nil {
		return
	}
	oldClient := m.pool.Client(accountID)
	if client != nil {
		m.pool.SetClient(accountID, client)
	}
	if previous.cancel != nil {
		previous.cancel()
		<-previous.done
	}
	if oldClient != nil && oldClient != client {
		oldClient.CloseIdleConnections()
	}
}

// chromeVersionFor returns the Chrome major version an account should use, overridden in tests to simulate version rollover.
var chromeVersionFor = gemini.ChromeVersion

func (m *Manager) targetChromeVersion(accountID string) int {
	if gemini.NormalizeClientProfile(m.Settings().ClientProfile) == gemini.ClientProfileDesktop {
		return gemini.DesktopChromiumMajor()
	}
	return chromeVersionFor(accountID)
}

// launch creates an account client and starts its lifecycle, calling firstDone after initial init or when disabled; accounts with an auth file use its current cookies, renewal material, and settings; if previous is non-nil, it continues serving until the new client finishes initial init.
func (m *Manager) launch(account auth.LoadedAccount, previous *managed, firstDoneCh chan struct{}, firstDone func()) {
	if account.File != nil {
		account = account.File.Account()
	}
	settings := m.Settings()
	account.Source.ClientProfile = settings.ClientProfile
	account.Source.Chrome = m.targetChromeVersion(account.ID)
	account, entry := m.register(account, previous, firstDoneCh, &firstDone)
	if account.Disabled || m.isPaused() {
		m.handover(account.ID, nil, previous)
		firstDone()
		return
	}

	account.Source.Concurrency = settings.Concurrency
	client, err := gemini.NewClient(account.Source, account.ProxyURL, settings.SaveHistory)
	if err != nil {
		m.handover(account.ID, nil, previous)
		m.pool.MarkFailed(account.ID, err)
		logging.Error(account.ID, "failed to create account client", "error", err)
		firstDone()
		return
	}
	if previous == nil {
		oldClient := m.pool.Client(account.ID)
		m.pool.SetClient(account.ID, client)
		if oldClient != nil && oldClient != client {
			oldClient.CloseIdleConnections()
		}
	}
	if saved := m.takePausedCooldowns(account.ID); len(saved) > 0 {
		m.pool.RestoreCooldowns(saved)
	}
	if !m.start(entry, func(ctx context.Context) {
		m.run(ctx, account, client, previous, firstDone)
	}) {
		client.CloseIdleConnections()
		m.handover(account.ID, nil, previous)
		firstDone()
	}
}

// register assigns a proxy for account, registers or updates it in the pool, and records its entry in m.accounts.
func (m *Manager) register(account auth.LoadedAccount, previous *managed, firstDoneCh chan struct{}, firstDone *func()) (auth.LoadedAccount, *managed) {
	proxy, source := m.accountProxy(account)
	account.ProxyURL = proxy
	info := balancer.AccountInfo{Source: "cookie", Profile: account.Profile, Proxy: proxy, ProxySource: source}
	switch {
	case account.OAuth != nil:
		info.Source = "chrome"
	case strings.EqualFold(account.Browser, chromeauth.BrowserSourceCamoufox):
		info.Source = chromeauth.BrowserSourceCamoufox
	case strings.EqualFold(account.Browser, chromeauth.BrowserSourceChromeIncognito):
		info.Source = chromeauth.BrowserSourceChromeIncognito
	}
	if account.File != nil {
		info.Path = account.File.Path()
	}
	if previous == nil {
		m.pool.Register(account.ID, info, account.Disabled)
	} else {
		m.pool.SetInfo(account.ID, info)
	}
	if firstDoneCh == nil {
		firstDoneCh = make(chan struct{})
		orig := *firstDone
		var once sync.Once
		*firstDone = func() {
			once.Do(func() { close(firstDoneCh) })
			if orig != nil {
				orig()
			}
		}
	}
	entry := &managed{account: account, firstDone: firstDoneCh}
	m.mu.Lock()
	if _, exists := m.accounts[account.ID]; !exists {
		m.order = append(m.order, account.ID)
	}
	m.accounts[account.ID] = entry
	m.mu.Unlock()
	return account, entry
}

// start launches run under m.ctx and stores cancel and done channels on entry; returns false when paused or cancelled.
func (m *Manager) start(entry *managed, run func(ctx context.Context)) bool {
	m.mu.Lock()
	if m.paused || m.ctx.Err() != nil {
		m.mu.Unlock()
		return false
	}
	ctx, cancel := context.WithCancel(m.ctx)
	entry.cancel, entry.done = cancel, make(chan struct{})
	m.mu.Unlock()
	go func() {
		defer close(entry.done)
		run(ctx)
	}()
	return true
}

// initSlot returns the initialization slot semaphore channel for egress proxy.
func (m *Manager) initSlot(proxy string) chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.initSlots == nil {
		m.initSlots = make(map[string]chan struct{})
	}
	slot := m.initSlots[proxy]
	if slot == nil {
		slot = make(chan struct{}, initsPerExit)
		m.initSlots[proxy] = slot
	}
	return slot
}

// networkRetryInterval caps the retry delay after connection failures or init timeouts.
const networkRetryInterval = 10 * time.Second

// retryInterval returns the retry delay after an init failure: capped at networkRetryInterval for transport/timeouts, CaptchaCooldown for captcha, or configured otherwise.
func retryInterval(configured time.Duration, err error) time.Duration {
	switch {
	case errors.Is(err, gemini.ErrTransport) || errors.Is(err, context.DeadlineExceeded):
		return min(configured, networkRetryInterval)
	case errors.Is(err, gemini.ErrCaptcha):
		return balancer.CaptchaCooldown
	}
	return configured
}

// run initializes the account until ready and then rotates cookies on the schedule returned by the rotation endpoint until ctx is cancelled; swaps out previous after initial init.
func (m *Manager) run(ctx context.Context, account auth.LoadedAccount, client *gemini.Client, previous *managed, firstDone func()) {
	first := sync.OnceFunc(firstDone)
	defer first()
	for {
		settings := m.Settings()
		started := time.Now()
		err := m.initialize(ctx, client, account.ProxyURL, settings.InitTimeout)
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
		if gemini.IsAuthenticationError(err) && account.OAuth == nil {
			retry = max(retry, time.Hour)
		}
		if m.pool.MarkFailed(account.ID, err) {
			logging.Error(account.ID, "account init failed", "duration", time.Since(started), "next_retry", retry, "error", err)
			if gemini.IsAuthenticationError(err) {
				m.notifySessionExpired(account.ID, err)
			}
		} else {
			logging.Debug(account.ID, "account init failed", "error", err)
		}
		first()
		if !sleep(ctx, retry) {
			return
		}
	}
	first()
	detachResident := m.attachResidentAsync(ctx, account, client)
	defer detachResident()
	m.runRotation(ctx, account, client)
}

// attachResidentAsync attaches a ready account to the resident worker pool (immediate lightweight handle + background warmup in WAA mode, async isolated tab in browser mode) and returns a cleanup detach callback.
func (m *Manager) attachResidentAsync(ctx context.Context, account auth.LoadedAccount, client *gemini.Client) func() {
	if m.resident == nil || !m.resident.Enabled() || client == nil {
		return func() {}
	}
	var (
		mu       sync.Mutex
		detached bool
		attached gemini.ResidentRuntime
	)
	profile := m.Settings().ClientProfile
	cfg := resident.AccountConfig{
		AccountID:     account.ID,
		ProxyURL:      account.ProxyURL,
		ClientProfile: profile,
		AuthUser:      account.Source.AuthUser,
		Cookies:       client.CookiesSnapshot,
		OnCookiesUpdated: func(cookies []gemini.Cookie) {
			if mergeErr := client.MergeCookies(cookies); mergeErr != nil {
				logging.Debug(account.ID, "failed to merge resident worker cookies", "error", mergeErr)
			}
		},
	}
	bind := func() {
		session, err := m.resident.Attach(ctx, cfg)
		mu.Lock()
		alreadyDetached := detached
		if !alreadyDetached && session != nil {
			attached = session
		}
		mu.Unlock()

		if alreadyDetached {
			if session != nil {
				m.resident.Detach(account.ID, session)
			}
			client.SetResident(nil)
			return
		}
		if session != nil {
			client.SetResident(session)
		}
		if err != nil && ctx.Err() == nil {
			logging.Warn(account.ID, "resident worker not ready yet; falling back to tokenless channel while recovering in background", "error", err)
		}
	}
	if m.resident.Mode() == resident.WorkerModeWAA {
		// WAA Attach is non-blocking (warmup runs in background), so bind the handle synchronously before any first request arrives.
		bind()
	} else {
		go bind()
	}

	return func() {
		mu.Lock()
		detached = true
		sess := attached
		attached = nil
		mu.Unlock()
		client.SetResident(nil)
		if sess != nil {
			m.resident.Detach(account.ID, sess)
		}
	}
}

// runRotation periodically rotates cookies after initial account readiness until ctx is cancelled or Chrome major version advances.
func (m *Manager) runRotation(ctx context.Context, account auth.LoadedAccount, client *gemini.Client) {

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
				logging.Info(account.ID, "account recovered", "duration", time.Since(started))
			} else {
				m.pool.ClearBackgroundError(account.ID)
			}
			logging.Debug(account.ID, "cookie rotation completed", "duration", time.Since(started), "next", next)
			m.notifyCredentialsUpdated(account.ID)
			if target := m.targetChromeVersion(account.ID); target != client.ChromeVersion() {
				logging.Info(account.ID, "Chrome version pool advanced; replacing account client", "old_version", client.ChromeVersion(), "new_version", target)
				go m.replaceClient(account.ID, client)
				return
			}
		case rotationTooSoon(err):
			logging.Debug(account.ID, "cookie rotation too soon", "next", next)
		case gemini.IsAuthenticationError(err):
			if account.OAuth == nil {
				next = max(next, time.Hour)
			}
			if m.pool.MarkFailed(account.ID, err) {
				logging.Warn(account.ID, "account session expired", "next_check", next, "error", err)
				m.notifySessionExpired(account.ID, err)
			}
		case errors.Is(err, gemini.ErrAccountRestricted):
			if m.pool.MarkFailed(account.ID, err) {
				logging.Warn(account.ID, "account unavailable", "next_check", next, "error", err)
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

// replaceClient replaces an account's client when its Chrome major version advances, letting the old client serve until the new one finishes initial init.
func (m *Manager) replaceClient(accountID string, previous *gemini.Client) {
	if m.ctx.Err() != nil {
		return
	}
	defer m.operate(accountID)()
	if m.ctx.Err() != nil {
		return
	}
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil || entry.account.Disabled || m.pool.Client(accountID) != previous {
		return
	}
	_ = m.await(func(firstDone func()) { m.launch(entry.account, entry, nil, firstDone) })
}

// rotationJitter is the maximum random stagger added to periodic rotations so accounts sharing an egress do not fire simultaneously.
const rotationJitter = 30 * time.Second

// rotationWait adds random jitter to long periodic rotation intervals while preserving short intervals and active device-bound refreshes.
func rotationWait(next time.Duration) time.Duration {
	if next < guestReloadInterval {
		return next
	}
	return next + rand.N(rotationJitter)
}

// waitCaptchaCooldown pauses background requests while an account is in a captcha cooldown, returning when it expires, is cleared, or ctx is cancelled.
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

// initialize acquires an initialization slot for egress proxy and runs client init/usage setup within timeout.
func (m *Manager) initialize(ctx context.Context, client *gemini.Client, proxy string, timeout time.Duration) error {
	slot := m.initSlot(proxy)
	select {
	case slot <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-slot }()
	return initialize(ctx, client, timeout)
}

// initialize fetches home page parameters, model catalog, preferences, and usage; accounts without usage data (e.g. Google Workspace) still become ready.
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

// rotationTooSoon reports whether a rotation error is a rate-limit 429 from rotating too frequently (excluding captcha challenges).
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
	fields = append(fields, "duration", duration)
	logging.Info(account.ID, "account ready", fields...)
}

// accountCatalog captures an account's tier and model IDs to detect changes during periodic reloads.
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
		logging.Warn(accountID, "account tier changed", "tier", before.tier+" → "+after.tier)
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

// missingFrom returns IDs present in ids that are absent from others.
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

// stop halts the account's lifecycle goroutine and waits for it to exit.
func (m *Manager) stop(accountID string) (*managed, error) {
	m.mu.Lock()
	entry := m.accounts[accountID]
	var cancel context.CancelFunc
	var done chan struct{}
	if entry != nil && entry.cancel != nil {
		cancel, done = entry.cancel, entry.done
		entry.cancel = nil
	}
	m.mu.Unlock()
	if entry == nil {
		return nil, fmt.Errorf("account %q does not exist", accountID)
	}
	if cancel != nil {
		cancel()
		<-done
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
		entry.account.File.Detach()
		path := entry.account.File.Path()
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("delete auth state %s: %w", path, err)
		}
		_ = os.Remove(filepath.Join(filepath.Dir(path), chromeauth.CamoufoxFingerprintFileName))
		_ = os.RemoveAll(filepath.Join(filepath.Dir(path), chromeauth.CamoufoxProfileDirName))
		_ = os.Remove(filepath.Dir(path))
	}
	logging.Info(accountID, "account removed")
	return nil
}

// SetEnabled enables or disables an account and persists the updated state.
func (m *Manager) SetEnabled(accountID string, enabled bool) error {
	defer m.operate(accountID)()
	entry, err := m.stop(accountID)
	if err != nil {
		return err
	}
	if entry.account.File != nil {
		if err := entry.account.File.SetDisabled(!enabled); err != nil {
			if !entry.account.Disabled {
				_ = m.restart(entry.account)
			}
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

// SetProxy updates the account's fixed proxy and reinitializes the account; empty assigns from the proxy pool, "direct" connects directly, and "pool:" resolves the pool entry ID to its raw URL.
func (m *Manager) SetProxy(accountID string, proxy string) error {
	resolved, err := m.ResolveProxy(proxy)
	if err != nil {
		return err
	}
	proxy = resolved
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
			if !entry.account.Disabled {
				_ = m.restart(entry.account)
			}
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
	account.Source.ClientProfile = settings.ClientProfile
	account.Source.Chrome = m.targetChromeVersion(account.ID)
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
	if err := m.initialize(ctx, client, proxy, settings.InitTimeout); err != nil {
		client.CloseIdleConnections()
		return nil, withAccountProxyHint(proxy, err)
	}
	return client, nil
}

// Verify reinitializes an account and returns the outcome.
func (m *Manager) Verify(accountID string) error {
	defer m.operate(accountID)()
	if m.isPaused() {
		return fmt.Errorf("service is paused; cannot verify account %q", accountID)
	}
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
			if strings.TrimSpace(account.LastError) != "" {
				return errors.New(account.LastError)
			}
			return fmt.Errorf("account %q is not ready (state: %s)", accountID, account.State)
		}
	}
	return nil
}

// SetSettings updates account settings and concurrently replaces clients for affected accounts while letting old clients serve until initial init completes: proxy pool changes affect accounts/guest whose assigned proxy changed, and SaveHistory/Concurrency changes affect all.
func (m *Manager) SetSettings(settings Settings) {
	m.mu.Lock()
	previous := m.settings
	m.settings = settings
	m.guestEnabled = settings.GuestEnabled
	paused := m.paused
	ids := append([]string(nil), m.order...)
	m.mu.Unlock()
	if previous.Proxy != settings.Proxy {
		m.proxies.SetProxies(config.SplitList(settings.Proxy))
		if !paused {
			m.requestProxyCheck()
		}
	}
	prevResOpts := buildResidentManagerOptions(previous)
	nextResOpts := buildResidentManagerOptions(settings)
	residentChanged := prevResOpts != nextResOpts
	residentReattach := prevResOpts.Mode != nextResOpts.Mode || (nextResOpts.Mode == resident.WorkerModeBrowser && prevResOpts.ChromePath != nextResOpts.ChromePath)
	if m.resident != nil && residentChanged {
		if residentReattach || nextResOpts.Mode == resident.WorkerModeOff {
			for _, id := range ids {
				if client := m.pool.Client(id); client != nil {
					client.SetResident(nil)
				}
			}
		}
		m.resident.Configure(nextResOpts)
	}
	if paused {
		return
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
			if entry == nil || entry.account.Disabled || m.isPaused() {
				return
			}
			account := entry.account
			proxyChanged := usesGlobalProxy(account) && m.proxies.Assign(id) != account.ProxyURL
			profileChanged := gemini.NormalizeClientProfile(previous.ClientProfile) != gemini.NormalizeClientProfile(settings.ClientProfile)
			if proxyChanged || profileChanged || (residentReattach && nextResOpts.Mode != resident.WorkerModeOff) || previous.SaveHistory != settings.SaveHistory || previous.Concurrency != settings.Concurrency {
				_ = m.await(func(firstDone func()) { m.launch(account, entry, nil, firstDone) })
			}
		}()
	}
	if settings.GuestEnabled && (previous.Proxy != settings.Proxy || previous.Concurrency != settings.Concurrency) {
		wait.Add(1)
		go func() {
			defer wait.Done()
			m.relaunchGuest()
		}()
	}
	wait.Wait()
}

// usesGlobalProxy reports whether the account has no fixed proxy and uses the proxy pool.
func usesGlobalProxy(account auth.LoadedAccount) bool {
	return fixedProxy(account) == ""
}

// restart relaunches the account with a fresh client and waits for initial init to finish.
func (m *Manager) restart(account auth.LoadedAccount) error {
	return m.await(func(firstDone func()) { m.launch(account, nil, nil, firstDone) })
}

// await invokes launch and waits for initial init to complete or the manager context to cancel.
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

// ImportCookie imports an account from a Cookie header, browser-exported JSON, or Netscape cookies.txt and starts it.
func (m *Manager) ImportCookie(ctx context.Context, cookies string, id string, proxy string, authUser int) (string, error) {
	resolvedProxy, err := m.ResolveProxy(proxy)
	if err != nil {
		return "", err
	}
	path, _, err := chromeauth.ImportCookies(ctx, chromeauth.CookieImportOptions{Cookies: cookies, ID: id, Output: m.Settings().AuthDir, Proxy: resolvedProxy, RequestProxy: m.importProxy(), AuthUser: authUser})
	if err != nil {
		return "", err
	}
	return m.addFile(path)
}

// ImportState validates uploaded auth state, writes it to the auth dir, and adds or updates the account.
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
	unlock := m.operate(state.Metadata.ID)
	m.mu.Lock()
	existing := m.accounts[state.Metadata.ID]
	m.mu.Unlock()
	if err := file.Write(); err != nil {
		unlock()
		return "", err
	}
	if existing != nil && existing.account.File != nil {
		existing.account.File.Detach()
	}
	unlock()
	return m.addFile(file.Path())
}

// addFile loads an auth state file, replacing the client if the account already exists (letting the old client serve until initial init finishes) or adding a new account otherwise.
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
		if previous != nil && previous.account.File != nil && previous.account.File != account.File {
			previous.account.File.Detach()
		}
		logging.Info(account.ID, "account credentials updated")
		return account.ID, m.await(func(firstDone func()) { m.launch(account, previous, nil, firstDone) })
	}
	logging.Info(account.ID, "account imported")
	return account.ID, m.Add(account)
}

// SetPairingRenewal updates and persists the account's remote pairing renewal credential digest.
func (m *Manager) SetPairingRenewal(accountID string, digest string) error {
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil {
		return fmt.Errorf("account %q does not exist", accountID)
	}
	return entry.account.File.SetPairingRenewal(digest)
}

// PairingRenewal returns the account's saved remote pairing renewal digest, or empty if missing or unconfigured.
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
