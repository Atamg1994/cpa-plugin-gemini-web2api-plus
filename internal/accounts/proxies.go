package accounts

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
)

// proxyCheckInterval is the periodic interval for probing the proxy pool.
const proxyCheckInterval = 5 * time.Minute

// accountProxy returns the proxy URL and source used by an account: fixed proxy takes precedence, "direct" connects directly, otherwise assigned from the pool.
func (m *Manager) accountProxy(account auth.LoadedAccount) (string, string) {
	switch fixed := fixedProxy(account); fixed {
	case "":
		m.proxies.SetFixed(account.ID, "")
		return m.poolProxy(account.ID)
	case proxypool.Direct:
		m.proxies.Release(account.ID)
		return "", "direct"
	default:
		m.proxies.SetFixed(account.ID, fixed)
		return fixed, "fixed"
	}
}

// poolProxy returns a pool-assigned proxy and source for id, falling back to the system proxy when the pool is empty.
func (m *Manager) poolProxy(id string) (string, string) {
	if m.proxies.Empty() {
		return proxypool.System(), "system"
	}
	return m.proxies.Assign(id), "pool"
}

// fixedProxy returns the fixed proxy configured in the account's auth state.
func fixedProxy(account auth.LoadedAccount) string {
	if account.File == nil {
		return ""
	}
	return strings.TrimSpace(account.File.Metadata().Proxy)
}

// importProxy returns the proxy used for import validation requests when no account proxy is specified.
func (m *Manager) importProxy() string {
	return m.proxies.Pick()
}

// requestProxyCheck requests an immediate proxy pool check, coalescing if one is already pending.
func (m *Manager) requestProxyCheck() {
	select {
	case m.proxyCheck <- struct{}{}:
	default:
	}
}

// watchProxies probes the proxy pool on startup and then periodically or on demand until the manager stops or pauses.
func (m *Manager) watchProxies(ctx context.Context) {
	ticker := time.NewTicker(proxyCheckInterval)
	defer ticker.Stop()
	for {
		m.CheckProxies(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-m.proxyCheck:
		}
	}
}

// CheckProxies probes all pool proxies not in captcha block, rebinds accounts and guest off unhealthy proxies, and blocks/cools down proxies that hit a captcha during probing.
func (m *Manager) CheckProxies(ctx context.Context) []proxypool.Status {
	var blocked []string
	var mu sync.Mutex
	moved := m.proxies.Check(ctx, func(probeCtx context.Context, proxyURL string) (time.Duration, error) {
		latency, err := gemini.ProbeProxy(probeCtx, proxyURL)
		m.handleProbeCaptcha(proxyURL, err, func(url string) {
			mu.Lock()
			blocked = append(blocked, url)
			mu.Unlock()
		})
		return latency, err
	})
	statuses := m.proxies.Status()
	m.applyProxyCheckEffects(statuses, moved, blocked)
	return statuses
}

// CheckProxy probes a single proxy in the pool and resolves its exit IP, rebinding affected accounts if unhealthy or captcha-blocked, and returns its status, all statuses, and whether it was in the pool.
func (m *Manager) CheckProxy(ctx context.Context, target string) (proxypool.Status, []proxypool.Status, bool) {
	var blocked []string
	status, moved, ok := m.proxies.CheckOne(ctx, target, func(probeCtx context.Context, proxyURL string) (time.Duration, string, error) {
		latency, exitIP, err := gemini.ProbeProxyWithIP(probeCtx, proxyURL)
		m.handleProbeCaptcha(proxyURL, err, func(url string) {
			blocked = append(blocked, url)
		})
		return latency, exitIP, err
	})
	if !ok {
		return proxypool.Status{}, nil, false
	}
	m.applyProxyCheckEffects([]proxypool.Status{status}, moved, blocked)
	return status, m.proxies.Status(), true
}

// handleProbeCaptcha disables a proxy and records its egress for cooldown when a proxy probe encounters a captcha challenge.
func (m *Manager) handleProbeCaptcha(proxyURL string, err error, record func(string)) {
	if !errors.Is(err, gemini.ErrCaptcha) {
		return
	}
	until := time.Now().Add(balancer.CaptchaCooldown)
	m.proxies.Block(proxyURL, until)
	logging.Warn(logging.SourceService, "proxy probe hit captcha challenge; temporarily disabled", "egress", proxypool.Redact(proxyURL), "until", until)
	record(proxyURL)
}

// applyProxyCheckEffects logs unhealthy proxies, rebinds affected accounts, and cools down captcha-blocked egresses.
func (m *Manager) applyProxyCheckEffects(statuses []proxypool.Status, moved []string, blocked []string) {
	for _, status := range statuses {
		if !status.Healthy {
			logging.Warn(logging.SourceService, "proxy unavailable", "proxy", status.URL, "reason", status.Error)
		}
	}
	m.moveAccounts(moved)
	for _, proxyURL := range blocked {
		m.pool.CoolExit(proxyURL, time.Now().Add(balancer.CaptchaCooldown), "")
	}
}

// moveAccounts concurrently rebinds pool proxies for accounts and guest, reinitializing those whose proxy changed.
func (m *Manager) moveAccounts(ids []string) {
	if m.isPaused() {
		return
	}
	var wait sync.WaitGroup
	for _, id := range ids {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if id == gemini.GuestID {
				if m.isGuestEnabled() && !m.isPaused() {
					m.relaunchGuest()
				}
				return
			}
			m.rebind(id)
		}()
	}
	wait.Wait()
}

// probeExit opens the official home page via proxy on a new connection and returns latency, returning gemini.ErrCaptcha when challenged.
var probeExit = gemini.ProbeProxy

// handleCaptcha disables an account's egress for balancer.CaptchaCooldown after a captcha challenge: for proxied egresses it first probes with a fresh connection and releases other accounts on that egress if the probe succeeds (e.g., rotating proxies); otherwise, if pooled and healthy alternatives exist, affected accounts/guest move to other proxies and remaining accounts cool down until the same deadline.
func (m *Manager) handleCaptcha(accountID string, proxy string, pooled bool) {
	if proxy != "" {
		if _, err := probeExit(m.ctx, proxy); err == nil {
			m.pool.ReleaseExit(proxy, accountID)
			logging.Warn(accountID, "account hit captcha challenge, but a fresh probe through the same proxy succeeded; cooling only this account", "egress", proxypool.Redact(proxy))
			return
		}
	}
	until := time.Now().Add(balancer.CaptchaCooldown)
	logging.Warn(accountID, "egress hit captcha challenge; temporarily disabled", "egress", cmp.Or(proxypool.Redact(proxy), "direct"), "until", until)
	if pooled {
		if moved := m.proxies.Block(proxy, until); len(moved) > 0 {
			m.moveAccounts(moved)
		}
	}
	m.pool.CoolExit(proxy, until, accountID)
}

// ProxyStatus returns the status of every proxy in the pool.
func (m *Manager) ProxyStatus() []proxypool.Status {
	return m.proxies.Status()
}

// ResolveProxy resolves a pool entry ID to its raw proxy URL, returning non-pool values unchanged.
func (m *Manager) ResolveProxy(value string) (string, error) {
	value = strings.TrimSpace(value)
	if !strings.HasPrefix(value, proxypool.IDPrefix) {
		return value, nil
	}
	resolved, ok := m.proxies.Resolve(value)
	if !ok {
		return "", errors.New("proxy is not in the proxy pool")
	}
	return resolved, nil
}

// PoolProxyID returns the pool entry ID matching rawURL, or empty string if not in the pool.
func (m *Manager) PoolProxyID(rawURL string) string {
	return m.proxies.IDFor(rawURL)
}

// rebind reassigns a pool-bound account and reinitializes it if its assigned proxy changed.
func (m *Manager) rebind(accountID string) {
	defer m.operate(accountID)()
	m.mu.Lock()
	entry := m.accounts[accountID]
	paused := m.paused
	m.mu.Unlock()
	if paused || entry == nil || entry.account.Disabled || !usesGlobalProxy(entry.account) {
		return
	}
	previous := entry.account.ProxyURL
	if m.proxies.Assign(accountID) == previous {
		return
	}
	stopped, err := m.stop(accountID)
	if err != nil {
		return
	}
	stopped.account.ProxyURL, _ = m.accountProxy(stopped.account)
	logging.Info(accountID, "account proxy switched", "previous_proxy", cmp.Or(proxypool.Redact(previous), "direct"), "new_proxy", cmp.Or(proxypool.Redact(stopped.account.ProxyURL), "direct"))
	_ = m.restart(stopped.account)
}

// relaunchGuest replaces the guest client with a newly assigned proxy and current settings while letting the previous client serve until initial init completes.
func (m *Manager) relaunchGuest() {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	m.mu.Lock()
	if !m.guestEnabled || m.paused {
		m.mu.Unlock()
		return
	}
	previous := m.guest
	m.mu.Unlock()
	_ = m.await(func(firstDone func()) { m.launchGuest(previous, firstDone) })
}
