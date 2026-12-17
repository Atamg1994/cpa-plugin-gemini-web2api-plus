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

// proxyCheckInterval is the interval for periodic proxy pool checks.
const proxyCheckInterval = 5 * time.Minute

// accountProxy returns the proxy actually used by an account and its source: fixed proxy takes precedence, "direct" means direct connection, otherwise assigned from the proxy pool.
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

// poolProxy returns the proxy assigned by the pool for id and its source, or the system proxy if the pool is empty.
func (m *Manager) poolProxy(id string) (string, string) {
	if m.proxies.Empty() {
		return proxypool.System(), "system"
	}
	return m.proxies.Assign(id), "pool"
}

// fixedProxy returns the fixed proxy from the account state.
func fixedProxy(account auth.LoadedAccount) string {
	if account.File == nil {
		return ""
	}
	return strings.TrimSpace(account.File.Metadata().Proxy)
}

// importProxy returns the proxy used for import requests when no account proxy is specified.
func (m *Manager) importProxy() string {
	return m.proxies.Pick()
}

// requestProxyCheck requests an immediate proxy pool check; ignored if a check is already pending.
func (m *Manager) requestProxyCheck() {
	select {
	case m.proxyCheck <- struct{}{}:
	default:
	}
}

// watchProxies checks the proxy pool immediately on startup, then checks on interval or on request until the service stops.
func (m *Manager) watchProxies() {
	ticker := time.NewTicker(proxyCheckInterval)
	defer ticker.Stop()
	for {
		m.CheckProxies(m.ctx)
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
		case <-m.proxyCheck:
		}
	}
}

// CheckProxies checks proxies in the pool not currently in a captcha block period, reassigns accounts and the guest session bound to unavailable proxies to healthy ones and reinitializes them, and returns the post-check status; if probing hits a captcha block, the proxy is blocked and accounts still using that exit are put on cooldown.
func (m *Manager) CheckProxies(ctx context.Context) []proxypool.Status {
	var blocked []string
	var mu sync.Mutex
	moved := m.proxies.Check(ctx, func(probeCtx context.Context, proxyURL string) (time.Duration, error) {
		latency, err := gemini.ProbeProxy(probeCtx, proxyURL)
		if errors.Is(err, gemini.ErrCaptcha) {
			until := time.Now().Add(balancer.CaptchaCooldown)
			m.proxies.Block(proxyURL, until)
			logging.Warn(logging.SourceService, "proxy probe blocked by captcha, suspending proxy", "exit", proxypool.Redact(proxyURL), "resumeAt", until)
			mu.Lock()
			blocked = append(blocked, proxyURL)
			mu.Unlock()
		}
		return latency, err
	})
	for _, status := range m.proxies.Status() {
		if !status.Healthy {
			logging.Warn(logging.SourceService, "proxy unavailable", "proxy", status.URL, "reason", status.Error)
		}
	}
	m.moveAccounts(moved)
	for _, proxyURL := range blocked {
		m.pool.CoolExit(proxyURL, time.Now().Add(balancer.CaptchaCooldown))
	}
	return m.proxies.Status()
}

// moveAccounts concurrently reassigns proxies from the pool for accounts and the guest session, reinitializing any whose proxy changed.
func (m *Manager) moveAccounts(ids []string) {
	var wait sync.WaitGroup
	for _, id := range ids {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if id == gemini.GuestID {
				m.relaunchGuest()
				return
			}
			m.rebind(id)
		}()
	}
	wait.Wait()
}

// handleCaptcha suspends an account's exit for balancer.CaptchaCooldown after a captcha block: if the exit is from the pool and other healthy proxies exist, bound accounts and the guest session switch to another proxy, while accounts still using that exit cool down until the same time.
func (m *Manager) handleCaptcha(accountID string, proxy string, pooled bool) {
	until := time.Now().Add(balancer.CaptchaCooldown)
	logging.Warn(accountID, "exit blocked by captcha, suspending", "exit", cmp.Or(proxypool.Redact(proxy), "direct"), "resumeAt", until)
	if pooled {
		if moved := m.proxies.Block(proxy, until); len(moved) > 0 {
			m.moveAccounts(moved)
		}
	}
	m.pool.CoolExit(proxy, until)
}

// ProxyStatus returns the status of each proxy in the pool.
func (m *Manager) ProxyStatus() []proxypool.Status {
	return m.proxies.Status()
}

// rebind reassigns a proxy from the pool for an account using pooled proxies, reinitializing if the proxy changed.
func (m *Manager) rebind(accountID string) {
	defer m.operate(accountID)()
	m.mu.Lock()
	entry := m.accounts[accountID]
	m.mu.Unlock()
	if entry == nil || entry.account.Disabled || !usesGlobalProxy(entry.account) {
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
	logging.Info(accountID, "account proxy switched", "from", cmp.Or(proxypool.Redact(previous), "direct"), "to", cmp.Or(proxypool.Redact(stopped.account.ProxyURL), "direct"))
	_ = m.restart(stopped.account)
}

// relaunchGuest replaces the guest client with the reassigned proxy and current settings and waits for its first init round to finish while the previous guest client continues serving requests.
func (m *Manager) relaunchGuest() {
	m.guestMu.Lock()
	defer m.guestMu.Unlock()
	m.mu.Lock()
	previous := m.guest
	m.mu.Unlock()
	_ = m.await(func(firstDone func()) { m.launchGuest(previous, firstDone) })
}
