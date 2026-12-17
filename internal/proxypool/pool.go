package proxypool

import (
	"context"
	"net/url"
	"sort"
	"sync"
	"time"
)

// Direct is the fixed-proxy setting value indicating a direct connection.
const Direct = "direct"

// checkTimeout is the maximum duration for checking a single proxy.
const checkTimeout = 20 * time.Second

// Pool is a shared proxy pool for accounts without a fixed proxy: each account binds to one proxy, failing over to the least-loaded healthy proxy when unavailable, and rebalancing across healthy proxies when the list changes.
type Pool struct {
	mu       sync.Mutex
	proxies  []*proxyState
	bindings map[string]*proxyState
	// fixed records fixed proxy addresses per account so they are included in per-proxy load counts.
	fixed map[string]string
}

// proxyState holds the check result for a single proxy in the pool.
type proxyState struct {
	url     string
	healthy bool
	checked time.Time
	latency time.Duration
	err     string
	// blockedUntil is the timestamp until which the exit is suspended after a captcha block.
	blockedUntil time.Time
}

// usable reports whether the proxy is healthy and not currently blocked by a captcha suspension.
func (s *proxyState) usable() bool {
	return s.healthy && !time.Now().Before(s.blockedUntil)
}

// Status holds a proxy's current health status and bound accounts.
type Status struct {
	URL       string    `json:"url"`
	Healthy   bool      `json:"healthy"`
	CheckedAt time.Time `json:"checked_at,omitzero"`
	LatencyMS int64     `json:"latency_ms"`
	Error     string    `json:"error,omitempty"`
	// BlockedUntil is the timestamp until which the exit is suspended after a captcha block, omitted when not suspended.
	BlockedUntil time.Time `json:"blocked_until,omitzero"`
	Accounts     []string  `json:"accounts"`
}

// New creates a proxy pool; proxies are treated as healthy until first checked.
func New(urls []string) *Pool {
	pool := &Pool{bindings: make(map[string]*proxyState), fixed: make(map[string]string)}
	pool.SetProxies(urls)
	return pool
}

// SetProxies replaces the proxy list, keeping check results and bindings for retained proxies, rebinding accounts from removed proxies to the least-loaded healthy proxy, and minimally rebalancing so healthy proxies differ by at most one account.
func (p *Pool) SetProxies(urls []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	previous := make(map[string]*proxyState, len(p.proxies))
	for _, state := range p.proxies {
		previous[state.url] = state
	}
	p.proxies = nil
	for _, value := range urls {
		state := previous[value]
		if state == nil {
			state = &proxyState{url: value, healthy: true}
		}
		if !p.contains(state) {
			p.proxies = append(p.proxies, state)
		}
	}
	orphans := []string{}
	for id, state := range p.bindings {
		if !p.contains(state) {
			orphans = append(orphans, id)
		}
	}
	sort.Strings(orphans)
	for _, id := range orphans {
		if len(p.proxies) == 0 {
			delete(p.bindings, id)
			continue
		}
		p.bindings[id] = p.leastBound(id)
	}
	p.rebalance()
}

// rebalance iteratively moves the lexicographically largest account on the busiest healthy proxy to the least-loaded healthy proxy until their loads differ by at most one.
func (p *Pool) rebalance() {
	anyHealthy := p.anyHealthy()
	accounts := make(map[*proxyState][]string, len(p.proxies))
	fixed := p.fixedCounts()
	for _, state := range p.proxies {
		if !anyHealthy || state.usable() {
			accounts[state] = []string{}
		}
	}
	for id, state := range p.bindings {
		if ids, ok := accounts[state]; ok {
			accounts[state] = append(ids, id)
		}
	}
	load := func(state *proxyState) int { return len(accounts[state]) + fixed[state] }
	for {
		var most, least *proxyState
		for _, state := range p.proxies {
			ids, ok := accounts[state]
			if !ok {
				continue
			}
			if len(ids) > 0 && (most == nil || load(state) > load(most)) {
				most = state
			}
			if least == nil || lessLoaded(load(state), fixed[state], load(least), fixed[least]) {
				least = state
			}
		}
		if most == nil || load(most)-load(least) <= 1 {
			return
		}
		ids := accounts[most]
		sort.Strings(ids)
		id := ids[len(ids)-1]
		accounts[most], accounts[least] = ids[:len(ids)-1], append(accounts[least], id)
		p.bindings[id] = least
	}
}

// contains reports whether target is still in the proxy list.
func (p *Pool) contains(target *proxyState) bool {
	for _, state := range p.proxies {
		if state == target {
			return true
		}
	}
	return false
}

// Assign returns the proxy for an account: keeps its current binding if usable, otherwise binds to the least-loaded healthy proxy; keeps current binding if all are unhealthy, or returns the system proxy if the pool is empty.
func (p *Pool) Assign(accountID string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.fixed, accountID)
	if len(p.proxies) == 0 {
		delete(p.bindings, accountID)
		return System()
	}
	if current := p.bindings[accountID]; current != nil && (current.usable() || !p.anyHealthy()) {
		return current.url
	}
	best := p.leastBound(accountID)
	p.bindings[accountID] = best
	return best.url
}

// Pick returns the least-loaded healthy proxy without binding, or the system proxy if the pool is empty.
func (p *Pool) Pick() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.proxies) == 0 {
		return System()
	}
	return p.leastBound("").url
}

// anyHealthy reports whether any proxy in the pool is usable.
func (p *Pool) anyHealthy() bool {
	for _, state := range p.proxies {
		if state.usable() {
			return true
		}
	}
	return false
}

// fixedCounts returns the number of accounts with a fixed proxy matching each proxy in the pool.
func (p *Pool) fixedCounts() map[*proxyState]int {
	counts := make(map[*proxyState]int, len(p.proxies))
	byURL := make(map[string]*proxyState, len(p.proxies))
	for _, state := range p.proxies {
		byURL[state.url] = state
	}
	for _, proxyURL := range p.fixed {
		if state := byURL[proxyURL]; state != nil {
			counts[state]++
		}
	}
	return counts
}

// lessLoaded reports whether the candidate proxy has less load than the current one, breaking ties in favor of fewer fixed accounts.
func lessLoaded(candidateLoad, candidateFixed, currentLoad, currentFixed int) bool {
	if candidateLoad != currentLoad {
		return candidateLoad < currentLoad
	}
	return candidateFixed < currentFixed
}

// leastBound returns the proxy with the fewest bound and fixed accounts excluding accountID, considering only usable proxies when any exist, preferring proxies with fewer fixed accounts and earlier list order on ties.
func (p *Pool) leastBound(accountID string) *proxyState {
	fixed := p.fixedCounts()
	counts := make(map[*proxyState]int, len(p.proxies))
	for state, n := range fixed {
		counts[state] = n
	}
	for id, state := range p.bindings {
		if id != accountID {
			counts[state]++
		}
	}
	anyHealthy := p.anyHealthy()
	var best *proxyState
	for _, state := range p.proxies {
		if anyHealthy && !state.usable() {
			continue
		}
		if best == nil || lessLoaded(counts[state], fixed[state], counts[best], fixed[best]) {
			best = state
		}
	}
	return best
}

// SetFixed sets or clears an account's fixed proxy: if proxyURL is non-empty and not "direct", records it as fixed and clears any pool binding; otherwise clears the fixed proxy record.
func (p *Pool) SetFixed(accountID string, proxyURL string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if proxyURL == "" || proxyURL == Direct {
		delete(p.fixed, accountID)
		return
	}
	delete(p.bindings, accountID)
	p.fixed[accountID] = proxyURL
}

// Release removes an account's pool binding and fixed proxy record.
func (p *Pool) Release(accountID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.bindings, accountID)
	delete(p.fixed, accountID)
}

// Empty reports whether the proxy pool has no proxies.
func (p *Pool) Empty() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.proxies) == 0
}

// Check concurrently probes all proxies not in a captcha block period, updates their status, and returns accounts bound to unusable proxies when healthy alternatives exist.
func (p *Pool) Check(ctx context.Context, probe func(context.Context, string) (time.Duration, error)) []string {
	now := time.Now()
	p.mu.Lock()
	targets := make([]*proxyState, 0, len(p.proxies))
	for _, state := range p.proxies {
		if !now.Before(state.blockedUntil) {
			targets = append(targets, state)
		}
	}
	p.mu.Unlock()
	type result struct {
		latency time.Duration
		err     error
	}
	results := make([]result, len(targets))
	var wait sync.WaitGroup
	for index, state := range targets {
		wait.Add(1)
		go func() {
			defer wait.Done()
			checkContext, cancel := context.WithTimeout(ctx, checkTimeout)
			defer cancel()
			latency, err := probe(checkContext, state.url)
			results[index] = result{latency, err}
		}()
	}
	wait.Wait()

	p.mu.Lock()
	defer p.mu.Unlock()
	now = time.Now()
	for index, state := range targets {
		state.checked, state.latency, state.err = now, results[index].latency, ""
		state.healthy = results[index].err == nil
		if !state.healthy {
			state.latency, state.err = 0, WithLoopbackHint(state.url, results[index].err).Error()
		}
	}
	if !p.anyHealthy() {
		return nil
	}
	moved := []string{}
	for id, state := range p.bindings {
		if !state.usable() {
			moved = append(moved, id)
		}
	}
	sort.Strings(moved)
	return moved
}

// Block suspends url until until and returns accounts bound to it when other healthy proxies exist.
func (p *Pool) Block(url string, until time.Time) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	moved := []string{}
	for _, state := range p.proxies {
		if state.url != url {
			continue
		}
		state.blockedUntil = until
		if !p.anyHealthy() {
			return nil
		}
		for id, bound := range p.bindings {
			if bound == state {
				moved = append(moved, id)
			}
		}
	}
	sort.Strings(moved)
	return moved
}

// Status returns the status of each proxy in the pool with passwords redacted.
func (p *Pool) Status() []Status {
	p.mu.Lock()
	defer p.mu.Unlock()
	accounts := make(map[*proxyState][]string, len(p.proxies))
	for id, state := range p.bindings {
		accounts[state] = append(accounts[state], id)
	}
	result := make([]Status, 0, len(p.proxies))
	for _, state := range p.proxies {
		ids := append([]string{}, accounts[state]...)
		sort.Strings(ids)
		result = append(result, Status{
			URL: Redact(state.url), Healthy: state.healthy, CheckedAt: state.checked,
			LatencyMS: state.latency.Milliseconds(), Error: state.err, Accounts: ids,
		})
		if time.Now().Before(state.blockedUntil) {
			result[len(result)-1].BlockedUntil = state.blockedUntil
		}
	}
	return result
}

// Redact returns a proxy URL with its password redacted.
func Redact(value string) string {
	parsed, err := url.Parse(value)
	if err != nil || parsed.User == nil {
		return value
	}
	return parsed.Redacted()
}
