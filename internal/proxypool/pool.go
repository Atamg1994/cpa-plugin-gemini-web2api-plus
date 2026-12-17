package proxypool

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// Direct is the fixed-proxy value indicating a direct connection without a proxy.
const Direct = "direct"

// IDPrefix is the prefix for proxy pool entry IDs.
const IDPrefix = "pool:"

// proxyID returns a stable unique ID for a raw proxy URL without exposing passwords, distinguishing entries with different credentials.
func proxyID(rawURL string) string {
	sum := sha256.Sum256([]byte(rawURL))
	return IDPrefix + hex.EncodeToString(sum[:8])
}

// checkTimeout is the timeout for probing a single proxy.
const checkTimeout = 20 * time.Second

// Pool manages shared proxies for accounts without a fixed proxy, binding each account to one proxy, rebinding off unhealthy proxies, and rebalancing across healthy ones.
type Pool struct {
	mu       sync.Mutex
	proxies  []*proxyState
	bindings map[string]*proxyState
	// fixed tracks fixed proxy URLs per account so load counts include fixed accounts.
	fixed map[string]string
}

// proxyState holds the probe result for one proxy in the pool.
type proxyState struct {
	id      string
	url     string
	healthy bool
	checked time.Time
	latency time.Duration
	exitIP  string
	err     string
	// blockedUntil is the deadline until which the egress is disabled after a captcha challenge.
	blockedUntil time.Time
}

// usable reports whether the proxy passed its last probe and is not blocked by captcha cooldown.
func (s *proxyState) usable() bool {
	return s.healthy && !time.Now().Before(s.blockedUntil)
}

// Status describes a proxy's current state and bound accounts.
type Status struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Healthy   bool      `json:"healthy"`
	CheckedAt time.Time `json:"checked_at,omitzero"`
	LatencyMS int64     `json:"latency_ms"`
	ExitIP    string    `json:"exit_ip,omitempty"`
	Error     string    `json:"error,omitempty"`
	// BlockedUntil is when a captcha block expires; omitted when not blocked.
	BlockedUntil time.Time `json:"blocked_until,omitzero"`
	Accounts     []string  `json:"accounts"`
}

// New creates a proxy pool where proxies are considered usable until their first probe.
func New(urls []string) *Pool {
	pool := &Pool{bindings: make(map[string]*proxyState), fixed: make(map[string]string)}
	pool.SetProxies(urls)
	return pool
}

// SetProxies replaces the proxy list, preserving state and bindings for retained proxies, moving orphaned accounts to least-loaded healthy proxies, and rebalancing within a delta of one.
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
			state = &proxyState{id: proxyID(value), url: value, healthy: true}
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

// rebalance moves the highest-ID account from the most-loaded usable proxy to the least-loaded usable proxy until loads differ by at most one.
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

// Assign returns the proxy for accountID: keeps its current binding if usable, otherwise binds to the least-loaded usable proxy; returns System() if the pool is empty.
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

// Pick returns the least-loaded usable proxy without creating a binding, or System() if the pool is empty.
func (p *Pool) Pick() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.proxies) == 0 {
		return System()
	}
	return p.leastBound("").url
}

// anyHealthy reports whether at least one proxy is usable.
func (p *Pool) anyHealthy() bool {
	for _, state := range p.proxies {
		if state.usable() {
			return true
		}
	}
	return false
}

// fixedCounts counts how many accounts have each pool proxy configured as a fixed proxy.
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

// lessLoaded reports whether candidate has lower load than current, preferring fewer fixed accounts on ties.
func lessLoaded(candidateLoad, candidateFixed, currentLoad, currentFixed int) bool {
	if candidateLoad != currentLoad {
		return candidateLoad < currentLoad
	}
	return candidateFixed < currentFixed
}

// leastBound returns the proxy with the lowest combined bound and fixed account count (excluding accountID), preferring usable proxies when any exist and proxies without fixed accounts on ties.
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

// SetFixed records or clears a fixed proxy for accountID: records non-empty non-direct URLs and clears pool bindings, or clears the fixed record otherwise.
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

// Release removes both pool bindings and fixed proxy records for accountID.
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

// Check probes all proxies not in captcha block concurrently and returns accounts bound to unusable proxies when usable alternatives exist.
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
		latency  time.Duration
		err      error
		canceled bool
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
			results[index] = result{latency: latency, err: err, canceled: err != nil && ctx.Err() != nil}
		}()
	}
	wait.Wait()

	p.mu.Lock()
	defer p.mu.Unlock()
	now = time.Now()
	for index, state := range targets {
		if results[index].canceled {
			continue
		}
		state.checked, state.latency, state.err = now, results[index].latency, ""
		state.healthy = results[index].err == nil
		if !state.healthy {
			state.latency, state.exitIP, state.err = 0, "", WithLoopbackHint(state.url, results[index].err).Error()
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

// Resolve returns the raw proxy URL for a pool entry ID.
func (p *Pool) Resolve(id string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, state := range p.proxies {
		if state.id == id {
			return state.url, true
		}
	}
	return "", false
}

// IDFor returns the pool entry ID matching rawURL, or empty string if not in the pool.
func (p *Pool) IDFor(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, state := range p.proxies {
		if state.url == rawURL {
			return state.id
		}
	}
	return ""
}

// CheckOne probes a single proxy (matching by ID, raw URL, or redacted URL) and returns its updated status, accounts to rebind, and whether it was found in the pool.
func (p *Pool) CheckOne(ctx context.Context, target string, probe func(context.Context, string) (time.Duration, string, error)) (Status, []string, bool) {
	p.mu.Lock()
	var matched *proxyState
	for _, state := range p.proxies {
		if state.id == target {
			matched = state
			break
		}
	}
	if matched == nil && !strings.HasPrefix(target, IDPrefix) {
		for _, state := range p.proxies {
			if state.url == target || Redact(state.url) == target {
				matched = state
				break
			}
		}
	}
	if matched == nil {
		p.mu.Unlock()
		return Status{}, nil, false
	}
	rawURL := matched.url
	p.mu.Unlock()

	checkContext, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	latency, exitIP, err := probe(checkContext, rawURL)
	canceled := err != nil && ctx.Err() != nil

	p.mu.Lock()
	defer p.mu.Unlock()
	if !canceled {
		matched.checked, matched.latency, matched.exitIP, matched.err = time.Now(), latency, exitIP, ""
		matched.healthy = err == nil
		if matched.healthy {
			matched.blockedUntil = time.Time{}
		} else {
			matched.latency, matched.exitIP, matched.err = 0, "", WithLoopbackHint(matched.url, err).Error()
		}
	}
	var moved []string
	if p.anyHealthy() && !matched.usable() {
		for id, state := range p.bindings {
			if state == matched {
				moved = append(moved, id)
			}
		}
		sort.Strings(moved)
	}
	ids := []string{}
	for id, state := range p.bindings {
		if state == matched {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	status := Status{
		ID: matched.id, URL: Redact(matched.url), Healthy: matched.healthy, CheckedAt: matched.checked,
		LatencyMS: matched.latency.Milliseconds(), ExitIP: matched.exitIP, Error: matched.err, Accounts: ids,
	}
	if time.Now().Before(matched.blockedUntil) {
		status.BlockedUntil = matched.blockedUntil
	}
	return status, moved, true
}

// Block disables a proxy until until and returns accounts bound to it when other usable proxies exist.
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

// Status returns the status of every proxy in the pool with passwords redacted.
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
			ID: state.id, URL: Redact(state.url), Healthy: state.healthy, CheckedAt: state.checked,
			LatencyMS: state.latency.Milliseconds(), ExitIP: state.exitIP, Error: state.err, Accounts: ids,
		})
		if time.Now().Before(state.blockedUntil) {
			result[len(result)-1].BlockedUntil = state.blockedUntil
		}
	}
	return result
}

// Redact returns the proxy URL with any password masked.
func Redact(value string) string {
	parsed, err := url.Parse(value)
	if err != nil || parsed.User == nil {
		return value
	}
	return parsed.Redacted()
}
