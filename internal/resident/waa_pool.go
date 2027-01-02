package resident

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxydial"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
	"github.com/Mag1cFall/Gemini-Web2API/internal/waa"
)

const (
	geminiOrigin        = "https://gemini.google.com"
	geminiWAACreateURL  = "https://waa-pa.clients6.google.com/$rpc/google.internal.waa.v1.Waa/Create"
	geminiWAARequestKey = "br1aemAN9owlYRs9NnsA"
	geminiWAAAPIKey     = "AIzaSyBGb5fGAyC-pRcRU6MUHb__b_vKha71HRE"
	waaVMLifetime       = 11*time.Hour + 30*time.Minute
	waaSettleTimeout    = 3 * time.Second
	waaCreateTimeout    = 25 * time.Second
	waaRefreshTimeout   = 45 * time.Second
	waaFirefoxUA        = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:159.0) Gecko/20100101 Firefox/159.0"
)

var (
	// waaInterpreterMemCache 在进程内跨账号共享相同 hash 的 BotGuard 解释器源码。
	waaInterpreterMemCache sync.Map
	// waaSeenInterpreterHashes 记录进程首次看到的解释器版本用于审计日志。
	waaSeenInterpreterHashes sync.Map
)

// waaPoolOptions 控制进程内 SpiderMonkey WAA 常驻工作池的预热、上限、并发与分片策略。
type waaPoolOptions struct {
	WarmWorkers            int
	MaxActiveWorkers       int
	WarmStartupConcurrency int
	WAAShards              int
	CacheDir               string
	// Test-only hooks (nil in production).
	CreateURL  string
	HTTPClient func(proxyURL string) (*http.Client, error)
	BootVM     func(ctx context.Context, s *waaAccountSession, prevHash, prevSnap string) (waaVMHandle, string, error)
}

// waaVMHandle 抽象单个 SpiderMonkey VM 实例，便于单元测试注入轻量替身。
type waaVMHandle interface {
	GeminiProof(ctx context.Context, qh, cid, prqid, prsid string) (string, error)
	RefreshSnapshot(ctx context.Context) (string, error)
	Close()
}

// waaPool 管理进程内 SpiderMonkey WAA 账号会话：支持全量预热、限量预热、按需懒启动、LRU 淘汰与并发上限控制。
type waaPool struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu          sync.RWMutex
	closed      bool
	opts        waaPoolOptions
	warmSem     chan struct{}
	sessions    map[string]*waaAccountSession
	attachOrder []string
	lastError   string
}

func newWAAPool(parentCtx context.Context, opts waaPoolOptions) *waaPool {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	opts = normalizeWAAPoolOptions(opts)
	waa.SetMaxShards(opts.WAAShards)
	ctx, cancel := context.WithCancel(parentCtx)
	return &waaPool{
		ctx:      ctx,
		cancel:   cancel,
		opts:     opts,
		warmSem:  make(chan struct{}, opts.WarmStartupConcurrency),
		sessions: make(map[string]*waaAccountSession),
	}
}

func normalizeWAAPoolOptions(opts waaPoolOptions) waaPoolOptions {
	if opts.WarmStartupConcurrency <= 0 {
		opts.WarmStartupConcurrency = DefaultWarmStartupConcurrency
	}
	if opts.WarmStartupConcurrency > 16 {
		opts.WarmStartupConcurrency = 16
	}
	if opts.MaxActiveWorkers < 0 {
		opts.MaxActiveWorkers = 0
	}
	if opts.WarmWorkers < -1 {
		opts.WarmWorkers = -1
	}
	if opts.CreateURL == "" {
		opts.CreateURL = geminiWAACreateURL
	}
	opts.CacheDir = strings.TrimSpace(opts.CacheDir)
	return opts
}

func (p *waaPool) Configure(opts waaPoolOptions) {
	if p == nil {
		return
	}
	opts = normalizeWAAPoolOptions(opts)
	waa.SetMaxShards(opts.WAAShards)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	prevConcurrency := p.opts.WarmStartupConcurrency
	p.opts = opts
	if opts.WarmStartupConcurrency != prevConcurrency {
		p.warmSem = make(chan struct{}, opts.WarmStartupConcurrency)
	}
	toWarm := make([]*waaAccountSession, 0)
	if opts.MaxActiveWorkers > 0 {
		p.evictExcessLocked(opts.MaxActiveWorkers, "")
	}
	// If warm_workers increased or switched to -1, schedule warmup for standby sessions up to quota.
	activeOrWarming := p.countActiveOrWarmingLocked()
	for _, id := range p.attachOrder {
		s := p.sessions[id]
		if s == nil {
			continue
		}
		if !p.canPrewarmMoreLocked(activeOrWarming) {
			break
		}
		if s.markWarmScheduled() {
			activeOrWarming++
			toWarm = append(toWarm, s)
		}
	}
	p.mu.Unlock()

	for _, s := range toWarm {
		go p.runWarmup(s)
	}
}

func (p *waaPool) Attach(ctx context.Context, cfg AccountConfig) (*waaAccountSession, error) {
	if p == nil {
		return nil, errors.New("waa resident pool is nil")
	}
	if strings.TrimSpace(cfg.AccountID) == "" {
		return nil, errors.New("waa resident attach requires account_id")
	}

	s := newWAAAccountSession(p, p.ctx, cfg)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		s.Close()
		return nil, errors.New("waa resident pool closed")
	}
	prev := p.sessions[cfg.AccountID]
	p.sessions[cfg.AccountID] = s
	if prev == nil {
		p.attachOrder = append(p.attachOrder, cfg.AccountID)
	}
	shouldWarm := p.canPrewarmMoreLocked(p.countActiveOrWarmingLocked())
	if shouldWarm {
		shouldWarm = s.markWarmScheduled()
	}
	p.mu.Unlock()

	if prev != nil {
		prev.Close()
	}

	if shouldWarm {
		go p.runWarmup(s)
	} else {
		logging.Debug(cfg.AccountID, "WAA 常驻 Worker 已登记为按需懒加载待机态", "模式", WorkerModeWAA)
	}
	return s, nil
}

func (p *waaPool) Detach(accountID string, target gemini.ResidentRuntime) {
	if p == nil || strings.TrimSpace(accountID) == "" {
		return
	}
	p.mu.Lock()
	cur := p.sessions[accountID]
	if cur == nil || (target != nil && gemini.ResidentRuntime(cur) != target) {
		p.mu.Unlock()
		return
	}
	delete(p.sessions, accountID)
	for i, id := range p.attachOrder {
		if id == accountID {
			p.attachOrder = append(p.attachOrder[:i], p.attachOrder[i+1:]...)
			break
		}
	}
	p.mu.Unlock()
	cur.Close()
}

func (p *waaPool) StopAll() {
	if p == nil {
		return
	}
	p.mu.Lock()
	sessions := make([]*waaAccountSession, 0, len(p.sessions))
	for id, s := range p.sessions {
		sessions = append(sessions, s)
		delete(p.sessions, id)
	}
	p.attachOrder = nil
	p.mu.Unlock()
	for _, s := range sessions {
		s.Close()
	}
}

func (p *waaPool) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	p.cancel()
	p.StopAll()
}

func (p *waaPool) Status() PoolStatus {
	if p == nil {
		return PoolStatus{Mode: WorkerModeOff, Accounts: []AccountStatus{}}
	}
	p.mu.RLock()
	opts := p.opts
	closed := p.closed
	lastErr := p.lastError
	sessions := make([]*waaAccountSession, 0, len(p.sessions))
	for _, s := range p.sessions {
		sessions = append(sessions, s)
	}
	p.mu.RUnlock()

	accounts := make([]AccountStatus, 0, len(sessions))
	readyCount := 0
	bgReadyCount := 0
	activeCount := 0
	standbyCount := 0
	for _, s := range sessions {
		st := s.Status()
		if st.State == "ready" {
			readyCount++
		}
		if st.BotGuardReady {
			bgReadyCount++
			activeCount++
		} else if st.State == "warming" || st.State == "starting" {
			activeCount++
		} else if st.State == "standby" {
			standbyCount++
		}
		accounts = append(accounts, st)
	}
	sort.Slice(accounts, func(i, j int) bool {
		return accounts[i].AccountID < accounts[j].AccountID
	})

	return PoolStatus{
		Mode:                   WorkerModeWAA,
		Enabled:                !closed,
		Running:                !closed,
		WarmWorkers:            opts.WarmWorkers,
		MaxActiveWorkers:       opts.MaxActiveWorkers,
		WarmStartupConcurrency: opts.WarmStartupConcurrency,
		WAAShards:              waa.MaxShards(),
		ActiveWorkers:          activeCount,
		StandbyWorkers:         standbyCount,
		PID:                    os.Getpid(),
		AccountsTotal:          len(accounts),
		AccountsReady:          readyCount,
		BotGuardReady:          bgReadyCount,
		LastError:              lastErr,
		Accounts:               accounts,
	}
}

func (p *waaPool) canPrewarmMoreLocked(activeOrWarming int) bool {
	if p.opts.WarmWorkers == 0 {
		return false
	}
	if p.opts.MaxActiveWorkers > 0 && activeOrWarming >= p.opts.MaxActiveWorkers {
		return false
	}
	if p.opts.WarmWorkers > 0 && activeOrWarming >= p.opts.WarmWorkers {
		return false
	}
	return true
}

func (p *waaPool) countActiveOrWarmingLocked() int {
	n := 0
	for _, s := range p.sessions {
		if s.isActiveOrWarming() {
			n++
		}
	}
	return n
}

func (p *waaPool) acquireWarmSlot(ctx context.Context) (func(), error) {
	p.mu.RLock()
	sem := p.warmSem
	p.mu.RUnlock()
	if sem == nil {
		return func() {}, nil
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.ctx.Done():
		return nil, p.ctx.Err()
	}
}

func (p *waaPool) runWarmup(s *waaAccountSession) {
	release, err := p.acquireWarmSlot(s.ctx)
	if err != nil {
		s.resetWarmIfUnbooted()
		return
	}
	defer release()

	bootCtx, cancel := context.WithTimeout(s.ctx, waaRefreshTimeout)
	defer cancel()
	if _, err := s.ensureVM(bootCtx); err != nil && s.ctx.Err() == nil {
		logging.Warn(s.cfg.AccountID, "WAA SpiderMonkey 常驻预热暂未就绪，将在下次请求时按需重建", "错误", err)
	}
}

// evictIfNeeded 在 max_active_workers > 0 且即将激活 keepID 时，按 LRU 淘汰最久未使用的活跃账号 VM。
func (p *waaPool) evictIfNeeded(keepID string) {
	p.mu.Lock()
	limit := p.opts.MaxActiveWorkers
	if limit <= 0 {
		p.mu.Unlock()
		return
	}
	evicted := p.collectEvictTargetsLocked(limit-1, keepID)
	p.mu.Unlock()

	for _, target := range evicted {
		target.evictVM()
		logging.Info(target.cfg.AccountID, "常驻 WAA Worker 达到上限，按 LRU 淘汰回待机态", "max_active_workers", limit, "触发账号", keepID)
	}
}

func (p *waaPool) evictExcessLocked(maxActive int, keepID string) {
	targets := p.collectEvictTargetsLocked(maxActive, keepID)
	for _, target := range targets {
		go target.evictVM()
	}
}

func (p *waaPool) collectEvictTargetsLocked(targetActive int, keepID string) []*waaAccountSession {
	if targetActive < 0 {
		targetActive = 0
	}
	type candidate struct {
		s        *waaAccountSession
		lastUsed time.Time
	}
	active := make([]candidate, 0, len(p.sessions))
	for id, s := range p.sessions {
		if id == keepID {
			continue
		}
		if used, ok := s.activeLastUsed(); ok {
			active = append(active, candidate{s: s, lastUsed: used})
		}
	}
	if len(active) <= targetActive {
		return nil
	}
	sort.Slice(active, func(i, j int) bool {
		return active[i].lastUsed.Before(active[j].lastUsed)
	})
	excess := len(active) - targetActive
	out := make([]*waaAccountSession, 0, excess)
	for i := 0; i < excess; i++ {
		out = append(out, active[i].s)
	}
	return out
}

func (p *waaPool) options() waaPoolOptions {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.opts
}

func (p *waaPool) setLastError(err error) {
	p.mu.Lock()
	if err != nil {
		p.lastError = err.Error()
	} else {
		p.lastError = ""
	}
	p.mu.Unlock()
}

// waaAccountSession 是单个账号的进程内 SpiderMonkey WAA 常驻运行时，实现 gemini.ResidentRuntime。
type waaAccountSession struct {
	pool   *waaPool
	ctx    context.Context
	cancel context.CancelFunc
	cfg    AccountConfig

	mu              sync.Mutex
	closed          bool
	state           string
	vm              waaVMHandle
	interpreterHash string
	booting         chan struct{}
	bootErr         error
	refreshTimer    *time.Timer
	lastReadyAt     *time.Time
	lastUsedAt      time.Time
	lastError       string
	syncedCookies   []gemini.Cookie

	signCount  atomic.Int64
	signErrors atomic.Int64
	lastSignMs atomic.Int64
}

func newWAAAccountSession(pool *waaPool, parentCtx context.Context, cfg AccountConfig) *waaAccountSession {
	ctx, cancel := context.WithCancel(parentCtx)
	return &waaAccountSession{
		pool:       pool,
		ctx:        ctx,
		cancel:     cancel,
		cfg:        cfg,
		state:      "standby",
		lastUsedAt: time.Now(),
	}
}

func (s *waaAccountSession) markWarmScheduled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.vm != nil || s.booting != nil || s.state == "warming" {
		return false
	}
	s.state = "warming"
	return true
}

func (s *waaAccountSession) resetWarmIfUnbooted() {
	s.mu.Lock()
	if !s.closed && s.vm == nil && s.booting == nil && s.state == "warming" {
		s.state = "standby"
	}
	s.mu.Unlock()
}

func (s *waaAccountSession) isActiveOrWarming() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && (s.vm != nil || s.booting != nil || s.state == "warming")
}

func (s *waaAccountSession) activeLastUsed() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.vm == nil {
		return time.Time{}, false
	}
	return s.lastUsedAt, true
}

func (s *waaAccountSession) ChannelTransport() gemini.ResidentChannelTransport {
	// SpiderMonkey WAA 模式只提供进程内 BotGuard 证明，传输层保持轻量 Go tls-client。
	return nil
}

func (s *waaAccountSession) SyncCookies(cookies []gemini.Cookie) {
	if s == nil || len(cookies) == 0 {
		return
	}
	copied := make([]gemini.Cookie, len(cookies))
	copy(copied, cookies)
	s.mu.Lock()
	s.syncedCookies = copied
	s.mu.Unlock()
}

func (s *waaAccountSession) currentCookies() []gemini.Cookie {
	if s.cfg.Cookies != nil {
		if latest := s.cfg.Cookies(); len(latest) > 0 {
			return latest
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.syncedCookies) == 0 {
		return nil
	}
	out := make([]gemini.Cookie, len(s.syncedCookies))
	copy(out, s.syncedCookies)
	return out
}

func (s *waaAccountSession) SignBotGuard(ctx context.Context, prompt, cid, parentRID, parentRCID string) (gemini.BotGuardToken, error) {
	if s == nil {
		return gemini.BotGuardToken{}, errSessionNotReady
	}
	started := time.Now()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return gemini.BotGuardToken{}, errSessionClosed
	}
	s.lastUsedAt = started
	s.mu.Unlock()

	vm, err := s.ensureVM(ctx)
	if err != nil {
		s.signErrors.Add(1)
		return gemini.BotGuardToken{}, err
	}

	var saltBytes [16]byte
	if _, err := cryptorand.Read(saltBytes[:]); err != nil {
		s.signErrors.Add(1)
		return gemini.BotGuardToken{}, fmt.Errorf("generate botguard salt: %w", err)
	}
	salt := hex.EncodeToString(saltBytes[:])
	sum := sha256.Sum256([]byte(prompt + salt))
	qh := hex.EncodeToString(sum[:])

	proof, err := vm.GeminiProof(ctx, qh, cid, parentRID, parentRCID)
	elapsedMs := time.Since(started).Milliseconds()
	s.lastSignMs.Store(elapsedMs)
	if err == nil && (proof == "" || strings.HasPrefix(proof, "E:")) {
		err = fmt.Errorf("WAA VM 返回无效 BotGuard 令牌: %q", proof)
	}
	if err != nil {
		s.signErrors.Add(1)
		s.mu.Lock()
		s.lastError = err.Error()
		// If the VM itself faulted (not caller timeout), drop it so the next call rebuilds cleanly.
		if ctx.Err() == nil && s.vm == vm {
			s.vm = nil
			s.state = "degraded"
			if s.refreshTimer != nil {
				s.refreshTimer.Stop()
				s.refreshTimer = nil
			}
			go vm.Close()
		}
		s.mu.Unlock()
		return gemini.BotGuardToken{}, err
	}

	s.signCount.Add(1)
	s.mu.Lock()
	s.lastUsedAt = time.Now()
	s.lastError = ""
	s.mu.Unlock()
	return gemini.BotGuardToken{
		Response: proof,
		Salt:     salt,
	}, nil
}

func (s *waaAccountSession) ensureVM(ctx context.Context) (waaVMHandle, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, errSessionClosed
		}
		if s.vm != nil {
			vm := s.vm
			s.mu.Unlock()
			return vm, nil
		}
		if s.booting != nil {
			waitCh := s.booting
			s.mu.Unlock()
			select {
			case <-waitCh:
				s.mu.Lock()
				vm, err := s.vm, s.bootErr
				s.mu.Unlock()
				if vm != nil {
					return vm, nil
				}
				if err != nil {
					return nil, err
				}
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-s.ctx.Done():
				return nil, errSessionClosed
			}
		}

		// Claim singleflight boot slot.
		bootCh := make(chan struct{})
		s.booting = bootCh
		s.bootErr = nil
		s.state = "starting"
		s.mu.Unlock()

		// Enforce max_active_workers LRU eviction before activating a new VM.
		s.pool.evictIfNeeded(s.cfg.AccountID)

		bootStarted := time.Now()
		bootCtx, cancel := context.WithTimeout(s.ctx, waaRefreshTimeout)
		stopLink := context.AfterFunc(ctx, cancel)
		vm, interpHash, err := s.bootVM(bootCtx, "", "")
		stopLink()
		cancel()

		s.mu.Lock()
		if s.closed {
			s.booting = nil
			s.bootErr = errSessionClosed
			close(bootCh)
			s.mu.Unlock()
			if vm != nil {
				vm.Close()
			}
			return nil, errSessionClosed
		}
		if err != nil {
			s.booting = nil
			s.bootErr = err
			s.state = "degraded"
			s.lastError = err.Error()
			close(bootCh)
			s.mu.Unlock()
			s.pool.setLastError(err)
			return nil, err
		}

		now := time.Now()
		s.vm = vm
		s.interpreterHash = interpHash
		s.state = "ready"
		s.lastReadyAt = &now
		s.lastUsedAt = now
		s.lastError = ""
		s.booting = nil
		s.bootErr = nil
		s.scheduleRefreshLocked()
		close(bootCh)
		s.mu.Unlock()

		s.pool.setLastError(nil)
		logging.Info(s.cfg.AccountID, "SpiderMonkey WAA 常驻 Worker 已就绪", "耗时", time.Since(bootStarted).Round(time.Millisecond), "解释器", shortHash(interpHash))
		return vm, nil
	}
}

func (s *waaAccountSession) scheduleRefreshLocked() {
	if s.refreshTimer != nil {
		s.refreshTimer.Stop()
	}
	s.refreshTimer = time.AfterFunc(waaVMLifetime, func() {
		s.refreshVM()
	})
}

func (s *waaAccountSession) refreshVM() {
	s.mu.Lock()
	if s.closed || s.vm == nil {
		s.mu.Unlock()
		return
	}
	prev := s.vm
	prevHash := s.interpreterHash
	s.mu.Unlock()

	refreshCtx, cancel := context.WithTimeout(s.ctx, waaRefreshTimeout)
	defer cancel()

	refreshSnap := ""
	if snap, err := prev.RefreshSnapshot(refreshCtx); err == nil && snap != "" {
		refreshSnap = snap
	} else {
		refreshSnap = "E:UCE"
	}

	nextVM, nextHash, err := s.bootVM(refreshCtx, prevHash, refreshSnap)
	if err != nil {
		if s.ctx.Err() == nil {
			logging.Warn(s.cfg.AccountID, "SpiderMonkey WAA 定时刷新失败，将稍后重试", "错误", err)
			s.mu.Lock()
			if !s.closed && s.vm == prev {
				s.lastError = err.Error()
				s.refreshTimer = time.AfterFunc(5*time.Minute, func() { s.refreshVM() })
			}
			s.mu.Unlock()
		}
		return
	}

	s.mu.Lock()
	if s.closed || s.vm != prev {
		s.mu.Unlock()
		nextVM.Close()
		return
	}
	now := time.Now()
	s.vm = nextVM
	s.interpreterHash = nextHash
	s.state = "ready"
	s.lastReadyAt = &now
	s.lastError = ""
	s.scheduleRefreshLocked()
	s.mu.Unlock()

	prev.Close()
	logging.Info(s.cfg.AccountID, "SpiderMonkey WAA 常驻 Worker 定时刷新完成", "解释器", shortHash(nextHash))
}

func (s *waaAccountSession) evictVM() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	vm := s.vm
	s.vm = nil
	if s.refreshTimer != nil {
		s.refreshTimer.Stop()
		s.refreshTimer = nil
	}
	if s.booting == nil {
		s.state = "standby"
	}
	s.mu.Unlock()
	if vm != nil {
		vm.Close()
	}
}

func (s *waaAccountSession) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.state = "closed"
	vm := s.vm
	s.vm = nil
	if s.refreshTimer != nil {
		s.refreshTimer.Stop()
		s.refreshTimer = nil
	}
	s.mu.Unlock()

	s.cancel()
	if vm != nil {
		vm.Close()
	}
}

func (s *waaAccountSession) Status() AccountStatus {
	if s == nil {
		return AccountStatus{}
	}
	s.mu.Lock()
	state := s.state
	bgReady := s.vm != nil && !s.closed
	lastErr := s.lastError
	var lastReady *time.Time
	if s.lastReadyAt != nil {
		t := *s.lastReadyAt
		lastReady = &t
	}
	s.mu.Unlock()

	return AccountStatus{
		AccountID:      s.cfg.AccountID,
		Backend:        WorkerModeWAA,
		State:          state,
		Proxy:          proxypool.Redact(s.cfg.ProxyURL),
		ClientProfile:  s.cfg.ClientProfile,
		BotGuardReady:  bgReady,
		TransportReady: false,
		SignCount:      s.signCount.Load(),
		SignErrors:     s.signErrors.Load(),
		LastSignMs:     s.lastSignMs.Load(),
		LastReadyAt:    lastReady,
		LastError:      lastErr,
	}
}

func (s *waaAccountSession) bootVM(ctx context.Context, prevHash, prevSnap string) (waaVMHandle, string, error) {
	opts := s.pool.options()
	if opts.BootVM != nil {
		return opts.BootVM(ctx, s, prevHash, prevSnap)
	}

	httpClient, err := buildWAAHTTPClient(s.cfg.ProxyURL, opts.HTTPClient)
	if err != nil {
		return nil, "", fmt.Errorf("create WAA HTTP client: %w", err)
	}

	cookies := s.currentCookies()
	if len(cookies) == 0 {
		return nil, "", errors.New("账号 Cookie 尚未就绪，无法调用 Waa/Create")
	}

	challenge, err := s.callWAACreate(ctx, httpClient, opts.CreateURL, cookies, prevHash, prevSnap)
	if err != nil {
		return nil, "", err
	}

	interpreter, err := s.loadInterpreter(ctx, httpClient, opts.CacheDir, challenge)
	if err != nil {
		return nil, "", err
	}
	if _, seen := waaSeenInterpreterHashes.LoadOrStore(challenge.InterpreterHash, true); !seen {
		logging.Info(logging.SourceService, "加载 Gemini Web WAA 解释器", "hash", shortHash(challenge.InterpreterHash), "url", challenge.InterpreterURL)
	}

	pageURL := geminiOrigin + "/app"
	if s.cfg.AuthUser > 0 {
		pageURL = fmt.Sprintf("%s/u/%d/app", geminiOrigin, s.cfg.AuthUser)
	}
	profile := buildGeminiWAAProfile(s.cfg.AccountID, pageURL, cookies)

	loadImg := func(address string) bool {
		return fetchWAAAsset(s.ctx, httpClient, address, "image/*,*/*;q=0.8", "image", true)
	}
	loadFrame := func(address string) bool {
		return fetchWAAAsset(s.ctx, httpClient, address, "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", "iframe", false)
	}

	vm, err := waa.NewRuntime(ctx, waa.Options{
		Challenge:   challenge,
		Interpreter: interpreter,
		Profile:     profile,
		LoadImage:   loadImg,
		LoadFrame:   loadFrame,
		Pointer:     waa.NewPointer(),
	})
	if err != nil {
		return nil, "", fmt.Errorf("init SpiderMonkey WAA VM: %w", err)
	}

	settleCtx, cancelSettle := context.WithTimeout(ctx, waaSettleTimeout)
	settleErr := vm.Settle(settleCtx)
	cancelSettle()
	if settleErr != nil && ctx.Err() != nil {
		vm.Close()
		return nil, "", settleErr
	}
	_ = vm.Activate(ctx)

	return vm, challenge.InterpreterHash, nil
}

func (s *waaAccountSession) callWAACreate(ctx context.Context, httpClient *http.Client, endpoint string, cookies []gemini.Cookie, prevHash, prevSnap string) (waa.Challenge, error) {
	reqPayload := []string{geminiWAARequestKey}
	if prevHash != "" && prevSnap != "" {
		reqPayload = append(reqPayload, prevHash, prevSnap)
	}
	body, err := json.Marshal(reqPayload)
	if err != nil {
		return waa.Challenge{}, err
	}

	authHeader, err := buildGeminiSAPISIDAuth(cookies, time.Now())
	if err != nil {
		return waa.Challenge{}, err
	}

	reqCtx, cancel := context.WithTimeout(ctx, waaCreateTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return waa.Challenge{}, err
	}
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Content-Type", "application/json+protobuf")
	req.Header.Set("Origin", geminiOrigin)
	req.Header.Set("Referer", geminiOrigin+"/")
	req.Header.Set("User-Agent", waaFirefoxUA)
	req.Header.Set("X-Goog-Api-Key", geminiWAAAPIKey)
	req.Header.Set("X-Goog-AuthUser", strconv.Itoa(s.cfg.AuthUser))
	req.Header.Set("X-User-Agent", "grpc-web-javascript/0.1")
	req.Header.Set("Authorization", authHeader)
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-site")
	if cookieHeader := buildCookieHeader(cookies, endpoint, time.Now()); cookieHeader != "" {
		req.Header.Set("Cookie", cookieHeader)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return waa.Challenge{}, fmt.Errorf("Waa/Create request failed: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return waa.Challenge{}, fmt.Errorf("read Waa/Create response: %w", err)
	}

	if updated := parseWAAResponseCookies(resp.Cookies()); len(updated) > 0 && s.cfg.OnCookiesUpdated != nil {
		s.cfg.OnCookiesUpdated(updated)
	}

	if resp.StatusCode != http.StatusOK {
		return waa.Challenge{}, fmt.Errorf("Waa/Create HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	challenge, err := waa.ParseChallenge(raw)
	if err != nil {
		return waa.Challenge{}, fmt.Errorf("parse Waa/Create challenge: %w", err)
	}
	return challenge, nil
}

func (s *waaAccountSession) loadInterpreter(ctx context.Context, httpClient *http.Client, cacheDir string, challenge waa.Challenge) (string, error) {
	if challenge.InterpreterJavaScript != "" {
		if actual := waa.InterpreterHash([]byte(challenge.InterpreterJavaScript)); actual != challenge.InterpreterHash {
			return "", fmt.Errorf("WAA interpreter digest mismatch expected=%s actual=%s", challenge.InterpreterHash, actual)
		}
		return challenge.InterpreterJavaScript, nil
	}
	if cached, ok := waaInterpreterMemCache.Load(challenge.InterpreterHash); ok {
		return cached.(string), nil
	}
	var cachePath string
	if cacheDir != "" {
		cachePath = filepath.Join(cacheDir, challenge.InterpreterHash+".js")
		if data, err := os.ReadFile(cachePath); err == nil && waa.InterpreterHash(data) == challenge.InterpreterHash {
			text := string(data)
			actual, _ := waaInterpreterMemCache.LoadOrStore(challenge.InterpreterHash, text)
			return actual.(string), nil
		}
	}
	if strings.TrimSpace(challenge.InterpreterURL) == "" {
		return "", errors.New("WAA challenge missing interpreter URL and inline script")
	}

	reqCtx, cancel := context.WithTimeout(ctx, waaCreateTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, challenge.InterpreterURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Referer", geminiOrigin+"/")
	req.Header.Set("User-Agent", waaFirefoxUA)
	req.Header.Set("Sec-Fetch-Dest", "script")
	req.Header.Set("Sec-Fetch-Mode", "no-cors")
	req.Header.Set("Sec-Fetch-Site", "cross-site")

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("download WAA interpreter: %w", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return "", fmt.Errorf("read WAA interpreter: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download WAA interpreter HTTP %d", resp.StatusCode)
	}
	if actual := waa.InterpreterHash(data); actual != challenge.InterpreterHash {
		return "", fmt.Errorf("WAA interpreter digest mismatch expected=%s actual=%s", challenge.InterpreterHash, actual)
	}
	if cachePath != "" {
		if err := os.MkdirAll(cacheDir, 0o755); err == nil {
			_ = os.WriteFile(cachePath, data, 0o644)
		}
	}
	text := string(data)
	actual, _ := waaInterpreterMemCache.LoadOrStore(challenge.InterpreterHash, text)
	return actual.(string), nil
}

func buildWAAHTTPClient(proxyURL string, factory func(string) (*http.Client, error)) (*http.Client, error) {
	if factory != nil {
		return factory(proxyURL)
	}
	transport := &http.Transport{
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	trimmed := strings.TrimSpace(proxyURL)
	if trimmed != "" && trimmed != proxypool.Direct {
		parsed, err := url.Parse(trimmed)
		if err != nil {
			return nil, fmt.Errorf("parse proxy URL: %w", err)
		}
		dialer, err := proxydial.Dialer(parsed)
		if err != nil {
			return nil, err
		}
		transport.DialContext = dialer.DialContext
	}
	return &http.Client{
		Transport: transport,
		Timeout:   waaCreateTimeout,
	}, nil
}

func fetchWAAAsset(parentCtx context.Context, httpClient *http.Client, address, accept, dest string, requireImage bool) bool {
	if strings.TrimSpace(address) == "" || httpClient == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(parentCtx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return false
	}
	req.Header.Set("Accept", accept)
	req.Header.Set("Referer", geminiOrigin+"/")
	req.Header.Set("User-Agent", waaFirefoxUA)
	req.Header.Set("Sec-Fetch-Dest", dest)
	req.Header.Set("Sec-Fetch-Mode", "no-cors")
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	resp, err := httpClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK || len(body) == 0 {
		return false
	}
	if requireImage {
		return strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "image/")
	}
	return true
}

func buildGeminiSAPISIDAuth(cookies []gemini.Cookie, now time.Time) (string, error) {
	stamp := strconv.FormatInt(now.Unix(), 10)
	findCookie := func(name string) string {
		bestPath := -1
		bestVal := ""
		for _, c := range cookies {
			if c.Name != name || c.Value == "" {
				continue
			}
			if c.Expires > 0 && c.Expires <= now.Unix() {
				continue
			}
			if !cookieDomainMatchesHost(c.Domain, "gemini.google.com") {
				continue
			}
			if len(c.Path) > bestPath {
				bestPath = len(c.Path)
				bestVal = c.Value
			}
		}
		return bestVal
	}
	hashOne := func(val string) string {
		sum := sha1.Sum([]byte(stamp + " " + val + " " + geminiOrigin))
		return stamp + "_" + hex.EncodeToString(sum[:])
	}
	items := []struct {
		label string
		name  string
	}{
		{label: "SAPISIDHASH", name: "SAPISID"},
		{label: "SAPISID1PHASH", name: "__Secure-1PAPISID"},
		{label: "SAPISID3PHASH", name: "__Secure-3PAPISID"},
	}
	parts := make([]string, 0, 3)
	for _, it := range items {
		if val := findCookie(it.name); val != "" {
			parts = append(parts, it.label+" "+hashOne(val))
		}
	}
	if len(parts) == 0 {
		return "", errors.New("账号缺少 SAPISID / __Secure-1PAPISID / __Secure-3PAPISID Cookie，无法生成 Waa/Create 授权头")
	}
	return strings.Join(parts, " "), nil
}

func buildCookieHeader(cookies []gemini.Cookie, rawURL string, now time.Time) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	host := strings.ToLower(parsed.Hostname())
	reqPath := parsed.EscapedPath()
	if reqPath == "" {
		reqPath = "/"
	}
	nowUnix := now.Unix()
	type matched struct {
		name string
		val  string
		path string
		idx  int
	}
	items := make([]matched, 0, len(cookies))
	for i, c := range cookies {
		if c.Name == "" {
			continue
		}
		if c.Expires > 0 && c.Expires <= nowUnix {
			continue
		}
		if !cookieDomainMatchesHost(c.Domain, host) {
			continue
		}
		cp := c.Path
		if cp == "" {
			cp = "/"
		}
		if !cookiePathMatches(cp, reqPath) {
			continue
		}
		items = append(items, matched{name: c.Name, val: c.Value, path: cp, idx: i})
	}
	sort.SliceStable(items, func(i, j int) bool {
		if len(items[i].path) == len(items[j].path) {
			return items[i].idx < items[j].idx
		}
		return len(items[i].path) > len(items[j].path)
	})
	parts := make([]string, 0, len(items))
	for _, it := range items {
		parts = append(parts, it.name+"="+it.val)
	}
	return strings.Join(parts, "; ")
}

func buildDocumentCookieString(cookies []gemini.Cookie, pageURL string, now time.Time) string {
	visible := make([]gemini.Cookie, 0, len(cookies))
	for _, c := range cookies {
		if c.HTTPOnly {
			continue
		}
		visible = append(visible, c)
	}
	return buildCookieHeader(visible, pageURL, now)
}

func cookieDomainMatchesHost(domain, host string) bool {
	d := strings.ToLower(strings.TrimSpace(domain))
	h := strings.ToLower(strings.TrimSpace(host))
	if d == "" || h == "" {
		return false
	}
	if strings.HasPrefix(d, ".") {
		trimmed := d[1:]
		return h == trimmed || strings.HasSuffix(h, d)
	}
	return h == d
}

func cookiePathMatches(cookiePath, reqPath string) bool {
	if cookiePath == "" || cookiePath == "/" {
		return true
	}
	if reqPath == cookiePath {
		return true
	}
	if strings.HasPrefix(reqPath, cookiePath) {
		if strings.HasSuffix(cookiePath, "/") || reqPath[len(cookiePath)] == '/' {
			return true
		}
	}
	return false
}

func parseWAAResponseCookies(respCookies []*http.Cookie) []gemini.Cookie {
	if len(respCookies) == 0 {
		return nil
	}
	out := make([]gemini.Cookie, 0, len(respCookies))
	for _, c := range respCookies {
		if c == nil || c.Name == "" || c.Value == "" || c.MaxAge < 0 {
			continue
		}
		domain := strings.TrimSpace(c.Domain)
		if domain == "" {
			domain = ".google.com"
		}
		path := strings.TrimSpace(c.Path)
		if path == "" {
			path = "/"
		}
		var expires int64 = -1
		if !c.Expires.IsZero() {
			expires = c.Expires.Unix()
		}
		out = append(out, gemini.Cookie{
			Name:     c.Name,
			Value:    c.Value,
			Domain:   domain,
			Path:     path,
			Expires:  expires,
			HTTPOnly: c.HttpOnly,
			Secure:   c.Secure,
		})
	}
	return out
}

func buildGeminiWAAProfile(accountID, pageURL string, cookies []gemini.Cookie) waa.Profile {
	sum := sha256.Sum256([]byte("gemini-waa-profile:" + accountID))
	type screenPreset struct {
		w, h, aw, ah int
	}
	presets := [...]screenPreset{
		{1920, 1080, 1920, 1040},
		{2560, 1440, 2560, 1400},
		{1680, 1050, 1680, 1010},
		{1440, 900, 1440, 860},
	}
	sc := presets[int(sum[0])%len(presets)]
	cores := []int{4, 8, 12, 16}[int(sum[1])%4]
	innerW := sc.aw - 24
	innerH := sc.ah - 120
	now := time.Now()
	navStart := now.Add(-1200 * time.Millisecond)

	return waa.Profile{
		PageURL:         pageURL,
		Locale:          "en-US",
		TimeZone:        "UTC",
		HasFocus:        true,
		NavigationStart: navStart,
		DOMLoading:      180,
		FrameRate:       60,
		HistoryLength:   2,
		MediaInputs:     []string{"audioinput"},
		Navigator: map[string]any{
			"userAgent":            waaFirefoxUA,
			"platform":             "Win32",
			"language":             "en-US",
			"languages":            []string{"en-US", "en"},
			"hardwareConcurrency":  cores,
			"doNotTrack":           "unspecified",
			"globalPrivacyControl": false,
		},
		Screen: map[string]any{
			"width":       sc.w,
			"height":      sc.h,
			"availWidth":  sc.aw,
			"availHeight": sc.ah,
			"availLeft":   0,
			"availTop":    0,
			"colorDepth":  24,
			"pixelDepth":  24,
		},
		Window: map[string]any{
			"outerWidth":       sc.aw,
			"outerHeight":      sc.ah,
			"innerWidth":       innerW,
			"innerHeight":      innerH,
			"screenX":          0,
			"screenY":          0,
			"screenLeft":       0,
			"screenTop":        0,
			"devicePixelRatio": 1,
			"mozInnerScreenX":  12,
			"mozInnerScreenY":  96,
		},
		Document: map[string]any{
			"cookie":       buildDocumentCookieString(cookies, pageURL, now),
			"lastModified": now.UTC().Format("01/02/2006 15:04:05"),
		},
		Navigation: map[string]any{
			"domContentLoadedEventEnd": 480,
			"loadEventEnd":             850,
		},
	}
}

func shortHash(h string) string {
	if len(h) <= 12 {
		return h
	}
	return h[:12]
}
