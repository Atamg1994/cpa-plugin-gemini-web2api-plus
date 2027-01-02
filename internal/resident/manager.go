package resident

import (
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

const (
	// WorkerModeOff 关闭常驻工作池，请求以纯 Go 无 BotGuard 模式直发。
	WorkerModeOff = "off"
	// WorkerModeWAA 进程内 SpiderMonkey WAA 引擎（~30-60MB 内存，零 Chrome 进程，实时签发 waa-pa BotGuard 证明）。
	WorkerModeWAA = "waa"
	// WorkerModeBrowser 共享本机无头 Chrome/Chromium 常驻池（CDP 隔离 BrowserContext + 原生 HTTP/3）。
	WorkerModeBrowser = "browser"

	// DefaultWarmWorkers 默认预热所有就绪账号（-1）。
	DefaultWarmWorkers = -1
	// DefaultWarmStartupConcurrency 默认启动预热并发上限。
	DefaultWarmStartupConcurrency = 2
)

// NormalizeWorkerMode 将配置字符串与旧版 resident_browser 布尔项统一归一化为 "waa" | "browser" | "off"。
// 当 raw 为空且 legacyResidentBrowser 为假时返回 defaultMode（未指定默认时回落 "off"）。
func NormalizeWorkerMode(raw string, legacyResidentBrowser bool, defaultMode string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "waa", "spidermonkey", "in-process", "inprocess", "vm":
		return WorkerModeWAA
	case "browser", "chrome", "chromium", "cdp":
		return WorkerModeBrowser
	case "off", "none", "false", "disabled", "0":
		return WorkerModeOff
	case "":
		if legacyResidentBrowser {
			return WorkerModeBrowser
		}
		if d := strings.ToLower(strings.TrimSpace(defaultMode)); d == WorkerModeWAA || d == WorkerModeBrowser || d == WorkerModeOff {
			return d
		}
		return WorkerModeOff
	default:
		if d := strings.ToLower(strings.TrimSpace(defaultMode)); d == WorkerModeWAA || d == WorkerModeBrowser || d == WorkerModeOff {
			return d
		}
		return WorkerModeOff
	}
}

// ManagerOptions 定义统一常驻 Worker 池的模式、预热配额、活跃上限、启动并发、WAA 分片与缓存目录。
type ManagerOptions struct {
	Mode                   string
	WarmWorkers            int
	MaxActiveWorkers       int
	WarmStartupConcurrency int
	WAAShards              int
	CacheDir               string
	ChromePath             string
}

// Manager 统一管理 "waa"（进程内 SpiderMonkey）与 "browser"（无头 Chrome）两种常驻 Worker 后端，支持运行期热切换。
type Manager struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.RWMutex
	closed  bool
	opts    ManagerOptions
	waa     *waaPool
	browser *Pool
}

// NewManager 创建统一常驻 Worker 管理器。
func NewManager(parentCtx context.Context, opts ManagerOptions) *Manager {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	opts = normalizeManagerOptions(opts)
	ctx, cancel := context.WithCancel(parentCtx)
	m := &Manager{
		ctx:    ctx,
		cancel: cancel,
		opts:   opts,
	}
	switch opts.Mode {
	case WorkerModeWAA:
		m.waa = newWAAPool(ctx, waaPoolOptions{
			WarmWorkers:            opts.WarmWorkers,
			MaxActiveWorkers:       opts.MaxActiveWorkers,
			WarmStartupConcurrency: opts.WarmStartupConcurrency,
			WAAShards:              opts.WAAShards,
			CacheDir:               opts.CacheDir,
		})
	case WorkerModeBrowser:
		m.browser = NewPool(ctx, PoolOptions{
			Enabled:    true,
			ChromePath: opts.ChromePath,
		})
	}
	return m
}

func normalizeManagerOptions(opts ManagerOptions) ManagerOptions {
	opts.Mode = NormalizeWorkerMode(opts.Mode, false, WorkerModeOff)
	if opts.WarmStartupConcurrency <= 0 {
		opts.WarmStartupConcurrency = DefaultWarmStartupConcurrency
	}
	if opts.MaxActiveWorkers < 0 {
		opts.MaxActiveWorkers = 0
	}
	if opts.WarmWorkers < -1 {
		opts.WarmWorkers = -1
	}
	opts.CacheDir = strings.TrimSpace(opts.CacheDir)
	opts.ChromePath = strings.TrimSpace(opts.ChromePath)
	return opts
}

// Mode 返回当前生效的常驻 Worker 模式（"waa" | "browser" | "off"）。
func (m *Manager) Mode() string {
	if m == nil {
		return WorkerModeOff
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return WorkerModeOff
	}
	return m.opts.Mode
}

// Enabled 返回常驻 Worker 池当前是否处于启用状态（waa 或 browser）。
func (m *Manager) Enabled() bool {
	mode := m.Mode()
	return mode == WorkerModeWAA || mode == WorkerModeBrowser
}

// Configure 运行期更新常驻 Worker 配置；切换后端模式时自动无损销毁旧后端实例。
func (m *Manager) Configure(opts ManagerOptions) {
	if m == nil {
		return
	}
	opts = normalizeManagerOptions(opts)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	prevMode := m.opts.Mode
	m.opts = opts

	var closeWAA *waaPool
	var closeBrowser *Pool

	switch opts.Mode {
	case WorkerModeOff:
		closeWAA, m.waa = m.waa, nil
		closeBrowser, m.browser = m.browser, nil
	case WorkerModeWAA:
		closeBrowser, m.browser = m.browser, nil
		waaOpts := waaPoolOptions{
			WarmWorkers:            opts.WarmWorkers,
			MaxActiveWorkers:       opts.MaxActiveWorkers,
			WarmStartupConcurrency: opts.WarmStartupConcurrency,
			WAAShards:              opts.WAAShards,
			CacheDir:               opts.CacheDir,
		}
		if m.waa == nil || prevMode != WorkerModeWAA {
			closeWAA = m.waa
			m.waa = newWAAPool(m.ctx, waaOpts)
		} else {
			m.waa.Configure(waaOpts)
		}
	case WorkerModeBrowser:
		closeWAA, m.waa = m.waa, nil
		if m.browser == nil || prevMode != WorkerModeBrowser {
			closeBrowser = m.browser
			m.browser = NewPool(m.ctx, PoolOptions{
				Enabled:    true,
				ChromePath: opts.ChromePath,
			})
		} else {
			m.browser.Configure(PoolOptions{
				Enabled:    true,
				ChromePath: opts.ChromePath,
			})
		}
	}
	m.mu.Unlock()

	if closeWAA != nil {
		closeWAA.Close()
	}
	if closeBrowser != nil {
		closeBrowser.Close()
	}
}

// Attach 按当前模式将就绪账号接入常驻 Worker 池，返回实现 gemini.ResidentRuntime 的运行时句柄。
func (m *Manager) Attach(ctx context.Context, cfg AccountConfig) (gemini.ResidentRuntime, error) {
	if m == nil {
		return nil, errors.New("resident manager is nil")
	}
	m.mu.RLock()
	mode := m.opts.Mode
	waaP := m.waa
	browserP := m.browser
	closed := m.closed
	m.mu.RUnlock()

	if closed || mode == WorkerModeOff {
		return nil, errors.New("resident worker pool is disabled")
	}
	switch mode {
	case WorkerModeWAA:
		if waaP == nil {
			return nil, errors.New("waa resident pool not initialized")
		}
		return waaP.Attach(ctx, cfg)
	case WorkerModeBrowser:
		if browserP == nil {
			return nil, errors.New("browser resident pool not initialized")
		}
		return browserP.Attach(ctx, cfg)
	default:
		return nil, errors.New("unsupported resident worker mode")
	}
}

// Detach 热卸载指定账号的常驻会话。
func (m *Manager) Detach(accountID string, target gemini.ResidentRuntime) {
	if m == nil || strings.TrimSpace(accountID) == "" {
		return
	}
	m.mu.RLock()
	waaP := m.waa
	browserP := m.browser
	m.mu.RUnlock()

	if waaP != nil {
		waaP.Detach(accountID, target)
	}
	if browserP != nil {
		var browserTarget *AccountSession
		if s, ok := target.(*AccountSession); ok {
			browserTarget = s
		}
		browserP.Detach(accountID, browserTarget)
	}
}

// StopAll 停止全部常驻会话与后台资源（不永久关闭 Manager，可供 Pause/Resume 使用）。
func (m *Manager) StopAll() {
	if m == nil {
		return
	}
	m.mu.RLock()
	waaP := m.waa
	browserP := m.browser
	m.mu.RUnlock()

	if waaP != nil {
		waaP.StopAll()
	}
	if browserP != nil {
		browserP.StopAll()
	}
}

// Close 永久关闭常驻 Worker 管理器并释放全部 WAA VM 与 Chrome 进程资源。
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	waaP := m.waa
	browserP := m.browser
	m.waa = nil
	m.browser = nil
	m.mu.Unlock()

	m.cancel()
	if waaP != nil {
		waaP.Close()
	}
	if browserP != nil {
		browserP.Close()
	}
}

// Status 返回当前活跃后端（或 off 模式）的统一状态总览。
func (m *Manager) Status() PoolStatus {
	if m == nil {
		return PoolStatus{Mode: WorkerModeOff, Accounts: []AccountStatus{}}
	}
	m.mu.RLock()
	opts := m.opts
	waaP := m.waa
	browserP := m.browser
	closed := m.closed
	m.mu.RUnlock()

	if closed || opts.Mode == WorkerModeOff {
		return PoolStatus{
			Mode:                   WorkerModeOff,
			Enabled:                false,
			Running:                false,
			WarmWorkers:            opts.WarmWorkers,
			MaxActiveWorkers:       opts.MaxActiveWorkers,
			WarmStartupConcurrency: opts.WarmStartupConcurrency,
			Accounts:               []AccountStatus{},
		}
	}
	if opts.Mode == WorkerModeWAA && waaP != nil {
		return waaP.Status()
	}
	if opts.Mode == WorkerModeBrowser && browserP != nil {
		st := browserP.Status()
		st.Mode = WorkerModeBrowser
		st.WarmWorkers = opts.WarmWorkers
		st.MaxActiveWorkers = opts.MaxActiveWorkers
		st.WarmStartupConcurrency = opts.WarmStartupConcurrency
		st.ActiveWorkers = st.AccountsTotal
		for i := range st.Accounts {
			st.Accounts[i].Backend = WorkerModeBrowser
		}
		return st
	}
	return PoolStatus{Mode: opts.Mode, Accounts: []AccountStatus{}}
}
