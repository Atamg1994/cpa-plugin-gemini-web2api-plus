// Package resident 提供“账号热加载常驻模拟客户端”运行池：
// 共享单一本机无头 Chrome/Chromium 进程（严格零下载，Windows Job Object / Unix 进程组自动回收），
// 为每个就绪账号动态热加载隔离的 CDP BrowserContext（独立代理、独立 Cookie、独立 gemini.google.com/app 常驻页），
// 实时提供 Google 原生 waa-pa BotGuard 签名与浏览器原生 HTTP/3 processSession 传输，并在账号停用/删号/改代理时即时热卸载。
package resident

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/chromeauth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// PoolOptions 控制常驻浏览器池的开关与本机 Chrome 路径覆盖。
type PoolOptions struct {
	Enabled    bool
	ChromePath string
}

// PoolStatus 是常驻工作池与所有已热加载账号的运行状态总览。
type PoolStatus struct {
	Mode                   string          `json:"mode"`
	Enabled                bool            `json:"enabled"`
	Running                bool            `json:"running"`
	WarmWorkers            int             `json:"warm_workers"`
	MaxActiveWorkers       int             `json:"max_active_workers"`
	WarmStartupConcurrency int             `json:"warm_startup_concurrency"`
	WAAShards              int             `json:"waa_shards,omitempty"`
	ActiveWorkers          int             `json:"active_workers"`
	StandbyWorkers         int             `json:"standby_workers"`
	ChromeBinary           string          `json:"chrome_binary,omitempty"`
	PID                    int             `json:"pid,omitempty"`
	AccountsTotal          int             `json:"accounts_total"`
	AccountsReady          int             `json:"accounts_ready"`
	BotGuardReady          int             `json:"botguard_ready"`
	LastError              string          `json:"last_error,omitempty"`
	Accounts               []AccountStatus `json:"accounts"`
}

// Pool 管理共享无头 Chrome 进程以及每个账号的隔离常驻 BrowserContext。
type Pool struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.RWMutex
	enabled    bool
	chromePath string
	closed     bool
	lastError  string
	sessions   map[string]*AccountSession

	browserMu   sync.Mutex
	chromeBin   string
	cmd         *exec.Cmd
	proc        procHandle
	userDataDir string
	debugPort   int
	cdp         *cdpClient
	pid         int
	procExited  *atomic.Bool
	waitDone    chan struct{}
}

// NewPool 创建常驻模拟客户端池（懒启动，首个账号热加载时才拉起共享无头 Chrome）。
func NewPool(parentCtx context.Context, opts PoolOptions) *Pool {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(parentCtx)
	return &Pool{
		ctx:        ctx,
		cancel:     cancel,
		enabled:    opts.Enabled,
		chromePath: strings.TrimSpace(opts.ChromePath),
		sessions:   make(map[string]*AccountSession),
	}
}

// Enabled 返回常驻浏览器池当前是否启用。
func (p *Pool) Enabled() bool {
	if p == nil {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.enabled && !p.closed
}

// Configure 运行期更新开关与本机 Chrome 路径；关闭时立即热卸载全部常驻会话并停止 Chrome 进程。
func (p *Pool) Configure(opts PoolOptions) {
	if p == nil {
		return
	}
	p.mu.Lock()
	prevEnabled := p.enabled
	prevPath := p.chromePath
	p.enabled = opts.Enabled
	p.chromePath = strings.TrimSpace(opts.ChromePath)
	p.mu.Unlock()

	if !opts.Enabled && prevEnabled {
		p.StopAll()
		return
	}
	if opts.Enabled && prevEnabled && prevPath != strings.TrimSpace(opts.ChromePath) {
		// Binary override changed: restart browser cleanly; active sessions will be reattached by callers or watcher.
		p.StopAll()
	}
}

// Attach 为指定账号热加载一个独立的隔离 BrowserContext 并预热 gemini.google.com/app 与 WAA 虚拟机。
// 若同账号已有旧会话，会先无损卸载旧会话。
func (p *Pool) Attach(ctx context.Context, cfg AccountConfig) (*AccountSession, error) {
	if p == nil || !p.Enabled() {
		return nil, errors.New("resident browser pool is disabled")
	}
	if strings.TrimSpace(cfg.AccountID) == "" {
		return nil, errors.New("resident attach requires account_id")
	}

	cdp, err := p.ensureBrowser(ctx)
	if err != nil {
		p.setLastError(err)
		return nil, err
	}

	session := newAccountSession(p, p.ctx, cfg)

	p.mu.Lock()
	if p.closed || !p.enabled {
		p.mu.Unlock()
		session.Close()
		return nil, errors.New("resident browser pool stopped")
	}
	prev := p.sessions[cfg.AccountID]
	p.sessions[cfg.AccountID] = session
	p.mu.Unlock()

	if prev != nil {
		prev.Close()
	}

	if err := session.start(ctx, cdp); err != nil {
		// Keep session registered only if it wasn't replaced and context wasn't canceled; otherwise clean up.
		p.mu.Lock()
		if p.sessions[cfg.AccountID] == session && (ctx.Err() != nil || p.closed || !p.enabled) {
			delete(p.sessions, cfg.AccountID)
		}
		p.mu.Unlock()
		if ctx.Err() != nil || p.closed || !p.enabled {
			session.Close()
		}
		return session, err
	}
	p.setLastError(nil)
	return session, nil
}

// Detach 热卸载指定账号的常驻会话；当 target 非 nil 时仅在其仍为当前登记会话时卸载，避免并发替换误删新会话。
func (p *Pool) Detach(accountID string, target *AccountSession) {
	if p == nil || strings.TrimSpace(accountID) == "" {
		return
	}
	p.mu.Lock()
	cur := p.sessions[accountID]
	if cur == nil || (target != nil && cur != target) {
		p.mu.Unlock()
		return
	}
	delete(p.sessions, accountID)
	p.mu.Unlock()

	cur.Close()
}

// StopAll 热卸载全部账号会话并停止共享无头 Chrome 进程（用于 Pause 或动态关闭常驻模式），不永久关闭 Pool。
func (p *Pool) StopAll() {
	if p == nil {
		return
	}
	p.mu.Lock()
	sessions := make([]*AccountSession, 0, len(p.sessions))
	for id, s := range p.sessions {
		sessions = append(sessions, s)
		delete(p.sessions, id)
	}
	p.mu.Unlock()

	for _, s := range sessions {
		s.Close()
	}
	p.stopBrowser()
}

// Close 永久关闭常驻池，销毁全部隔离上下文并回收共享 Chrome 进程树与临时目录。
func (p *Pool) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.enabled = false
	p.mu.Unlock()

	p.cancel()
	p.StopAll()
}

// Status 返回常驻浏览器池与所有账号的实时状态快照。
func (p *Pool) Status() PoolStatus {
	if p == nil {
		return PoolStatus{Accounts: []AccountStatus{}}
	}
	p.mu.RLock()
	enabled := p.enabled && !p.closed
	lastErr := p.lastError
	chromePath := p.chromePath
	sessions := make([]*AccountSession, 0, len(p.sessions))
	for _, s := range p.sessions {
		sessions = append(sessions, s)
	}
	p.mu.RUnlock()

	p.browserMu.Lock()
	running := p.cdp != nil && p.procExited != nil && !p.procExited.Load()
	chromeBin := p.chromeBin
	pid := p.pid
	p.browserMu.Unlock()

	if chromeBin == "" && enabled {
		chromeBin = chromeauth.FindLocalChromeBinaryWithOverride(chromePath)
	}

	accounts := make([]AccountStatus, 0, len(sessions))
	readyCount := 0
	bgReadyCount := 0
	for _, s := range sessions {
		st := s.Status()
		if st.State == "ready" {
			readyCount++
		}
		if st.BotGuardReady {
			bgReadyCount++
		}
		accounts = append(accounts, st)
	}
	sort.Slice(accounts, func(i, j int) bool {
		return accounts[i].AccountID < accounts[j].AccountID
	})

	return PoolStatus{
		Enabled:       enabled,
		Running:       running,
		ChromeBinary:  chromeBin,
		PID:           pid,
		AccountsTotal: len(accounts),
		AccountsReady: readyCount,
		BotGuardReady: bgReadyCount,
		LastError:     lastErr,
		Accounts:      accounts,
	}
}

func (p *Pool) setLastError(err error) {
	p.mu.Lock()
	if err != nil {
		p.lastError = err.Error()
	} else {
		p.lastError = ""
	}
	p.mu.Unlock()
}

func (p *Pool) ensureBrowser(ctx context.Context) (*cdpClient, error) {
	p.browserMu.Lock()
	defer p.browserMu.Unlock()

	if !p.Enabled() {
		return nil, errors.New("resident browser pool is disabled")
	}
	if p.cdp != nil && p.procExited != nil && !p.procExited.Load() {
		select {
		case <-p.cdp.Done():
			p.stopBrowserLocked()
		default:
			return p.cdp, nil
		}
	}
	p.stopBrowserLocked()

	p.mu.RLock()
	overridePath := p.chromePath
	p.mu.RUnlock()

	chromeBin := chromeauth.FindLocalChromeBinaryWithOverride(overridePath)
	if chromeBin == "" {
		return nil, errors.New("未检测到本机 Chrome / Chromium / Edge / Brave（插件不会自动下载，请本机安装或配置 chrome_path）")
	}

	port, err := pickFreePort()
	if err != nil {
		return nil, fmt.Errorf("分配常驻浏览器调试端口失败: %w", err)
	}
	userDataDir, err := os.MkdirTemp("", "gemini-web2api-resident-*")
	if err != nil {
		return nil, fmt.Errorf("创建常驻浏览器临时目录失败: %w", err)
	}

	args := []string{
		"--headless=new",
		fmt.Sprintf("--remote-debugging-port=%d", port),
		"--remote-debugging-address=127.0.0.1",
		"--user-data-dir=" + userDataDir,
		"--no-first-run",
		"--no-default-browser-check",
		"--disable-blink-features=AutomationControlled",
		"--disable-background-timer-throttling",
		"--disable-renderer-backgrounding",
		"--disable-backgrounding-occluded-windows",
		"--disable-ipc-flooding-protection",
		"--disable-features=Translate,OptimizationHints,MediaRouter,DialMediaRouteProvider,CalculateNativeWinOcclusion,EnableBoundSessionCredentials,DeviceBoundSessions,PersistDeviceBoundSessions,EnableChromeRefreshTokenBinding",
		"--disable-extensions",
		"--disable-component-extensions-with-background-pages",
		"--disable-sync",
		"--mute-audio",
		"--window-size=1400,900",
	}
	if needsNoSandboxFlag() {
		args = append(args, "--no-sandbox")
	}
	args = append(args, "about:blank")

	cmd := exec.Command(chromeBin, args...)
	configureResidentProcess(cmd)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		_ = os.RemoveAll(userDataDir)
		return nil, fmt.Errorf("启动常驻无头 Chrome 失败: %w", err)
	}
	proc := attachResidentProcess(cmd)

	exited := &atomic.Bool{}
	waitDone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		exited.Store(true)
		close(waitDone)
	}()

	wsURL, err := waitBrowserWSURL(ctx, port, exited, &stderr)
	if err != nil {
		terminateResidentProcess(cmd, proc)
		releaseResidentProcess(proc)
		select {
		case <-waitDone:
		case <-time.After(2 * time.Second):
		}
		_ = os.RemoveAll(userDataDir)
		return nil, err
	}

	cdp, err := dialCDP(ctx, wsURL)
	if err != nil {
		terminateResidentProcess(cmd, proc)
		releaseResidentProcess(proc)
		select {
		case <-waitDone:
		case <-time.After(2 * time.Second):
		}
		_ = os.RemoveAll(userDataDir)
		return nil, fmt.Errorf("连接常驻浏览器 CDP 失败: %w", err)
	}

	p.chromeBin = chromeBin
	p.cmd = cmd
	p.proc = proc
	p.userDataDir = userDataDir
	p.debugPort = port
	p.cdp = cdp
	p.pid = cmd.Process.Pid
	p.procExited = exited
	p.waitDone = waitDone

	logging.Info(logging.SourceService, "常驻模拟客户端共享浏览器已启动", "PID", p.pid, "端口", port, "路径", chromeBin)
	go p.watchBrowser(cdp)
	return cdp, nil
}

func (p *Pool) watchBrowser(cdp *cdpClient) {
	select {
	case <-cdp.Done():
	case <-p.ctx.Done():
		return
	}
	if !p.Enabled() {
		return
	}
	p.browserMu.Lock()
	isCurrent := p.cdp == cdp
	if isCurrent {
		p.stopBrowserLocked()
	}
	p.browserMu.Unlock()
	if !isCurrent {
		return
	}

	p.mu.RLock()
	active := make([]*AccountSession, 0, len(p.sessions))
	for _, s := range p.sessions {
		active = append(active, s)
	}
	p.mu.RUnlock()

	if len(active) == 0 {
		return
	}

	logging.Warn(logging.SourceService, "常驻共享浏览器异常断开，3 秒后自动拉起并重连全部账号", "账号数", len(active))
	for _, s := range active {
		s.transportReady.Store(false)
		s.botguardReady.Store(false)
		s.failAllStreams(errCDPClosed)
		s.setState("reconnecting", errCDPClosed)
	}

	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case <-p.ctx.Done():
		return
	case <-timer.C:
	}

	if !p.Enabled() {
		return
	}
	for _, s := range active {
		s.triggerReload()
	}
}

func (p *Pool) stopBrowser() {
	p.browserMu.Lock()
	defer p.browserMu.Unlock()
	p.stopBrowserLocked()
}

func (p *Pool) stopBrowserLocked() {
	cdp := p.cdp
	cmd := p.cmd
	proc := p.proc
	waitDone := p.waitDone
	exited := p.procExited
	userDataDir := p.userDataDir

	var zeroProc procHandle
	p.cdp = nil
	p.cmd = nil
	p.proc = zeroProc
	p.waitDone = nil
	p.procExited = nil
	p.userDataDir = ""
	p.debugPort = 0
	p.pid = 0

	if cdp != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
		_ = cdp.Call(ctx, "", "Browser.close", nil, nil)
		cancel()
		_ = cdp.Close()
	}

	if waitDone != nil {
		select {
		case <-waitDone:
		case <-time.After(1500 * time.Millisecond):
			if exited == nil || !exited.Load() {
				terminateResidentProcess(cmd, proc)
			}
			select {
			case <-waitDone:
			case <-time.After(2 * time.Second):
			}
		}
	} else if cmd != nil {
		terminateResidentProcess(cmd, proc)
	}
	releaseResidentProcess(proc)

	if userDataDir != "" {
		for range 8 {
			if os.RemoveAll(userDataDir) == nil {
				break
			}
			time.Sleep(150 * time.Millisecond)
		}
	}
}

func pickFreePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || addr.Port <= 0 {
		return 0, errors.New("failed to allocate free localhost port")
	}
	return addr.Port, nil
}

func waitBrowserWSURL(ctx context.Context, port int, exited *atomic.Bool, stderr *bytes.Buffer) (string, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/json/version", port)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if exited != nil && exited.Load() {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				return "", fmt.Errorf("常驻无头 Chrome 启动后立即退出: %s", msg)
			}
			return "", errors.New("常驻无头 Chrome 启动后立即退出")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err == nil {
			resp, err := client.Do(req)
			if err == nil {
				var ver struct {
					WebSocketDebuggerURL string `json:"webSocketDebuggerUrl"`
				}
				decErr := json.NewDecoder(resp.Body).Decode(&ver)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK && decErr == nil && ver.WebSocketDebuggerURL != "" {
					return ver.WebSocketDebuggerURL, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return "", errors.New("等待常驻无头 Chrome 调试端口就绪超时")
}
