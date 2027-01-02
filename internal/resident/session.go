package resident

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxydial"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
)

const (
	residentStreamBinding = "__cpaStreamPush"
	residentWarmupTimeout = 35 * time.Second
	residentHealthPeriod  = 2 * time.Minute
)

var (
	errSessionNotReady = errors.New("resident account session not ready")
	errSessionClosed   = errors.New("resident account session closed")
	errTargetCrashed   = errors.New("resident page target crashed")
)

// AccountConfig 描述单个账号接入常驻模拟客户端池所需的隔离配置与双向 Cookie 回调。
type AccountConfig struct {
	AccountID        string
	ProxyURL         string
	ClientProfile    string
	AuthUser         int
	Cookies          func() []gemini.Cookie
	OnCookiesUpdated func([]gemini.Cookie)
}

// AccountStatus 是单个常驻账号会话的可观测状态快照。
type AccountStatus struct {
	AccountID      string     `json:"account_id"`
	Backend        string     `json:"backend,omitempty"`
	State          string     `json:"state"`
	Proxy          string     `json:"proxy,omitempty"`
	ClientProfile  string     `json:"client_profile"`
	BotGuardReady  bool       `json:"botguard_ready"`
	TransportReady bool       `json:"transport_ready"`
	SignCount      int64      `json:"sign_count"`
	SignErrors     int64      `json:"sign_errors"`
	LastSignMs     int64      `json:"last_sign_ms"`
	StreamCount    int64      `json:"stream_count"`
	LastReadyAt    *time.Time `json:"last_ready_at,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
}

type bridgeHealth struct {
	Host          string `json:"host"`
	Path          string `json:"path"`
	SignedIn      bool   `json:"signedIn"`
	HasWiz        bool   `json:"hasWiz"`
	Email         string `json:"email"`
	HasNamespace  bool   `json:"hasNamespace"`
	HasWaa        bool   `json:"hasWaa"`
	WaaClientKey  string `json:"waaClientKey"`
	WaaFactoryKey string `json:"waaFactoryKey"`
	SnapshotKey   string `json:"snapshotKey"`
	ActiveStreams int    `json:"activeStreams"`
}

type bridgeSignResult struct {
	OK        bool   `json:"ok"`
	Response  string `json:"response"`
	Salt      string `json:"salt"`
	ElapsedMs int64  `json:"elapsedMs"`
	Error     string `json:"error"`
}

type bridgeOpenResult struct {
	OK         bool   `json:"ok"`
	Status     int    `json:"status"`
	GSessionID string `json:"gsessionid"`
	Body       string `json:"body"`
	Error      string `json:"error"`
}

type bridgeSendResult struct {
	OK     bool   `json:"ok"`
	Status int    `json:"status"`
	Error  string `json:"error"`
}

type bridgeStreamEvent struct {
	ID     string `json:"id"`
	Type   string `json:"type"`
	Data   string `json:"data"`
	Status int    `json:"status"`
	Err    string `json:"err"`
}

type cdpCookieParam struct {
	Name     string  `json:"name"`
	Value    string  `json:"value"`
	URL      string  `json:"url,omitempty"`
	Domain   string  `json:"domain,omitempty"`
	Path     string  `json:"path,omitempty"`
	Secure   bool    `json:"secure,omitempty"`
	HTTPOnly bool    `json:"httpOnly,omitempty"`
	SameSite string  `json:"sameSite,omitempty"`
	Expires  float64 `json:"expires,omitempty"`
}

type cdpCookie struct {
	Name     string  `json:"name"`
	Value    string  `json:"value"`
	Domain   string  `json:"domain"`
	Path     string  `json:"path"`
	Expires  float64 `json:"expires"`
	HTTPOnly bool    `json:"httpOnly"`
	Secure   bool    `json:"secure"`
	SameSite string  `json:"sameSite"`
}

// AccountSession 是单个账号在共享无头 Chrome 内独占的隔离 BrowserContext 常驻会话。
// 它同时实现 gemini.ResidentRuntime 与 gemini.ResidentChannelTransport。
type AccountSession struct {
	pool *Pool
	cfg  AccountConfig

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu               sync.RWMutex
	cdp              *cdpClient
	browserContextID string
	targetID         string
	sessionID        string
	unsub            func()
	proxyRelay       *proxydial.Relay
	state            string
	lastReadyAt      *time.Time
	lastError        string
	lastPushedSig    string
	closed           bool

	transportReady atomic.Bool
	botguardReady  atomic.Bool
	signCount      atomic.Int64
	signErrors     atomic.Int64
	lastSignMs     atomic.Int64
	streamCount    atomic.Int64
	streamSeq      atomic.Uint64

	streamsMu sync.Mutex
	streams   map[string]*residentStream

	// recoverMu 避免多个健康检查/崩溃事件并发重建同一会话
	recoverMu sync.Mutex
}

func newAccountSession(pool *Pool, parentCtx context.Context, cfg AccountConfig) *AccountSession {
	ctx, cancel := context.WithCancel(parentCtx)
	return &AccountSession{
		pool:    pool,
		cfg:     cfg,
		ctx:     ctx,
		cancel:  cancel,
		done:    make(chan struct{}),
		state:   "warming",
		streams: make(map[string]*residentStream),
	}
}

func (s *AccountSession) targetURL() string {
	if s.cfg.AuthUser > 0 {
		return fmt.Sprintf("https://gemini.google.com/u/%d/app", s.cfg.AuthUser)
	}
	return "https://gemini.google.com/app"
}

func (s *AccountSession) setState(state string, err error) {
	s.mu.Lock()
	s.state = state
	if err != nil {
		s.lastError = err.Error()
	} else if state == "ready" {
		now := time.Now()
		s.lastReadyAt = &now
		s.lastError = ""
	}
	s.mu.Unlock()
}

// Status 返回该账号常驻会话的状态快照。
func (s *AccountSession) Status() AccountStatus {
	s.mu.RLock()
	state := s.state
	lastErr := s.lastError
	var lastReady *time.Time
	if s.lastReadyAt != nil {
		cp := *s.lastReadyAt
		lastReady = &cp
	}
	s.mu.RUnlock()
	return AccountStatus{
		AccountID:      s.cfg.AccountID,
		State:          state,
		Proxy:          proxypool.Redact(s.cfg.ProxyURL),
		ClientProfile:  gemini.NormalizeClientProfile(s.cfg.ClientProfile),
		BotGuardReady:  s.botguardReady.Load(),
		TransportReady: s.transportReady.Load(),
		SignCount:      s.signCount.Load(),
		SignErrors:     s.signErrors.Load(),
		LastSignMs:     s.lastSignMs.Load(),
		StreamCount:    s.streamCount.Load(),
		LastReadyAt:    lastReady,
		LastError:      lastErr,
	}
}

// start 创建隔离 BrowserContext、注入 Cookie 并预热 gemini.google.com/app 页面及 WAA 虚拟机。
// 无论首轮预热是否成功，都会启动后台健康与自愈协程（若被关闭或 ctx 取消则立即退出）。
func (s *AccountSession) start(ctx context.Context, cdp *cdpClient) error {
	s.recoverMu.Lock()
	err := s.bootContextLocked(ctx, cdp)
	if err != nil {
		s.setState("error", err)
	}
	s.recoverMu.Unlock()

	if s.ctx.Err() == nil && !s.isClosed() {
		go s.healthLoop()
	} else {
		close(s.done)
	}
	return err
}

func (s *AccountSession) isClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

func (s *AccountSession) bootContextLocked(ctx context.Context, cdp *cdpClient) error {
	s.cleanupContextLocked()
	s.transportReady.Store(false)
	s.botguardReady.Store(false)
	s.setState("warming", nil)

	proxyServer, relay, err := prepareResidentProxy(s.cfg.ProxyURL)
	if err != nil {
		return err
	}

	bcParams := map[string]any{
		"disposeOnDetach": false,
	}
	if proxyServer != "" {
		bcParams["proxyServer"] = proxyServer
	}

	var bcRes struct {
		BrowserContextID string `json:"browserContextId"`
	}
	if err := cdp.Call(ctx, "", "Target.createBrowserContext", bcParams, &bcRes); err != nil {
		if relay != nil {
			_ = relay.Close()
		}
		return fmt.Errorf("create browser context: %w", err)
	}

	var targetRes struct {
		TargetID string `json:"targetId"`
	}
	if err := cdp.Call(ctx, "", "Target.createTarget", map[string]any{
		"url":              "about:blank",
		"browserContextId": bcRes.BrowserContextID,
	}, &targetRes); err != nil {
		_ = disposeBrowserContext(cdp, bcRes.BrowserContextID)
		if relay != nil {
			_ = relay.Close()
		}
		return fmt.Errorf("create page target: %w", err)
	}

	var attachRes struct {
		SessionID string `json:"sessionId"`
	}
	if err := cdp.Call(ctx, "", "Target.attachToTarget", map[string]any{
		"targetId": targetRes.TargetID,
		"flatten":  true,
	}, &attachRes); err != nil {
		_ = closeTarget(cdp, targetRes.TargetID)
		_ = disposeBrowserContext(cdp, bcRes.BrowserContextID)
		if relay != nil {
			_ = relay.Close()
		}
		return fmt.Errorf("attach target: %w", err)
	}

	sid := attachRes.SessionID
	unsub := cdp.Subscribe(sid, s.handleCDPEvent)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		unsub()
		_ = closeTarget(cdp, targetRes.TargetID)
		_ = disposeBrowserContext(cdp, bcRes.BrowserContextID)
		if relay != nil {
			_ = relay.Close()
		}
		return errSessionClosed
	}
	s.cdp = cdp
	s.browserContextID = bcRes.BrowserContextID
	s.targetID = targetRes.TargetID
	s.sessionID = sid
	s.unsub = unsub
	s.proxyRelay = relay
	s.lastPushedSig = ""
	s.mu.Unlock()

	// Enable domains and install stealth + desktop UA + resident bridge + stream binding.
	for _, method := range []string{"Page.enable", "Runtime.enable", "Network.enable"} {
		if err := cdp.Call(ctx, sid, method, nil, nil); err != nil {
			s.cleanupContextLocked()
			return fmt.Errorf("%s: %w", method, err)
		}
	}

	if err := s.applyIdentityOverride(ctx, cdp, sid); err != nil {
		logging.Debug(s.cfg.AccountID, "常驻浏览器 UA 覆盖失败，继续使用默认 UA", "错误", err)
	}

	_ = cdp.Call(ctx, sid, "Page.addScriptToEvaluateOnNewDocument", map[string]any{
		"source": residentStealthScript + "\n" + residentBridgeScript,
	}, nil)
	if err := cdp.Call(ctx, sid, "Runtime.addBinding", map[string]any{
		"name": residentStreamBinding,
	}, nil); err != nil {
		s.cleanupContextLocked()
		return fmt.Errorf("add stream binding: %w", err)
	}

	// Inject account cookies before navigating to gemini.google.com/app.
	if s.cfg.Cookies != nil {
		if cookies := s.cfg.Cookies(); len(cookies) > 0 {
			if err := s.pushCookiesToSession(ctx, cdp, sid, cookies); err != nil {
				s.cleanupContextLocked()
				return fmt.Errorf("inject initial cookies: %w", err)
			}
		}
	}

	if err := s.navigateAndWarmup(ctx, cdp, sid); err != nil {
		s.cleanupContextLocked()
		return err
	}
	return nil
}

func (s *AccountSession) applyIdentityOverride(ctx context.Context, cdp *cdpClient, sid string) error {
	if gemini.NormalizeClientProfile(s.cfg.ClientProfile) != gemini.ClientProfileDesktop {
		return nil
	}
	major := fmt.Sprintf("%d", gemini.DesktopChromiumMajor())
	fullVer := gemini.DesktopChromiumVersion()
	return cdp.Call(ctx, sid, "Emulation.setUserAgentOverride", map[string]any{
		"userAgent":      gemini.DesktopUserAgent(),
		"acceptLanguage": "en-US,en;q=0.9",
		"platform":       "Win32",
		"userAgentMetadata": map[string]any{
			"brands": []map[string]string{
				{"brand": "Not:A-Brand", "version": "8"},
				{"brand": "Chromium", "version": major},
			},
			"fullVersionList": []map[string]string{
				{"brand": "Not:A-Brand", "version": "8.0.0.0"},
				{"brand": "Chromium", "version": fullVer},
			},
			"fullVersion":     fullVer,
			"platform":        "Windows",
			"platformVersion": "10.0.0",
			"architecture":    "x86",
			"model":           "",
			"mobile":          false,
			"bitness":         "64",
			"wow64":           false,
		},
	}, nil)
}

func (s *AccountSession) navigateAndWarmup(ctx context.Context, cdp *cdpClient, sid string) error {
	warmCtx, cancel := context.WithTimeout(ctx, residentWarmupTimeout)
	defer cancel()

	if err := cdp.Call(warmCtx, sid, "Page.navigate", map[string]any{
		"url": s.targetURL(),
	}, nil); err != nil {
		return fmt.Errorf("navigate to gemini app: %w", err)
	}

	started := time.Now()
	var lastHealth bridgeHealth
	var wizReadyAt time.Time

	for {
		select {
		case <-warmCtx.Done():
			if lastHealth.HasWiz {
				// Page is signed in and WIZ is ready even if WAA wasn't discovered yet.
				break
			}
			return fmt.Errorf("warmup timeout (host=%q wiz=%v ns=%v waa=%v): %w",
				lastHealth.Host, lastHealth.HasWiz, lastHealth.HasNamespace, lastHealth.HasWaa, warmCtx.Err())
		case <-time.After(350 * time.Millisecond):
		}

		// Ensure bridge script is installed in the active document (handles fast navigations).
		_ = cdp.Call(warmCtx, sid, "Runtime.evaluate", map[string]any{
			"expression": residentBridgeScript,
		}, nil)

		var h bridgeHealth
		if err := evalJSON(warmCtx, cdp, sid, "window.__cpaResident ? window.__cpaResident.health() : null", false, &h); err != nil {
			continue
		}
		lastHealth = h

		if strings.Contains(h.Host, "accounts.google.com") && time.Since(started) > 6*time.Second {
			return fmt.Errorf("常驻页面被重定向至登录页 (%s)，Cookie 可能已失效", h.Host)
		}
		if h.SignedIn && h.HasWiz {
			if wizReadyAt.IsZero() {
				wizReadyAt = time.Now()
			}
			if h.HasWaa || time.Since(wizReadyAt) > 6*time.Second {
				break
			}
		}
	}

	// Mark transport ready immediately once real gemini.google.com/app is loaded & signed in.
	s.transportReady.Store(true)
	s.syncCookiesFromSession(warmCtx, cdp, sid)

	// Warm up native Google WAA BotGuard VM with one probe snapshot.
	if lastHealth.HasWaa {
		probeCtx, probeCancel := context.WithTimeout(ctx, 15*time.Second)
		tok, elapsed, err := s.signBotGuardInternal(probeCtx, cdp, sid, "warmup", "", "", "")
		probeCancel()
		if err == nil && tok.Response != "" && tok.Salt != "" {
			s.botguardReady.Store(true)
			s.lastSignMs.Store(elapsed)
			logging.Info(s.cfg.AccountID, "常驻模拟客户端已就绪",
				"身份", gemini.NormalizeClientProfile(s.cfg.ClientProfile),
				"WAA", "ready",
				"首签耗时ms", elapsed,
				"预热耗时", time.Since(started).Round(time.Millisecond))
		} else {
			logging.Warn(s.cfg.AccountID, "常驻页面已就绪但 WAA 预热失败，将仅使用浏览器传输并稍后重试 WAA", "原因", err)
		}
	} else {
		logging.Warn(s.cfg.AccountID, "常驻页面已就绪但未发现 WAA 单例，仅启用浏览器传输")
	}

	s.setState("ready", nil)
	return nil
}

func (s *AccountSession) healthLoop() {
	defer close(s.done)

	for {
		interval := residentHealthPeriod
		if !s.transportReady.Load() {
			interval = 30 * time.Second
		}
		timer := time.NewTimer(interval)
		select {
		case <-s.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		cdp, sid := s.activeCDP()
		if cdp == nil || sid == "" {
			if s.pool.Enabled() {
				s.triggerReload()
			}
			continue
		}

		checkCtx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
		s.syncCookiesFromSession(checkCtx, cdp, sid)

		var h bridgeHealth
		err := evalJSON(checkCtx, cdp, sid, "window.__cpaResident ? window.__cpaResident.health() : null", false, &h)
		cancel()

		if err != nil || !h.SignedIn || !h.HasWiz {
			logging.Warn(s.cfg.AccountID, "常驻页面健康检查异常，尝试自动重载", "错误", err, "host", h.Host, "signedIn", h.SignedIn)
			s.triggerReload()
			continue
		}

		if h.HasWaa && !s.botguardReady.Load() {
			probeCtx, probeCancel := context.WithTimeout(s.ctx, 12*time.Second)
			tok, elapsed, signErr := s.signBotGuardInternal(probeCtx, cdp, sid, "warmup", "", "", "")
			probeCancel()
			if signErr == nil && tok.Response != "" && tok.Salt != "" {
				s.botguardReady.Store(true)
				s.lastSignMs.Store(elapsed)
				logging.Info(s.cfg.AccountID, "常驻 WAA 延迟预热成功", "耗时ms", elapsed)
			}
		}
	}
}

func (s *AccountSession) triggerReload() {
	go func() {
		if s.ctx.Err() != nil {
			return
		}
		s.recoverMu.Lock()
		defer s.recoverMu.Unlock()
		if s.ctx.Err() != nil {
			return
		}
		cdp, err := s.pool.ensureBrowser(s.ctx)
		if err != nil {
			s.transportReady.Store(false)
			s.botguardReady.Store(false)
			s.setState("error", err)
			return
		}
		if err := s.bootContextLocked(s.ctx, cdp); err != nil {
			s.setState("error", err)
			logging.Warn(s.cfg.AccountID, "常驻会话重载失败，将在下次健康巡检重试", "错误", err)
		}
	}()
}

func (s *AccountSession) activeCDP() (*cdpClient, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ""
	}
	return s.cdp, s.sessionID
}

// SignBotGuard 实现 gemini.ResidentRuntime：向当前账号的常驻页面请求实时 WAA 签名。
func (s *AccountSession) SignBotGuard(ctx context.Context, prompt, cid, parentRID, parentRCID string) (gemini.BotGuardToken, error) {
	if !s.botguardReady.Load() {
		return gemini.BotGuardToken{}, errSessionNotReady
	}
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" {
		return gemini.BotGuardToken{}, errSessionNotReady
	}
	tok, elapsed, err := s.signBotGuardInternal(ctx, cdp, sid, prompt, cid, parentRID, parentRCID)
	if err != nil {
		s.signErrors.Add(1)
		return gemini.BotGuardToken{}, err
	}
	s.signCount.Add(1)
	s.lastSignMs.Store(elapsed)
	return tok, nil
}

func (s *AccountSession) signBotGuardInternal(ctx context.Context, cdp *cdpClient, sid, prompt, cid, parentRID, parentRCID string) (gemini.BotGuardToken, int64, error) {
	argsJSON, err := json.Marshal([]string{prompt, cid, parentRID, parentRCID})
	if err != nil {
		return gemini.BotGuardToken{}, 0, err
	}
	expr := fmt.Sprintf("window.__cpaResident ? window.__cpaResident.signBotGuard(...%s) : Promise.resolve({ok:false,error:'bridge missing'})", string(argsJSON))
	var res bridgeSignResult
	if err := evalJSON(ctx, cdp, sid, expr, true, &res); err != nil {
		return gemini.BotGuardToken{}, 0, err
	}
	if !res.OK {
		return gemini.BotGuardToken{}, res.ElapsedMs, fmt.Errorf("waa sign failed: %s", res.Error)
	}
	if res.Response == "" || res.Salt == "" {
		return gemini.BotGuardToken{}, res.ElapsedMs, errors.New("waa sign returned incomplete token")
	}
	return gemini.BotGuardToken{Response: res.Response, Salt: res.Salt}, res.ElapsedMs, nil
}

// ChannelTransport 实现 gemini.ResidentRuntime：页面就绪时返回浏览器原生 fetch/HTTP3 通道，未就绪或重载期间返回 nil 以无缝回退 Go 通道。
func (s *AccountSession) ChannelTransport() gemini.ResidentChannelTransport {
	if !s.transportReady.Load() {
		return nil
	}
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" {
		return nil
	}
	return s
}

// Open 实现 gemini.ResidentChannelTransport。
func (s *AccountSession) Open(ctx context.Context, query string) (gemini.ResidentChannelOpenResult, error) {
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" || !s.transportReady.Load() {
		return gemini.ResidentChannelOpenResult{}, errSessionNotReady
	}
	qJSON, _ := json.Marshal(query)
	expr := fmt.Sprintf("window.__cpaResident ? window.__cpaResident.openChannel(%s) : Promise.resolve({ok:false,error:'bridge missing'})", string(qJSON))
	var res bridgeOpenResult
	if err := evalJSON(ctx, cdp, sid, expr, true, &res); err != nil {
		return gemini.ResidentChannelOpenResult{}, err
	}
	if !res.OK {
		return gemini.ResidentChannelOpenResult{}, fmt.Errorf("resident openChannel: %s", res.Error)
	}
	return gemini.ResidentChannelOpenResult{
		Status:     res.Status,
		GSessionID: res.GSessionID,
		Body:       res.Body,
	}, nil
}

// Send 实现 gemini.ResidentChannelTransport。
func (s *AccountSession) Send(ctx context.Context, query string, body string) (int, error) {
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" || !s.transportReady.Load() {
		return 0, errSessionNotReady
	}
	argsJSON, _ := json.Marshal([]string{query, body})
	expr := fmt.Sprintf("window.__cpaResident ? window.__cpaResident.sendChannel(...%s) : Promise.resolve({ok:false,error:'bridge missing'})", string(argsJSON))
	var res bridgeSendResult
	if err := evalJSON(ctx, cdp, sid, expr, true, &res); err != nil {
		return 0, err
	}
	if !res.OK {
		return 0, fmt.Errorf("resident sendChannel: %s", res.Error)
	}
	return res.Status, nil
}

// Stream 实现 gemini.ResidentChannelTransport。
func (s *AccountSession) Stream(ctx context.Context, query string) (gemini.ResidentChannelStream, error) {
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" || !s.transportReady.Load() {
		return nil, errSessionNotReady
	}
	streamID := fmt.Sprintf("s%d", s.streamSeq.Add(1))
	st := newResidentStream(s, streamID)

	s.streamsMu.Lock()
	s.streams[streamID] = st
	s.streamsMu.Unlock()

	argsJSON, _ := json.Marshal([]string{streamID, query})
	expr := fmt.Sprintf("window.__cpaResident ? window.__cpaResident.startStream(...%s) : {ok:false,error:'bridge missing'}", string(argsJSON))
	var res struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := evalJSON(ctx, cdp, sid, expr, false, &res); err != nil || !res.OK {
		s.removeStream(streamID)
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("resident startStream: %s", res.Error)
	}
	s.streamCount.Add(1)
	return st, nil
}

// Terminate 实现 gemini.ResidentChannelTransport。
func (s *AccountSession) Terminate(ctx context.Context, query string) error {
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" {
		return nil
	}
	qJSON, _ := json.Marshal(query)
	expr := fmt.Sprintf("window.__cpaResident ? window.__cpaResident.terminateChannel(%s) : {ok:true}", string(qJSON))
	return evalJSON(ctx, cdp, sid, expr, false, nil)
}

// SyncCookies 实现 gemini.ResidentRuntime：将 Go 侧轮换或吸收的新 Cookie 推送到常驻 BrowserContext。
func (s *AccountSession) SyncCookies(cookies []gemini.Cookie) {
	if len(cookies) == 0 {
		return
	}
	cdp, sid := s.activeCDP()
	if cdp == nil || sid == "" {
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	_ = s.pushCookiesToSession(ctx, cdp, sid, cookies)
}

func (s *AccountSession) pushCookiesToSession(ctx context.Context, cdp *cdpClient, sid string, cookies []gemini.Cookie) error {
	sig := cookiesSignature(cookies)
	s.mu.Lock()
	if sig == s.lastPushedSig {
		s.mu.Unlock()
		return nil
	}
	s.lastPushedSig = sig
	s.mu.Unlock()

	params := toCDPCookies(cookies, time.Now())
	if len(params) == 0 {
		return nil
	}
	if err := cdp.Call(ctx, sid, "Network.setCookies", map[string]any{
		"cookies": params,
	}, nil); err != nil {
		// Allow next call to retry if CDP call failed.
		s.mu.Lock()
		if s.lastPushedSig == sig {
			s.lastPushedSig = ""
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

func (s *AccountSession) syncCookiesFromSession(ctx context.Context, cdp *cdpClient, sid string) {
	if s.cfg.OnCookiesUpdated == nil {
		return
	}
	var res struct {
		Cookies []cdpCookie `json:"cookies"`
	}
	if err := cdp.Call(ctx, sid, "Network.getCookies", map[string]any{
		"urls": []string{
			"https://gemini.google.com/",
			"https://google.com/",
			"https://accounts.google.com/",
		},
	}, &res); err != nil {
		return
	}
	converted := fromCDPCookies(res.Cookies)
	if len(converted) > 0 {
		s.cfg.OnCookiesUpdated(converted)
	}
}

func (s *AccountSession) handleCDPEvent(method string, params json.RawMessage) {
	switch method {
	case "Runtime.bindingCalled":
		var ev struct {
			Name    string `json:"name"`
			Payload string `json:"payload"`
		}
		if json.Unmarshal(params, &ev) != nil || ev.Name != residentStreamBinding {
			return
		}
		var msg bridgeStreamEvent
		if json.Unmarshal([]byte(ev.Payload), &msg) != nil || msg.ID == "" {
			return
		}
		s.streamsMu.Lock()
		st := s.streams[msg.ID]
		s.streamsMu.Unlock()
		if st != nil {
			st.push(msg)
		}
	case "Inspector.targetCrashed":
		s.transportReady.Store(false)
		s.botguardReady.Store(false)
		s.failAllStreams(errTargetCrashed)
		s.setState("crashed", errTargetCrashed)
		logging.Warn(s.cfg.AccountID, "常驻页面渲染进程崩溃，触发自动重建")
		s.triggerReload()
	}
}

func (s *AccountSession) removeStream(streamID string) {
	s.streamsMu.Lock()
	delete(s.streams, streamID)
	s.streamsMu.Unlock()
}

func (s *AccountSession) failAllStreams(err error) {
	s.streamsMu.Lock()
	active := make([]*residentStream, 0, len(s.streams))
	for _, st := range s.streams {
		active = append(active, st)
	}
	s.streams = make(map[string]*residentStream)
	s.streamsMu.Unlock()

	for _, st := range active {
		st.fail(err)
	}
}

func (s *AccountSession) cleanupContextLocked() {
	s.failAllStreams(errSessionClosed)

	s.mu.Lock()
	cdp := s.cdp
	bcID := s.browserContextID
	targetID := s.targetID
	unsub := s.unsub
	relay := s.proxyRelay
	s.cdp = nil
	s.browserContextID = ""
	s.targetID = ""
	s.sessionID = ""
	s.unsub = nil
	s.proxyRelay = nil
	s.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	if cdp != nil {
		if targetID != "" {
			_ = closeTarget(cdp, targetID)
		}
		if bcID != "" {
			_ = disposeBrowserContext(cdp, bcID)
		}
	}
	if relay != nil {
		_ = relay.Close()
	}
}

// Close 销毁该账号对应的隔离 BrowserContext 与代理中转，退出健康检查协程。
func (s *AccountSession) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.state = "closed"
	s.mu.Unlock()

	s.transportReady.Store(false)
	s.botguardReady.Store(false)
	s.cancel()

	s.recoverMu.Lock()
	s.cleanupContextLocked()
	s.recoverMu.Unlock()
}

// residentStream 将浏览器内 ReadableStream 通过 CDP 绑定推送的分片适配为 gemini.ResidentChannelStream。
type residentStream struct {
	session *AccountSession
	id      string

	ch        chan bridgeStreamEvent
	closed    chan struct{}
	closeOnce sync.Once
	mu        sync.Mutex
	forcedErr error
}

func newResidentStream(session *AccountSession, id string) *residentStream {
	return &residentStream{
		session: session,
		id:      id,
		ch:      make(chan bridgeStreamEvent, 256),
		closed:  make(chan struct{}),
	}
}

func (st *residentStream) push(ev bridgeStreamEvent) {
	select {
	case <-st.closed:
		return
	case st.ch <- ev:
	}
	if ev.Type == "eof" || ev.Type == "err" {
		st.session.removeStream(st.id)
	}
}

func (st *residentStream) fail(err error) {
	st.mu.Lock()
	if st.forcedErr == nil {
		st.forcedErr = err
	}
	st.mu.Unlock()
	st.closeOnce.Do(func() {
		close(st.closed)
	})
}

func (st *residentStream) ReadChunk(ctx context.Context) (string, error) {
	select {
	case ev := <-st.ch:
		switch ev.Type {
		case "chunk":
			return ev.Data, nil
		case "eof":
			return "", io.EOF
		case "err":
			if ev.Err != "" {
				return "", errors.New(ev.Err)
			}
			return "", errors.New("resident stream error")
		default:
			return "", nil
		}
	case <-st.closed:
		st.mu.Lock()
		err := st.forcedErr
		st.mu.Unlock()
		if err != nil {
			return "", err
		}
		return "", io.EOF
	case <-ctx.Done():
		st.Close()
		return "", ctx.Err()
	}
}

func (st *residentStream) Close() {
	st.session.removeStream(st.id)
	st.closeOnce.Do(func() {
		close(st.closed)
		go func() {
			cdp, sid := st.session.activeCDP()
			if cdp == nil || sid == "" {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			idJSON, _ := json.Marshal(st.id)
			_ = evalJSON(ctx, cdp, sid, fmt.Sprintf("window.__cpaResident && window.__cpaResident.abortStream(%s)", string(idJSON)), false, nil)
		}()
	})
}

func evalJSON(ctx context.Context, cdp *cdpClient, sid, expr string, awaitPromise bool, out any) error {
	var resp struct {
		Result struct {
			Type        string          `json:"type"`
			Value       json.RawMessage `json:"value"`
			Description string          `json:"description"`
		} `json:"result"`
		ExceptionDetails *struct {
			Text      string `json:"text"`
			Exception *struct {
				Description string `json:"description"`
			} `json:"exception"`
		} `json:"exceptionDetails"`
	}
	if err := cdp.Call(ctx, sid, "Runtime.evaluate", map[string]any{
		"expression":    expr,
		"returnByValue": true,
		"awaitPromise":  awaitPromise,
	}, &resp); err != nil {
		return err
	}
	if resp.ExceptionDetails != nil {
		msg := resp.ExceptionDetails.Text
		if resp.ExceptionDetails.Exception != nil && resp.ExceptionDetails.Exception.Description != "" {
			msg = resp.ExceptionDetails.Exception.Description
		}
		return fmt.Errorf("js exception: %s", msg)
	}
	if out == nil {
		return nil
	}
	if len(resp.Result.Value) == 0 || string(resp.Result.Value) == "null" {
		return errors.New("js returned null")
	}
	return json.Unmarshal(resp.Result.Value, out)
}

func closeTarget(cdp *cdpClient, targetID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return cdp.Call(ctx, "", "Target.closeTarget", map[string]any{"targetId": targetID}, nil)
}

func disposeBrowserContext(cdp *cdpClient, bcID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return cdp.Call(ctx, "", "Target.disposeBrowserContext", map[string]any{"browserContextId": bcID}, nil)
}

func prepareResidentProxy(proxyAddr string) (string, *proxydial.Relay, error) {
	proxyAddr = strings.TrimSpace(proxyAddr)
	if proxyAddr == "" || proxyAddr == proxypool.Direct {
		return "", nil, nil
	}
	parsed, err := url.Parse(proxyAddr)
	if err != nil {
		return "", nil, fmt.Errorf("解析常驻代理地址失败: %w", err)
	}
	if parsed.User == nil && !strings.EqualFold(parsed.Scheme, "https") {
		return proxyAddr, nil, nil
	}
	relay, err := proxydial.StartRelay(parsed)
	if err != nil {
		return "", nil, fmt.Errorf("启动常驻代理中转失败: %w", err)
	}
	return "socks5://" + relay.Addr().String(), relay, nil
}

// toCDPCookies 将 Go gemini.Cookie 安全转换为 CDP Network.setCookies 参数：
// 严格区分带前导点的域 Cookie（.google.com）与无前导点的 host-only Cookie（gemini.google.com / __Host-*），杜绝域名语义破坏。
func toCDPCookies(cookies []gemini.Cookie, now time.Time) []cdpCookieParam {
	nowUnix := now.Unix()
	out := make([]cdpCookieParam, 0, len(cookies))
	for _, c := range cookies {
		name := strings.TrimSpace(c.Name)
		if name == "" || c.Value == "" {
			continue
		}
		if c.Expires > 0 && c.Expires <= nowUnix {
			continue
		}
		domain := strings.ToLower(strings.TrimSpace(c.Domain))
		if domain == "" {
			domain = "gemini.google.com"
		}
		path := c.Path
		if path == "" {
			path = "/"
		}
		secure := c.Secure
		if strings.HasPrefix(name, "__Secure-") || strings.HasPrefix(name, "__Host-") {
			secure = true
		}
		if strings.HasPrefix(name, "__Host-") {
			path = "/"
			domain = strings.TrimPrefix(domain, ".")
		}

		param := cdpCookieParam{
			Name:     name,
			Value:    c.Value,
			Path:     path,
			Secure:   secure,
			HTTPOnly: c.HTTPOnly,
		}
		if strings.HasPrefix(domain, ".") {
			host := strings.TrimPrefix(domain, ".")
			param.Domain = domain
			param.URL = "https://" + host + "/"
		} else {
			// Host-only cookie: omit Domain and supply exact URL so Chromium creates a strict host-only cookie.
			param.URL = "https://" + domain + "/"
		}
		switch strings.ToLower(strings.TrimSpace(c.SameSite)) {
		case "strict":
			param.SameSite = "Strict"
		case "lax":
			param.SameSite = "Lax"
		case "none":
			param.SameSite = "None"
			param.Secure = true
		}
		if c.Expires > 0 {
			param.Expires = float64(c.Expires)
		}
		out = append(out, param)
	}
	return out
}

// fromCDPCookies 将 Chromium 返回的 Google 域 Cookie 还原为 gemini.Cookie，完整保留带前导点与 host-only 域语义。
func fromCDPCookies(raw []cdpCookie) []gemini.Cookie {
	out := make([]gemini.Cookie, 0, len(raw))
	for _, c := range raw {
		if c.Name == "" || c.Value == "" || !isGoogleCookieDomain(c.Domain) {
			continue
		}
		path := c.Path
		if path == "" {
			path = "/"
		}
		exp := int64(-1)
		if c.Expires > 0 {
			exp = int64(c.Expires)
		}
		sameSite := ""
		switch strings.ToLower(strings.TrimSpace(c.SameSite)) {
		case "strict":
			sameSite = "Strict"
		case "lax":
			sameSite = "Lax"
		case "none":
			sameSite = "None"
		}
		out = append(out, gemini.Cookie{
			Name:     c.Name,
			Value:    c.Value,
			Domain:   strings.ToLower(strings.TrimSpace(c.Domain)),
			Path:     path,
			Expires:  exp,
			HTTPOnly: c.HTTPOnly,
			Secure:   c.Secure,
			SameSite: sameSite,
		})
	}
	return out
}

func isGoogleCookieDomain(domain string) bool {
	d := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(domain), "."))
	return d == "google.com" || strings.HasSuffix(d, ".google.com")
}

func cookiesSignature(cookies []gemini.Cookie) string {
	parts := make([]string, 0, len(cookies))
	for _, c := range cookies {
		parts = append(parts, fmt.Sprintf("%s|%s|%s=%s|%d", c.Domain, c.Path, c.Name, c.Value, c.Expires))
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}
