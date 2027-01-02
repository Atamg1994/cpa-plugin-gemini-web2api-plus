package chromeauth

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
	"github.com/gorilla/websocket"
)

// CamoufoxProfileDirName is the per-account persistent Camoufox browser profile directory
// under the auth directory, preserving cookies, login email memory, device trust, and local storage across isolated re-logins.
const CamoufoxProfileDirName = "camoufox-profile"

var (
	bidiWSURLPattern = regexp.MustCompile(`ws://[^\s]+`)
	// ErrCamoufoxLaunchFailed wraps startup/protocol errors before user interaction begins,
	// signaling that auto-mode can safely fall back to Chrome.
	ErrCamoufoxLaunchFailed = errors.New("camoufox launch failed")
)

func runCamoufoxLogin(
	ctx context.Context,
	req IsolatedLoginRequest,
	camoufoxBin string,
	camoufoxVer string,
) (IsolatedLoginResult, error) {
	if runtime.GOOS == "linux" && os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == "" {
		return IsolatedLoginResult{}, errors.New("no graphical desktop environment detected (missing DISPLAY / WAYLAND_DISPLAY); cannot launch Camoufox window, please paste cookies to import")
	}

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	loginCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	effectiveProxy, err := resolveLoginProxy(req.ProxyURL)
	if err != nil {
		return IsolatedLoginResult{}, err
	}
	browserProxyArg, cleanupRelay, err := prepareBrowserProxy(effectiveProxy)
	if err != nil {
		return IsolatedLoginResult{}, err
	}
	defer cleanupRelay()

	ffMajor := parseCamoufoxFirefoxMajor(camoufoxVer)
	fpRootDir := cmp.Or(strings.TrimSpace(req.FingerprintDir), strings.TrimSpace(req.OutputDir))
	fpAccountDir := resolveFingerprintDir(fpRootDir, req.AccountID)
	fp, fpReused, err := LoadOrCreateCamoufoxFingerprint(fpAccountDir, ffMajor, "", "")
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to prepare Camoufox fingerprint: %v", ErrCamoufoxLaunchFailed, err)
	}

	profileDir, persistentProfile, profileReused, err := prepareCamoufoxProfileDir(fpRootDir, req.AccountID)
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to create Camoufox profile dir: %v", ErrCamoufoxLaunchFailed, err)
	}
	profilePromoted := false
	defer func() {
		if persistentProfile || profilePromoted {
			return
		}
		removeDirWithRetry(profileDir)
	}()

	tempSubDir, err := os.MkdirTemp("", "gemini-web2api-camoufox-tmp-*")
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to create Camoufox temp dir: %v", ErrCamoufoxLaunchFailed, err)
	}
	defer removeDirWithRetry(tempSubDir)

	launchCfg := FilterCamoufoxConfigForBinary(camoufoxBin, fp.Config)
	prefs, err := buildCamoufoxUserPrefs(browserProxyArg, fp)
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to build Camoufox config: %v", ErrCamoufoxLaunchFailed, err)
	}
	if err := writeCamoufoxUserJS(profileDir, prefs); err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: %v", ErrCamoufoxLaunchFailed, err)
	}

	env, err := BuildCamoufoxEnv(os.Environ(), launchCfg, tempSubDir)
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: %v", ErrCamoufoxLaunchFailed, err)
	}

	args := buildCamoufoxLaunchArgs(profileDir, false)
	cmd := exec.Command(camoufoxBin, args...)
	cmd.Env = env
	configureIsolatedProcess(cmd)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: stdout pipe: %v", ErrCamoufoxLaunchFailed, err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: stderr pipe: %v", ErrCamoufoxLaunchFailed, err)
	}
	if err := cmd.Start(); err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to launch Camoufox: %v", ErrCamoufoxLaunchFailed, err)
	}

	procHandle, _ := attachIsolatedProcess(cmd)
	var procExited atomic.Bool
	waitDone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		procExited.Store(true)
		close(waitDone)
	}()

	var bidi *bidiClient
	closeBrowser := func() error {
		if bidi != nil {
			endCtx, endCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = bidi.sessionEnd(endCtx)
			endCancel()
			bidi.close()
		}
		select {
		case <-waitDone:
			releaseIsolatedProcess(procHandle)
			return nil
		case <-time.After(1500 * time.Millisecond):
		}
		if !procExited.Load() {
			terminateIsolatedProcess(cmd, procHandle)
		}
		select {
		case <-waitDone:
			releaseIsolatedProcess(procHandle)
			return nil
		case <-time.After(2 * time.Second):
			releaseIsolatedProcess(procHandle)
			return errors.New("timed out waiting for Camoufox process to exit")
		}
	}
	defer func() {
		if !procExited.Load() {
			_ = closeBrowser()
		} else {
			releaseIsolatedProcess(procHandle)
		}
	}()

	endpoints := make(chan string, 2)
	var logBuf camoufoxOutputTail
	var scanWG sync.WaitGroup
	scanWG.Add(2)
	go func() { defer scanWG.Done(); scanCamoufoxPipe(stdout, endpoints, &logBuf) }()
	go func() { defer scanWG.Done(); scanCamoufoxPipe(stderr, endpoints, &logBuf) }()

	startupTimeout := min(timeout, 30*time.Second)
	startTimer := time.NewTimer(startupTimeout)
	var bidiEndpoint string
	select {
	case ep := <-endpoints:
		startTimer.Stop()
		bidiEndpoint = normalizeCamoufoxBiDiURL(ep)
	case <-waitDone:
		startTimer.Stop()
		scanWG.Wait()
		return IsolatedLoginResult{}, fmt.Errorf("%w: Camoufox exited immediately after launch: %s", ErrCamoufoxLaunchFailed, logBuf.summary())
	case <-startTimer.C:
		return IsolatedLoginResult{}, fmt.Errorf("%w: timed out waiting for Camoufox WebDriver BiDi endpoint (%s): %s", ErrCamoufoxLaunchFailed, startupTimeout, logBuf.summary())
	case <-loginCtx.Done():
		startTimer.Stop()
		return IsolatedLoginResult{}, loginCtx.Err()
	}

	dialer := websocket.Dialer{HandshakeTimeout: 15 * time.Second}
	conn, _, err := dialer.DialContext(loginCtx, bidiEndpoint, nil)
	if err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to connect Camoufox BiDi: %v", ErrCamoufoxLaunchFailed, err)
	}
	bidi = newBiDiClient(conn)

	if err := bidi.sessionNew(loginCtx); err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: Camoufox BiDi session.new failed: %v", ErrCamoufoxLaunchFailed, err)
	}

	contexts, err := bidi.listTopContexts(loginCtx)
	if err != nil || len(contexts) == 0 {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to list initial Camoufox tabs: %v", ErrCamoufoxLaunchFailed, err)
	}
	// If migrating an existing account to a persistent Camoufox profile for the first time
	// (new profile directory alongside historical storage-state.json), seed valid Google cookies
	// such as ACCOUNT_CHOOSER / NID / GAPS so the user does not have to re-enter the email from scratch.
	if persistentProfile && !profileReused && fpAccountDir != "" {
		if seedCookies := loadSeedCookiesFromAccountDir(fpAccountDir); len(seedCookies) > 0 {
			seeded := bidi.setCookies(loginCtx, seedCookies)
			logging.Debug(logging.SourceService, "migrated account to persistent Camoufox profile; seeded historical cookies", "account", req.AccountID, "count", seeded)
		}
	}
	if err := bidi.navigate(loginCtx, contexts[0].ID, geminiStartURL); err != nil {
		return IsolatedLoginResult{}, fmt.Errorf("%w: failed to navigate to Gemini Web: %v", ErrCamoufoxLaunchFailed, err)
	}

	var (
		capturedCookies []auth.StateCookie
		verifiedEmail   string
		lastVerifyHash  string
		lastVerifyTime  time.Time
	)

	ticker := time.NewTicker(800 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-loginCtx.Done():
			return IsolatedLoginResult{}, errors.New("timed out waiting for Google Gemini Web login (5 minutes); please retry")
		case <-waitDone:
			return IsolatedLoginResult{}, errors.New("Camoufox browser window closed; login cancelled")
		case <-bidi.done():
			return IsolatedLoginResult{}, errors.New("Camoufox browser window closed; login cancelled")
		case <-ticker.C:
		}

		cookies, err := bidi.getGoogleCookies(loginCtx)
		if err != nil || !hasRequiredGoogleCookies(cookies) {
			continue
		}

		sig := cookieSignature(cookies)
		if sig == lastVerifyHash && time.Since(lastVerifyTime) < 3*time.Second {
			continue
		}
		lastVerifyHash = sig
		lastVerifyTime = time.Now()

		email, ok := verifyGeminiSessionBiDi(loginCtx, bidi, cookies, effectiveProxy)
		if !ok {
			continue
		}
		capturedCookies = cookies
		verifiedEmail = email
		break
	}

	closeErr := closeBrowser()

	accountID := AccountID(req.AccountID)
	if accountID == "" && verifiedEmail != "" {
		accountID = AccountID(verifiedEmail)
	}
	if accountID == "" {
		accountID = randomCookieAccountID()
	}

	var storedProxy string
	if strings.TrimSpace(req.ProxyURL) != "" && strings.TrimSpace(req.ProxyURL) != proxypool.Direct {
		if normalized, err := ValidateProxy(req.ProxyURL); err == nil {
			storedProxy = normalized
		}
	} else if strings.TrimSpace(req.ProxyURL) == proxypool.Direct {
		storedProxy = proxypool.Direct
	}

	state := auth.StorageState{
		Cookies: capturedCookies,
		Origins: []json.RawMessage{},
		Metadata: auth.Metadata{
			ID:    accountID,
			Proxy: storedProxy,
			Source: auth.ImportSource{
				Browser: BrowserSourceCamoufox,
			},
		},
	}

	var storagePath string
	var fpPath string
	savedProfileDir := ""
	if fpRootDir != "" {
		accountDir := filepath.Join(fpRootDir, accountID)
		// Always persist the exact fingerprint used during login into this account's directory
		// so future re-logins maintain longitudinal device continuity.
		if savedPath, saveErr := SaveCamoufoxFingerprint(accountDir, fp); saveErr == nil {
			fpPath = savedPath
		}
		if persistentProfile {
			savedProfileDir = profileDir
		} else if promoted, promoErr := promoteCamoufoxStagingProfile(profileDir, accountDir); promoErr == nil {
			profilePromoted = true
			savedProfileDir = promoted
		} else {
			logging.Warn(accountID, "failed to save persistent Camoufox profile dir; next relogin will create a new one", "error", promoErr)
		}
	}
	if strings.TrimSpace(req.OutputDir) != "" {
		targetDir := filepath.Join(req.OutputDir, accountID)
		storagePath = filepath.Join(targetDir, storageFileName)
		state.Metadata = auth.Inherit(storagePath, state.Metadata)
	}
	state.Metadata.Email = strings.ToLower(strings.TrimSpace(verifiedEmail))
	if storagePath != "" {
		file, err := auth.New(storagePath, state)
		if err != nil {
			return IsolatedLoginResult{}, err
		}
		if err := file.Write(); err != nil {
			return IsolatedLoginResult{}, err
		}
	}

	var closeErrText string
	if closeErr != nil {
		closeErrText = closeErr.Error()
	}
	return IsolatedLoginResult{
		AccountID:          accountID,
		Email:              verifiedEmail,
		StorageState:       state,
		StoragePath:        storagePath,
		VerifiedAt:         time.Now().UTC(),
		CloseError:         closeErrText,
		BrowserEngine:      BrowserEngineCamoufox,
		BrowserBinary:      camoufoxBin,
		FingerprintPath:    fpPath,
		FingerprintReused:  fpReused,
		FingerprintApplied: true,
		ProfileDir:         savedProfileDir,
		ProfileReused:      profileReused,
	}, nil
}

func prepareCamoufoxProfileDir(fpRootDir, accountID string) (dir string, persistent bool, reused bool, err error) {
	accountDir := resolveFingerprintDir(fpRootDir, accountID)
	if accountDir != "" {
		profileDir := filepath.Join(accountDir, CamoufoxProfileDirName)
		reused = camoufoxProfileHasData(profileDir)
		if err := os.MkdirAll(profileDir, 0o700); err != nil {
			return "", false, false, err
		}
		return profileDir, true, reused, nil
	}
	if root := strings.TrimSpace(fpRootDir); root != "" {
		if err := os.MkdirAll(root, 0o700); err == nil {
			if staging, mkErr := os.MkdirTemp(root, ".camoufox-profile-staging-*"); mkErr == nil {
				return staging, false, false, nil
			}
		}
	}
	tmpDir, err := os.MkdirTemp("", "gemini-web2api-camoufox-login-*")
	if err != nil {
		return "", false, false, err
	}
	return tmpDir, false, false, nil
}

func camoufoxProfileHasData(profileDir string) bool {
	for _, marker := range []string{"cookies.sqlite", "prefs.js", "places.sqlite", "cert9.db"} {
		if info, err := os.Stat(filepath.Join(profileDir, marker)); err == nil && !info.IsDir() {
			return true
		}
	}
	return false
}

func promoteCamoufoxStagingProfile(stagingDir, accountDir string) (string, error) {
	if strings.TrimSpace(stagingDir) == "" || strings.TrimSpace(accountDir) == "" {
		return "", errors.New("empty staging or account dir")
	}
	if err := os.MkdirAll(accountDir, 0o700); err != nil {
		return "", err
	}
	targetDir := filepath.Join(accountDir, CamoufoxProfileDirName)
	removeDirWithRetry(targetDir)
	var lastErr error
	for range 8 {
		if err := os.Rename(stagingDir, targetDir); err == nil {
			return targetDir, nil
		} else {
			lastErr = err
		}
		time.Sleep(150 * time.Millisecond)
	}
	return "", lastErr
}

func removeDirWithRetry(dir string) {
	if strings.TrimSpace(dir) == "" {
		return
	}
	for range 8 {
		if err := os.RemoveAll(dir); err == nil || errors.Is(err, os.ErrNotExist) {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func loadSeedCookiesFromAccountDir(accountDir string) []auth.StateCookie {
	if strings.TrimSpace(accountDir) == "" {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(accountDir, storageFileName))
	if err != nil {
		return nil
	}
	var state auth.StorageState
	if err := json.Unmarshal(raw, &state); err != nil || len(state.Cookies) == 0 {
		return nil
	}
	return state.Cookies
}

func resolveFingerprintDir(outputDir string, accountID string) string {
	outputDir = strings.TrimSpace(outputDir)
	id := AccountID(accountID)
	if outputDir == "" || id == "" {
		return ""
	}
	return filepath.Join(outputDir, id)
}

func verifyGeminiSessionBiDi(ctx context.Context, bidi *bidiClient, cookies []auth.StateCookie, proxyAddr string) (string, bool) {
	if email, snlm0e := inspectGeminiPageOverBiDi(ctx, bidi); snlm0e != "" && email != "" {
		return strings.ToLower(strings.TrimSpace(email)), true
	}
	return verifyGeminiSessionDirect(ctx, cookies, proxyAddr)
}

func inspectGeminiPageOverBiDi(ctx context.Context, bidi *bidiClient) (email string, snlm0e string) {
	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	contexts, err := bidi.listTopContexts(callCtx)
	if err != nil || len(contexts) == 0 {
		return "", ""
	}
	chosen, err := pickPreferredBiDiContext(contexts)
	if err != nil {
		return "", ""
	}
	expr := `(() => {
		try {
			if (!location.hostname.endsWith('gemini.google.com')) return '';
			return document.documentElement ? document.documentElement.innerHTML : '';
		} catch (_) {
			return '';
		}
	})()`
	html, err := bidi.evaluateString(callCtx, chosen.ID, expr)
	if err != nil || html == "" {
		return "", ""
	}
	if m := wizSNlM0ePattern.FindStringSubmatch(html); len(m) > 1 {
		snlm0e = m[1]
	}
	if m := wizEmailPattern.FindStringSubmatch(html); len(m) > 1 {
		email = m[1]
	}
	return email, snlm0e
}

func buildCamoufoxUserPrefs(proxyValue string, fp SavedCamoufoxFingerprint) (map[string]any, error) {
	prefs := map[string]any{
		"remote.active-protocols":                          1,
		"devtools.chrome.enabled":                          true,
		"devtools.debugger.remote-enabled":                 true,
		"browser.shell.checkDefaultBrowser":                false,
		"browser.tabs.warnOnClose":                         false,
		"browser.sessionstore.resume_from_crash":           false,
		"media.sanity-test.disabled":                       true,
		"webgl.force-enabled":                              true,
		"media.peerconnection.ice.no_host":                 false,
		"media.peerconnection.ice.default_address_only":    true,
		"media.peerconnection.ice.proxy_only_if_behind_proxy": true,
		"media.peerconnection.ice.proxy_only_if_pbmode":    true,
		"media.peerconnection.ice.obfuscate_host_addresses": true,
		"network.proxy.socks_remote_dns":                   true,
	}
	switch fp.ColorScheme {
	case "dark":
		prefs["layout.css.prefers-color-scheme.content-override"] = 0
	case "light":
		prefs["layout.css.prefers-color-scheme.content-override"] = 1
	}
	if fp.Locale != "" {
		prefs["intl.locale.requested"] = fp.Locale
	}
	if runtime.GOOS == "darwin" {
		// Prevent macOS GPU process font sandbox warning when loading bundled Windows fonts
		prefs["layers.gpu-process.enabled"] = false
		prefs["webgl.allow-in-parent"] = true
	}

	proxyValue = strings.TrimSpace(proxyValue)
	if proxyValue == "" {
		return prefs, nil
	}
	parsed, err := url.Parse(proxyValue)
	if err != nil || parsed.Hostname() == "" {
		return nil, fmt.Errorf("invalid Camoufox proxy URL: %q", proxyValue)
	}
	port, err := strconv.Atoi(parsed.Port())
	if err != nil || port <= 0 {
		return nil, fmt.Errorf("Camoufox proxy URL missing valid port: %q", proxyValue)
	}
	prefs["network.proxy.type"] = 1
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
		prefs["network.proxy.http"] = parsed.Hostname()
		prefs["network.proxy.http_port"] = port
		prefs["network.proxy.ssl"] = parsed.Hostname()
		prefs["network.proxy.ssl_port"] = port
		prefs["network.proxy.share_proxy_settings"] = true
	case "socks4", "socks4a", "socks5", "socks5h":
		prefs["network.proxy.socks"] = parsed.Hostname()
		prefs["network.proxy.socks_port"] = port
		if strings.HasPrefix(strings.ToLower(parsed.Scheme), "socks5") {
			prefs["network.proxy.socks_version"] = 5
			prefs["network.proxy.socks_remote_dns"] = true
		} else {
			prefs["network.proxy.socks_version"] = 4
		}
	default:
		return nil, fmt.Errorf("unsupported Camoufox proxy scheme: %s", parsed.Scheme)
	}
	return prefs, nil
}

func writeCamoufoxUserJS(profileDir string, prefs map[string]any) error {
	keys := make([]string, 0, len(prefs))
	for k := range prefs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		lit, err := encodeFirefoxPrefLiteral(prefs[k])
		if err != nil {
			return err
		}
		b.WriteString("user_pref(")
		b.WriteString(strconv.Quote(k))
		b.WriteString(", ")
		b.WriteString(lit)
		b.WriteString(");\n")
	}
	return os.WriteFile(filepath.Join(profileDir, "user.js"), []byte(b.String()), 0o600)
}

func encodeFirefoxPrefLiteral(v any) (string, error) {
	switch t := v.(type) {
	case string:
		return strconv.Quote(t), nil
	case bool:
		return strconv.FormatBool(t), nil
	case int:
		return strconv.Itoa(t), nil
	default:
		return "", fmt.Errorf("unsupported Firefox pref type %T", v)
	}
}

func buildCamoufoxLaunchArgs(profileDir string, headless bool) []string {
	args := make([]string, 0, 8)
	if runtime.GOOS == "windows" {
		// On Windows GUI subsystem, Firefox/Camoufox launcher detaches and exits with code 0
		// unless -wait-for-browser is passed. Without it, cmd.Wait() returns immediately and
		// closing the JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE handle terminates the spawned browser.
		args = append(args, "-wait-for-browser")
	}
	if !headless && (runtime.GOOS == "windows" || runtime.GOOS == "darwin") {
		args = append(args, "-foreground")
	}
	if headless {
		args = append(args, "-headless")
	}
	args = append(args,
		"--remote-debugging-port=0",
		"-no-remote",
		"-profile", profileDir,
	)
	return args
}

func normalizeCamoufoxBiDiURL(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err == nil && (parsed.Path == "" || parsed.Path == "/") {
		parsed.Path = "/session"
		return parsed.String()
	}
	return strings.TrimSpace(raw)
}

type camoufoxOutputTail struct {
	mu    sync.Mutex
	lines []string
}

func (t *camoufoxOutputTail) add(line string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = append(t.lines, line)
	if len(t.lines) > 16 {
		t.lines = t.lines[1:]
	}
}

func (t *camoufoxOutputTail) summary() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(strings.Join(t.lines, " | "))
}

func scanCamoufoxPipe(r io.Reader, endpoints chan<- string, tail *camoufoxOutputTail) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 32*1024), 512*1024)
	for scanner.Scan() {
		line := scanner.Text()
		tail.add(line)
		if ep := bidiWSURLPattern.FindString(line); ep != "" {
			select {
			case endpoints <- ep:
			default:
			}
		}
	}
}
