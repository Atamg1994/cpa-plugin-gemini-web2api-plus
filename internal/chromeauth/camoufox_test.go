package chromeauth

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/gorilla/websocket"
)

func createMockCamoufoxBundle(t *testing.T, root string, version string, properties []string) string {
	t.Helper()
	var binPath, resDir string
	switch runtime.GOOS {
	case "darwin":
		appDir := filepath.Join(root, "Camoufox.app")
		binPath = filepath.Join(appDir, "Contents", "MacOS", "camoufox")
		resDir = filepath.Join(appDir, "Contents", "Resources")
	case "windows":
		binPath = filepath.Join(root, "camoufox.exe")
		resDir = root
	default:
		binPath = filepath.Join(root, "camoufox-bin")
		resDir = root
	}
	if err := os.MkdirAll(filepath.Dir(binPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(resDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(binPath, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	appINI := fmt.Sprintf("[App]\nVendor=Camoufox\nName=Camoufox\nVersion=%s\n", version)
	if err := os.WriteFile(filepath.Join(resDir, "application.ini"), []byte(appINI), 0o644); err != nil {
		t.Fatal(err)
	}
	if len(properties) > 0 {
		type propItem struct {
			Property string `json:"property"`
			Type     string `json:"type"`
		}
		items := make([]propItem, 0, len(properties))
		for _, p := range properties {
			items = append(items, propItem{Property: p, Type: "str"})
		}
		raw, _ := json.Marshal(items)
		if err := os.WriteFile(filepath.Join(resDir, "properties.json"), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return binPath
}

func createMockChromeBinary(t *testing.T, root string) string {
	t.Helper()
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	name := "chrome"
	if runtime.GOOS == "windows" {
		name = "chrome.exe"
	}
	p := filepath.Join(root, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDetectBrowserStatusAndZeroAutoDownload(t *testing.T) {
	tmp := t.TempDir()
	camouDir := filepath.Join(tmp, "camou")
	chromeDir := filepath.Join(tmp, "chrome")
	if err := os.MkdirAll(chromeDir, 0o755); err != nil {
		t.Fatal(err)
	}

	camouBin := createMockCamoufoxBundle(t, camouDir, "152.0.4-beta.29", nil)
	chromeBin := createMockChromeBinary(t, chromeDir)

	// 1. Auto mode with Camoufox + Chrome -> prefers Camoufox with full fingerprint isolation.
	st := DetectBrowserStatus(BrowserDetectionOptions{
		Preferred:    "auto",
		CamoufoxPath: camouDir, // directory / bundle discovery
		ChromePath:   chromeBin,
	})
	if !st.CamoufoxAvailable || st.CamoufoxBinary != camouBin || st.CamoufoxVersion != "152.0.4-beta.29" {
		t.Fatalf("expected camoufox detected at %s, got %+v", camouBin, st)
	}
	if st.SelectedEngine != BrowserEngineCamoufox || st.IsolationLevel != IsolationLevelCamoufox {
		t.Fatalf("expected auto mode to select camoufox, got %+v", st)
	}

	// 2. Explicit chrome mode overrides even when Camoufox is installed.
	stChrome := DetectBrowserStatus(BrowserDetectionOptions{
		Preferred:    "chrome",
		CamoufoxPath: camouBin,
		ChromePath:   chromeBin,
	})
	if stChrome.SelectedEngine != BrowserEngineChrome || stChrome.SelectedBinary != chromeBin || stChrome.IsolationLevel != IsolationLevelChrome {
		t.Fatalf("expected explicit chrome selection, got %+v", stChrome)
	}

	// 3. Auto mode when Camoufox is absent -> falls back to Chrome cleanly.
	isolatedHome := filepath.Join(tmp, "empty-home")
	_ = os.MkdirAll(isolatedHome, 0o755)
	t.Setenv("HOME", isolatedHome)
	t.Setenv("USERPROFILE", isolatedHome)
	t.Setenv("CAMOUFOX_PATH", "")
	t.Setenv("GEMINI_CAMOUFOX_PATH", "")
	t.Setenv("XDG_CACHE_HOME", filepath.Join(isolatedHome, "cache"))
	t.Setenv("LOCALAPPDATA", filepath.Join(isolatedHome, "localappdata"))
	t.Setenv("APPDATA", filepath.Join(isolatedHome, "appdata"))
	t.Setenv("PATH", "")

	// Only assert fallback when no system-wide /Applications/Camoufox.app exists on the host.
	if _, err := os.Stat("/Applications/Camoufox.app/Contents/MacOS/camoufox"); err != nil {
		stFallback := DetectBrowserStatus(BrowserDetectionOptions{
			Preferred:  "auto",
			ChromePath: chromeBin,
			DataDir:    filepath.Join(tmp, "empty-data"),
		})
		if stFallback.CamoufoxAvailable {
			t.Fatalf("expected camoufox unavailable in isolated env, got %+v", stFallback)
		}
		if stFallback.SelectedEngine != BrowserEngineChrome || stFallback.SelectedBinary != chromeBin || stFallback.IsolationLevel != IsolationLevelChrome {
			t.Fatalf("expected fallback to chrome, got %+v", stFallback)
		}

		// Explicit camoufox mode when absent -> selected_engine empty, never downloads.
		stMissingCamou := DetectBrowserStatus(BrowserDetectionOptions{
			Preferred:  "camoufox",
			ChromePath: chromeBin,
			DataDir:    filepath.Join(tmp, "empty-data"),
		})
		if stMissingCamou.SelectedEngine != "" || stMissingCamou.IsolationLevel != IsolationLevelNone {
			t.Fatalf("expected no engine selected when camoufox required but missing, got %+v", stMissingCamou)
		}
	}
}

func TestValidateLocalCamoufoxRejectsPythonCLIWrapper(t *testing.T) {
	tmp := t.TempDir()
	wrapperDir := filepath.Join(tmp, "venv", "bin")
	if err := os.MkdirAll(wrapperDir, 0o755); err != nil {
		t.Fatal(err)
	}
	wrapperName := "camoufox"
	if runtime.GOOS == "windows" {
		wrapperName = "camoufox.exe"
	}
	wrapperPath := filepath.Join(wrapperDir, wrapperName)
	if err := os.WriteFile(wrapperPath, []byte("#!/usr/bin/env python3\nimport click\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	if bin, ver, ok := validateLocalCamoufox(wrapperPath); ok {
		t.Fatalf("expected Python CLI wrapper %s to be rejected, got ok=true bin=%q ver=%q", wrapperPath, bin, ver)
	}

	// Placing a Firefox engine file alongside the binary must allow detection even without application.ini.
	engineDir := filepath.Join(tmp, "camoufox-engine")
	if err := os.MkdirAll(engineDir, 0o755); err != nil {
		t.Fatal(err)
	}
	engineBin := filepath.Join(engineDir, wrapperName)
	if err := os.WriteFile(engineBin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(engineDir, "omni.ja"), []byte("PK"), 0o644); err != nil {
		t.Fatal(err)
	}
	if bin, _, ok := validateLocalCamoufox(engineBin); !ok || bin == "" {
		t.Fatalf("expected Camoufox binary with omni.ja engine file to be accepted, got ok=%v bin=%q", ok, bin)
	}
}

func TestCamoufoxFingerprintPersistenceUpgradeAndEnvChunking(t *testing.T) {
	tmp := t.TempDir()
	accA := filepath.Join(tmp, "alice-gmail-com")
	accB := filepath.Join(tmp, "bob-gmail-com")

	fpA1, reusedA1, err := LoadOrCreateCamoufoxFingerprint(accA, 152, "en-US", "America/New_York")
	if err != nil {
		t.Fatalf("create fpA failed: %v", err)
	}
	if reusedA1 {
		t.Fatalf("expected reused=false on first creation")
	}
	fpB, _, err := LoadOrCreateCamoufoxFingerprint(accB, 152, "en-US", "America/New_York")
	if err != nil {
		t.Fatalf("create fpB failed: %v", err)
	}

	// Two accounts must have independent canvas/audio/font spacing seeds.
	if fpA1.Config["canvas:seed"] == fpB.Config["canvas:seed"] && fpA1.Config["audio:seed"] == fpB.Config["audio:seed"] {
		t.Fatalf("expected distinct seeds per account, got A=%v/%v B=%v/%v",
			fpA1.Config["canvas:seed"], fpA1.Config["audio:seed"],
			fpB.Config["canvas:seed"], fpB.Config["audio:seed"])
	}

	// Reloading account A with a newer Camoufox major (152 -> 158) must preserve seeds & GPU while updating UA version.
	fpA2, reusedA2, err := LoadOrCreateCamoufoxFingerprint(accA, 158, "", "")
	if err != nil {
		t.Fatalf("reload fpA failed: %v", err)
	}
	if !reusedA2 {
		t.Fatalf("expected reused=true on relogin")
	}
	seed1, _ := fpA1.Config["canvas:seed"].(uint32)
	seed2Float, ok2 := jsonNumberToFloat(fpA2.Config["canvas:seed"])
	if !ok2 || uint32(seed2Float) != seed1 {
		t.Fatalf("expected canvas:seed preserved across relogin: %v vs %v", fpA1.Config["canvas:seed"], fpA2.Config["canvas:seed"])
	}
	if fpA1.Config["webGl:renderer"] != fpA2.Config["webGl:renderer"] {
		t.Fatalf("expected webGl:renderer preserved across relogin: %v vs %v", fpA1.Config["webGl:renderer"], fpA2.Config["webGl:renderer"])
	}
	ua2, _ := fpA2.Config["navigator.userAgent"].(string)
	if !strings.Contains(ua2, "Firefox/158.0") || !strings.Contains(ua2, "rv:158.0") {
		t.Fatalf("expected upgraded Firefox 158.0 UA, got %q", ua2)
	}

	// FilterCamoufoxConfigForBinary must drop properties unsupported by an older binary's properties.json.
	mockBin := createMockCamoufoxBundle(t, filepath.Join(tmp, "mock-camou"), "135.0.1", []string{
		"navigator.userAgent",
		"headers.User-Agent",
		"screen.width",
	})
	filtered := FilterCamoufoxConfigForBinary(mockBin, fpA2.Config)
	if _, ok := filtered["navigator.userAgent"]; !ok {
		t.Fatalf("expected supported property navigator.userAgent kept")
	}
	if _, ok := filtered["canvas:seed"]; ok {
		t.Fatalf("expected unsupported property canvas:seed filtered out")
	}

	// BuildCamoufoxEnv must split JSON into UTF-8-valid <= 2047 byte chunks and replace old CAMOU_CONFIG_*.
	env, err := BuildCamoufoxEnv([]string{"PATH=/usr/bin", "CAMOU_CONFIG_1=stale", "CAMOU_CONFIG_9=stale"}, fpA2.Config, filepath.Join(tmp, "prof-tmp"))
	if err != nil {
		t.Fatalf("BuildCamoufoxEnv failed: %v", err)
	}
	chunks := map[int]string{}
	var sawTMP bool
	for _, entry := range env {
		k, v, _ := strings.Cut(entry, "=")
		if k == "TMPDIR" {
			sawTMP = true
		}
		if strings.HasPrefix(k, "CAMOU_CONFIG_") {
			if len(v) > 2047 {
				t.Fatalf("chunk %s exceeds 2047 bytes: %d", k, len(v))
			}
			if !utf8.ValidString(v) {
				t.Fatalf("chunk %s is not valid UTF-8", k)
			}
			var idx int
			_, _ = fmt.Sscanf(k, "CAMOU_CONFIG_%d", &idx)
			chunks[idx] = v
		}
	}
	if !sawTMP || len(chunks) == 0 {
		t.Fatalf("expected TMPDIR and at least one CAMOU_CONFIG chunk, got sawTMP=%v chunks=%d", sawTMP, len(chunks))
	}
	if _, stale := chunks[9]; stale {
		t.Fatalf("expected stale CAMOU_CONFIG_9 to be stripped")
	}
	var joined strings.Builder
	for i := 1; i <= len(chunks); i++ {
		joined.WriteString(chunks[i])
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(joined.String()), &decoded); err != nil {
		t.Fatalf("reconstructed CAMOU_CONFIG JSON invalid: %v", err)
	}
}

func TestRunIncognitoLoginAutoFallbackBehavior(t *testing.T) {
	origCamou := camoufoxLoginRunner
	origChrome := chromeLoginRunner
	t.Cleanup(func() {
		camoufoxLoginRunner = origCamou
		chromeLoginRunner = origChrome
	})

	tmp := t.TempDir()
	camouBin := createMockCamoufoxBundle(t, filepath.Join(tmp, "camou"), "152.0.4-beta.29", nil)
	chromeBin := createMockChromeBinary(t, filepath.Join(tmp, "chrome"))

	// Case 1: Camoufox succeeds in auto mode -> Chrome is never invoked.
	camouCalled, chromeCalled := 0, 0
	camoufoxLoginRunner = func(_ context.Context, _ IsolatedLoginRequest, bin string, _ string) (IsolatedLoginResult, error) {
		camouCalled++
		return IsolatedLoginResult{AccountID: "alice", BrowserEngine: BrowserEngineCamoufox, BrowserBinary: bin, FingerprintApplied: true}, nil
	}
	chromeLoginRunner = func(_ context.Context, _ IsolatedLoginRequest, bin string) (IsolatedLoginResult, error) {
		chromeCalled++
		return IsolatedLoginResult{AccountID: "alice", BrowserEngine: BrowserEngineChrome, BrowserBinary: bin}, nil
	}

	res, err := RunIncognitoLogin(context.Background(), IsolatedLoginRequest{
		PreferredEngine: "auto",
		CamoufoxPath:    camouBin,
		BrowserPath:     chromeBin,
	})
	if err != nil {
		t.Fatalf("auto camoufox success returned err: %v", err)
	}
	if camouCalled != 1 || chromeCalled != 0 || res.BrowserEngine != BrowserEngineCamoufox {
		t.Fatalf("expected camoufox only, got camou=%d chrome=%d res=%+v", camouCalled, chromeCalled, res)
	}

	// Case 2: Camoufox fails to launch (ErrCamoufoxLaunchFailed) in auto mode -> automatically falls back to Chrome.
	camouCalled, chromeCalled = 0, 0
	camoufoxLoginRunner = func(_ context.Context, _ IsolatedLoginRequest, _ string, _ string) (IsolatedLoginResult, error) {
		camouCalled++
		return IsolatedLoginResult{}, fmt.Errorf("%w: missing libgtk-3.so.0", ErrCamoufoxLaunchFailed)
	}
	res, err = RunIncognitoLogin(context.Background(), IsolatedLoginRequest{
		PreferredEngine: "auto",
		CamoufoxPath:    camouBin,
		BrowserPath:     chromeBin,
	})
	if err != nil {
		t.Fatalf("auto fallback to chrome failed: %v", err)
	}
	if camouCalled != 1 || chromeCalled != 1 || res.BrowserEngine != BrowserEngineChrome || res.FallbackFrom != BrowserEngineCamoufox {
		t.Fatalf("expected fallback from camoufox to chrome, got camou=%d chrome=%d res=%+v", camouCalled, chromeCalled, res)
	}

	// Case 3: User closes Camoufox window (non-launch error) -> must NOT pop up a second Chrome window.
	camouCalled, chromeCalled = 0, 0
	camoufoxLoginRunner = func(_ context.Context, _ IsolatedLoginRequest, _ string, _ string) (IsolatedLoginResult, error) {
		camouCalled++
		return IsolatedLoginResult{}, errors.New("Camoufox browser window closed; login cancelled")
	}
	_, err = RunIncognitoLogin(context.Background(), IsolatedLoginRequest{
		PreferredEngine: "auto",
		CamoufoxPath:    camouBin,
		BrowserPath:     chromeBin,
	})
	if err == nil || chromeCalled != 0 {
		t.Fatalf("expected user cancel to abort without Chrome fallback, got err=%v chromeCalled=%d", err, chromeCalled)
	}

	// Case 4: Explicit camoufox mode must NOT fall back to Chrome even on launch failure.
	camouCalled, chromeCalled = 0, 0
	camoufoxLoginRunner = func(_ context.Context, _ IsolatedLoginRequest, _ string, _ string) (IsolatedLoginResult, error) {
		camouCalled++
		return IsolatedLoginResult{}, fmt.Errorf("%w: launch boom", ErrCamoufoxLaunchFailed)
	}
	_, err = RunIncognitoLogin(context.Background(), IsolatedLoginRequest{
		PreferredEngine: "camoufox",
		CamoufoxPath:    camouBin,
		BrowserPath:     chromeBin,
	})
	if !errors.Is(err, ErrCamoufoxLaunchFailed) || chromeCalled != 0 {
		t.Fatalf("expected explicit camoufox failure without fallback, got err=%v chromeCalled=%d", err, chromeCalled)
	}
}

func TestBiDiClientProtocolAndGoogleCookieFilter(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			var req map[string]any
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			id := req["id"]
			method, _ := req["method"].(string)
			switch method {
			case "session.new", "browsingContext.navigate", "session.end":
				_ = conn.WriteJSON(map[string]any{"id": id, "type": "success", "result": map[string]any{}})
			case "browsingContext.getTree":
				_ = conn.WriteJSON(map[string]any{
					"id":   id,
					"type": "success",
					"result": map[string]any{
						"contexts": []map[string]any{
							{"context": "ctx-other", "url": "https://example.com"},
							{"context": "ctx-gemini", "url": "https://gemini.google.com/app"},
						},
					},
				})
			case "script.evaluate":
				_ = conn.WriteJSON(map[string]any{
					"id":   id,
					"type": "success",
					"result": map[string]any{
						"type":   "success",
						"result": map[string]any{"type": "string", "value": `{"SNlM0e":"tok123","oPEP7c":"tester@gmail.com"}`},
					},
				})
			case "storage.getCookies":
				_ = conn.WriteJSON(map[string]any{
					"id":   id,
					"type": "success",
					"result": map[string]any{
						"cookies": []map[string]any{
							{
								"name":     "SAPISID",
								"value":    map[string]any{"type": "string", "value": "sap-val"},
								"domain":   ".google.com",
								"path":     "/",
								"secure":   true,
								"httpOnly": false,
								"sameSite": "none",
								"expiry":   1900000000,
							},
							{
								"name":     "__Secure-1PSID",
								"value":    map[string]any{"type": "string", "value": "psid-val"},
								"domain":   ".google.com",
								"path":     "/",
								"secure":   true,
								"httpOnly": true,
								"sameSite": "lax",
							},
							{
								"name":   "tracking",
								"value":  map[string]any{"type": "string", "value": "ignore-me"},
								"domain": ".example.org",
								"path":   "/",
							},
						},
					},
				})
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial mock BiDi: %v", err)
	}
	client := newBiDiClient(conn)
	defer client.close()

	ctx := context.Background()
	if err := client.sessionNew(ctx); err != nil {
		t.Fatalf("sessionNew: %v", err)
	}
	ctxs, err := client.listTopContexts(ctx)
	if err != nil || len(ctxs) != 2 {
		t.Fatalf("listTopContexts: %v %+v", err, ctxs)
	}
	chosen, err := pickPreferredBiDiContext(ctxs)
	if err != nil || chosen.ID != "ctx-gemini" {
		t.Fatalf("pickPreferredBiDiContext: %v %+v", err, chosen)
	}
	email, snlm0e := inspectGeminiPageOverBiDi(ctx, client)
	if email != "tester@gmail.com" || snlm0e != "tok123" {
		t.Fatalf("inspectGeminiPageOverBiDi got email=%q snlm0e=%q", email, snlm0e)
	}
	cookies, err := client.getGoogleCookies(ctx)
	if err != nil {
		t.Fatalf("getGoogleCookies: %v", err)
	}
	if len(cookies) != 2 || !hasRequiredGoogleCookies(cookies) {
		t.Fatalf("expected 2 google cookies only, got %+v", cookies)
	}
	if cookies[0].SameSite != "None" || cookies[1].SameSite != "Lax" {
		t.Fatalf("unexpected SameSite normalization: %+v", cookies)
	}
	if err := client.sessionEnd(ctx); err != nil {
		t.Fatalf("sessionEnd: %v", err)
	}
}

// TestLiveLocalCamoufoxBiDiSmoke verifies real Camoufox launch, CAMOU_CONFIG fingerprint injection,
// WebDriver BiDi connection, and clean shutdown when a local Camoufox binary is installed on this host.
func TestLiveLocalCamoufoxBiDiSmoke(t *testing.T) {
	camouBin, camouVer := FindLocalCamoufoxBinary("", "")
	if camouBin == "" {
		t.Skip("local Camoufox binary not installed on this host")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	profileDir := t.TempDir()
	tmpSubDir := filepath.Join(profileDir, "tmp")
	_ = os.MkdirAll(tmpSubDir, 0o700)

	ffMajor := parseCamoufoxFirefoxMajor(camouVer)
	fp := GenerateCamoufoxFingerprint(ffMajor, "en-US", "America/New_York")
	wantUA, _ := fp.Config["navigator.userAgent"].(string)

	launchCfg := FilterCamoufoxConfigForBinary(camouBin, fp.Config)
	prefs, err := buildCamoufoxUserPrefs("", fp)
	if err != nil {
		t.Fatalf("buildCamoufoxUserPrefs: %v", err)
	}
	if err := writeCamoufoxUserJS(profileDir, prefs); err != nil {
		t.Fatalf("writeCamoufoxUserJS: %v", err)
	}
	env, err := BuildCamoufoxEnv(os.Environ(), launchCfg, tmpSubDir)
	if err != nil {
		t.Fatalf("BuildCamoufoxEnv: %v", err)
	}

	cmd := exec.Command(camouBin, buildCamoufoxLaunchArgs(profileDir, true)...)
	cmd.Env = env
	configureIsolatedProcess(cmd)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start camoufox: %v", err)
	}
	procHandle, _ := attachIsolatedProcess(cmd)
	waitDone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(waitDone)
	}()
	defer func() {
		terminateIsolatedProcess(cmd, procHandle)
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
		}
		releaseIsolatedProcess(procHandle)
	}()

	endpoints := make(chan string, 2)
	var tail camoufoxOutputTail
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			tail.add(line)
			if ep := bidiWSURLPattern.FindString(line); ep != "" {
				select {
				case endpoints <- ep:
				default:
				}
			}
		}
	}()
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			line := sc.Text()
			tail.add(line)
			if ep := bidiWSURLPattern.FindString(line); ep != "" {
				select {
				case endpoints <- ep:
				default:
				}
			}
		}
	}()

	var ep string
	select {
	case ep = <-endpoints:
	case <-waitDone:
		t.Fatalf("camoufox exited early: %s", tail.summary())
	case <-ctx.Done():
		t.Fatalf("timed out waiting for BiDi endpoint: %s", tail.summary())
	}

	conn, _, err := websocket.DefaultDialer.DialContext(ctx, normalizeCamoufoxBiDiURL(ep), nil)
	if err != nil {
		t.Fatalf("dial live Camoufox BiDi (%s): %v", ep, err)
	}
	bidi := newBiDiClient(conn)
	defer bidi.close()

	if err := bidi.sessionNew(ctx); err != nil {
		t.Fatalf("live session.new: %v", err)
	}
	ctxs, err := bidi.listTopContexts(ctx)
	if err != nil || len(ctxs) == 0 {
		t.Fatalf("live listTopContexts: %v %+v", err, ctxs)
	}

	gotUA, err := bidi.evaluateString(ctx, ctxs[0].ID, "navigator.userAgent")
	if err != nil {
		t.Fatalf("evaluate navigator.userAgent: %v", err)
	}
	if gotUA != wantUA {
		t.Fatalf("CAMOU_CONFIG spoofed UA mismatch:\ngot:  %q\nwant: %q", gotUA, wantUA)
	}
	gotWebDriver, err := bidi.evaluateString(ctx, ctxs[0].ID, "String(navigator.webdriver)")
	if err != nil {
		t.Fatalf("evaluate navigator.webdriver: %v", err)
	}
	if gotWebDriver != "false" {
		t.Fatalf("expected navigator.webdriver == false in Camoufox, got %q", gotWebDriver)
	}
	gotPlatform, err := bidi.evaluateString(ctx, ctxs[0].ID, "navigator.platform")
	if err != nil {
		t.Fatalf("evaluate navigator.platform: %v", err)
	}
	if gotPlatform != "Win32" {
		t.Fatalf("expected spoofed navigator.platform == Win32, got %q", gotPlatform)
	}
	wantThreads := fmt.Sprint(fp.Config["navigator.hardwareConcurrency"])
	gotThreads, err := bidi.evaluateString(ctx, ctxs[0].ID, "String(navigator.hardwareConcurrency)")
	if err != nil {
		t.Fatalf("evaluate navigator.hardwareConcurrency: %v", err)
	}
	if gotThreads != wantThreads {
		t.Fatalf("expected spoofed navigator.hardwareConcurrency == %s, got %q", wantThreads, gotThreads)
	}

	if _, err := bidi.getGoogleCookies(ctx); err != nil {
		t.Fatalf("live storage.getCookies: %v", err)
	}
	_ = bidi.sessionEnd(ctx)
	t.Logf("Live Camoufox BiDi smoke passed: version=%s UA=%q platform=%q threads=%s webdriver=%s", camouVer, gotUA, gotPlatform, gotThreads, gotWebDriver)
}

func TestBuildCamoufoxLaunchArgsWindowsWaitForBrowser(t *testing.T) {
	args := buildCamoufoxLaunchArgs("/tmp/prof", false)
	if runtime.GOOS == "windows" {
		hasWait := false
		hasForeground := false
		for _, a := range args {
			if a == "-wait-for-browser" {
				hasWait = true
			}
			if a == "-foreground" {
				hasForeground = true
			}
		}
		if !hasWait || !hasForeground {
			t.Fatalf("expected Windows GUI launch args to contain -wait-for-browser and -foreground, got %v", args)
		}
	}
	if os.Getenv("TEST_CAMOUFOX_GUI_SMOKE") != "1" {
		return
	}
	camouBin, camouVer := FindLocalCamoufoxBinary("", "")
	if camouBin == "" {
		t.Skip("local Camoufox not installed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	profileDir := t.TempDir()
	tmpSubDir := filepath.Join(profileDir, "tmp")
	_ = os.MkdirAll(tmpSubDir, 0o700)
	ffMajor := parseCamoufoxFirefoxMajor(camouVer)
	fp := GenerateCamoufoxFingerprint(ffMajor, "en-US", "America/New_York")
	launchCfg := FilterCamoufoxConfigForBinary(camouBin, fp.Config)
	prefs, err := buildCamoufoxUserPrefs("", fp)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeCamoufoxUserJS(profileDir, prefs); err != nil {
		t.Fatal(err)
	}
	env, err := BuildCamoufoxEnv(os.Environ(), launchCfg, tmpSubDir)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(camouBin, buildCamoufoxLaunchArgs(profileDir, false)...)
	cmd.Env = env
	configureIsolatedProcess(cmd)
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start GUI camoufox: %v", err)
	}
	procHandle, _ := attachIsolatedProcess(cmd)
	waitDone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(waitDone)
	}()
	defer func() {
		terminateIsolatedProcess(cmd, procHandle)
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
		}
		releaseIsolatedProcess(procHandle)
	}()
	endpoints := make(chan string, 2)
	var tail camoufoxOutputTail
	go scanCamoufoxPipe(stdout, endpoints, &tail)
	go scanCamoufoxPipe(stderr, endpoints, &tail)
	var ep string
	select {
	case ep = <-endpoints:
	case <-waitDone:
		t.Fatalf("GUI camoufox exited early: %s", tail.summary())
	case <-ctx.Done():
		t.Fatalf("GUI camoufox BiDi timeout: %s", tail.summary())
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, normalizeCamoufoxBiDiURL(ep), nil)
	if err != nil {
		t.Fatalf("dial GUI BiDi: %v", err)
	}
	bidi := newBiDiClient(conn)
	defer bidi.close()
	if err := bidi.sessionNew(ctx); err != nil {
		t.Fatalf("GUI session.new: %v", err)
	}
	ctxs, err := bidi.listTopContexts(ctx)
	if err != nil || len(ctxs) == 0 {
		t.Fatalf("GUI listTopContexts: %v", err)
	}
	wd, err := bidi.evaluateString(ctx, ctxs[0].ID, "String(navigator.webdriver)")
	if err != nil || wd != "false" {
		t.Fatalf("GUI navigator.webdriver=%q err=%v", wd, err)
	}
	_ = bidi.sessionEnd(ctx)
	t.Logf("Live GUI Camoufox BiDi smoke passed: endpoint=%s webdriver=%s", ep, wd)
}

func TestDetectCamoufoxMultiVersionCacheLayout(t *testing.T) {
	tmp := t.TempDir()
	cacheDir := filepath.Join(tmp, "Cache")
	olderDir := filepath.Join(cacheDir, "browsers", "official", "152.0.4-beta.29-aaaa1111")
	activeDir := filepath.Join(cacheDir, "browsers", "official", "158.0.1-beta.41-2644bd14")

	_ = createMockCamoufoxBundle(t, olderDir, "152.0.4-beta.29", nil)
	activeBin := createMockCamoufoxBundle(t, activeDir, "158.0.1-beta.41", nil)

	// 1. config.json active_version points to a specific version directory.
	cfgPath := filepath.Join(cacheDir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{"active_version":"browsers/official/152.0.4-beta.29-aaaa1111"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	bin, ver := FindLocalCamoufoxBinary(cacheDir, "")
	if ver != "152.0.4-beta.29" || bin == "" {
		t.Fatalf("expected active_version 152.0.4-beta.29 from config.json, got bin=%q ver=%q", bin, ver)
	}

	// 2. Without config.json, globbing browsers/*/* picks the newest version directory first.
	if err := os.Remove(cfgPath); err != nil {
		t.Fatal(err)
	}
	bin2, ver2 := FindLocalCamoufoxBinary(cacheDir, "")
	if bin2 != activeBin || ver2 != "158.0.1-beta.41" {
		t.Fatalf("expected newest globbed version %s (158.0.1-beta.41), got bin=%q ver=%q", activeBin, bin2, ver2)
	}
}

func TestCamoufoxPersistentProfileReuseAndStagingPromotion(t *testing.T) {
	accountsRoot := t.TempDir()

	// 1. Fresh account login starts in a staging directory and promotes to <account>/camoufox-profile.
	stagingDir, persistent, reused, err := prepareCamoufoxProfileDir(accountsRoot, "")
	if err != nil {
		t.Fatalf("prepareCamoufoxProfileDir new login: %v", err)
	}
	if persistent || reused {
		t.Fatalf("expected new login staging profile (persistent=false reused=false), got persistent=%v reused=%v", persistent, reused)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "cookies.sqlite"), []byte("sqlite-mock"), 0o600); err != nil {
		t.Fatal(err)
	}
	accountDir := filepath.Join(accountsRoot, "alice-gmail-com")
	promoted, err := promoteCamoufoxStagingProfile(stagingDir, accountDir)
	if err != nil {
		t.Fatalf("promoteCamoufoxStagingProfile: %v", err)
	}
	wantProfileDir := filepath.Join(accountDir, CamoufoxProfileDirName)
	if promoted != wantProfileDir {
		t.Fatalf("promoted=%q want=%q", promoted, wantProfileDir)
	}

	// 2. Subsequent relogin of alice-gmail-com reuses the exact persistent profile directory.
	reloginDir, persistent2, reused2, err := prepareCamoufoxProfileDir(accountsRoot, "alice-gmail-com")
	if err != nil {
		t.Fatalf("prepareCamoufoxProfileDir relogin: %v", err)
	}
	if reloginDir != wantProfileDir || !persistent2 || !reused2 {
		t.Fatalf("expected persistent reused profile at %q, got dir=%q persistent=%v reused=%v", wantProfileDir, reloginDir, persistent2, reused2)
	}

	// 3. Legacy account with storage-state.json but no camoufox-profile yet: persistent=true, reused=false, seeds cookies.
	legacyDir := filepath.Join(accountsRoot, "legacy-gmail-com")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	seedState := auth.StorageState{
		Cookies: []auth.StateCookie{
			{Name: "ACCOUNT_CHOOSER", Value: "choosertok", Domain: ".google.com", Path: "/", Expires: float64(time.Now().Add(time.Hour).Unix()), Secure: true, HTTPOnly: true},
		},
	}
	rawSeed, _ := json.Marshal(seedState)
	if err := os.WriteFile(filepath.Join(legacyDir, storageFileName), rawSeed, 0o600); err != nil {
		t.Fatal(err)
	}
	legacyProfile, persistent3, reused3, err := prepareCamoufoxProfileDir(accountsRoot, "legacy-gmail-com")
	if err != nil {
		t.Fatalf("prepareCamoufoxProfileDir legacy: %v", err)
	}
	if legacyProfile != filepath.Join(legacyDir, CamoufoxProfileDirName) || !persistent3 || reused3 {
		t.Fatalf("expected new persistent profile for legacy account, got dir=%q persistent=%v reused=%v", legacyProfile, persistent3, reused3)
	}
	loadedSeeds := loadSeedCookiesFromAccountDir(legacyDir)
	if len(loadedSeeds) != 1 || loadedSeeds[0].Name != "ACCOUNT_CHOOSER" {
		t.Fatalf("expected 1 seed cookie ACCOUNT_CHOOSER, got %+v", loadedSeeds)
	}
}

func TestBiDiSetCookiesSkipsExpiredAndNonGoogle(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var received []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			var req map[string]any
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			if req["method"] == "storage.setCookie" {
				if params, ok := req["params"].(map[string]any); ok {
					received = append(received, params)
				}
			}
			_ = conn.WriteJSON(map[string]any{
				"id":     req["id"],
				"type":   "success",
				"result": map[string]any{},
			})
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	bidi := newBiDiClient(conn)
	defer bidi.close()

	applied := bidi.setCookies(context.Background(), []auth.StateCookie{
		{Name: "ACCOUNT_CHOOSER", Value: "tok1", Domain: ".google.com", Path: "/", Expires: float64(time.Now().Add(time.Hour).Unix()), Secure: true, HTTPOnly: true, SameSite: "None"},
		{Name: "EXPIRED", Value: "old", Domain: ".google.com", Path: "/", Expires: float64(time.Now().Add(-time.Hour).Unix()), Secure: true},
		{Name: "OTHER", Value: "ext", Domain: ".example.com", Path: "/", Expires: float64(time.Now().Add(time.Hour).Unix())},
	})
	if applied != 1 || len(received) != 1 {
		t.Fatalf("expected exactly 1 valid Google cookie installed, got applied=%d received=%d", applied, len(received))
	}
	cookieObj, _ := received[0]["cookie"].(map[string]any)
	if cookieObj["name"] != "ACCOUNT_CHOOSER" || cookieObj["sameSite"] != "none" {
		t.Fatalf("unexpected BiDi cookie payload: %+v", cookieObj)
	}
}
