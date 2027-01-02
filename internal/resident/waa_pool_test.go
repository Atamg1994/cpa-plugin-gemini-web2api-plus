package resident

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/waa"
)

type stubWAAVM struct {
	accountID  string
	mu         sync.Mutex
	closed     bool
	proofCalls int
	lastQH     string
	lastCID    string
	lastPRQID  string
	lastPRSID  string
}

func (v *stubWAAVM) GeminiProof(_ context.Context, qh, cid, prqid, prsid string) (string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.proofCalls++
	v.lastQH = qh
	v.lastCID = cid
	v.lastPRQID = prqid
	v.lastPRSID = prsid
	return "!stub-proof-" + v.accountID, nil
}

func (v *stubWAAVM) RefreshSnapshot(context.Context) (string, error) {
	return "refresh-snap-" + v.accountID, nil
}

func (v *stubWAAVM) Close() {
	v.mu.Lock()
	v.closed = true
	v.mu.Unlock()
}

func (v *stubWAAVM) isClosed() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.closed
}

func TestNormalizeWorkerMode(t *testing.T) {
	cases := []struct {
		raw    string
		legacy bool
		def    string
		want   string
	}{
		{"", false, WorkerModeOff, WorkerModeOff},
		{"", false, WorkerModeWAA, WorkerModeWAA},
		{"", true, WorkerModeWAA, WorkerModeBrowser},
		{"waa", true, WorkerModeOff, WorkerModeWAA},
		{"spidermonkey", false, WorkerModeOff, WorkerModeWAA},
		{"browser", false, WorkerModeWAA, WorkerModeBrowser},
		{"chrome", false, WorkerModeWAA, WorkerModeBrowser},
		{"off", true, WorkerModeWAA, WorkerModeOff},
		{"disabled", true, WorkerModeWAA, WorkerModeOff},
	}
	for _, tc := range cases {
		if got := NormalizeWorkerMode(tc.raw, tc.legacy, tc.def); got != tc.want {
			t.Errorf("NormalizeWorkerMode(%q, %v, %q) = %q, want %q", tc.raw, tc.legacy, tc.def, got, tc.want)
		}
	}
}

func TestWAAPoolWarmWorkersQuotaAndLazyActivation(t *testing.T) {
	var boots atomic.Int32
	pool := newWAAPool(context.Background(), waaPoolOptions{
		WarmWorkers:            1,
		MaxActiveWorkers:       0,
		WarmStartupConcurrency: 2,
		BootVM: func(_ context.Context, s *waaAccountSession, _, _ string) (waaVMHandle, string, error) {
			boots.Add(1)
			return &stubWAAVM{accountID: s.cfg.AccountID}, "hash-" + s.cfg.AccountID, nil
		},
	})
	defer pool.Close()

	s1, err := pool.Attach(context.Background(), AccountConfig{AccountID: "acc-1"})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := pool.Attach(context.Background(), AccountConfig{AccountID: "acc-2"})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s1.Status().BotGuardReady {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !s1.Status().BotGuardReady {
		t.Fatalf("expected acc-1 to prewarm with warm_workers=1, got status %+v", s1.Status())
	}
	// acc-2 must stay in standby (0 eager boots) until first SignBotGuard call.
	time.Sleep(40 * time.Millisecond)
	if st2 := s2.Status(); st2.State != "standby" || st2.BotGuardReady {
		t.Fatalf("expected acc-2 in standby when warm_workers=1, got %+v", st2)
	}
	if got := boots.Load(); got != 1 {
		t.Fatalf("expected exactly 1 eager boot, got %d", got)
	}

	// On-demand SignBotGuard lazily boots acc-2 and produces paired proof + salt.
	tok, err := s2.SignBotGuard(context.Background(), "", "c_123", "", "")
	if err != nil {
		t.Fatalf("lazy SignBotGuard failed: %v", err)
	}
	if tok.Response != "!stub-proof-acc-2" || len(tok.Salt) != 32 {
		t.Fatalf("unexpected token: %+v", tok)
	}
	if !s2.Status().BotGuardReady || boots.Load() != 2 {
		t.Fatalf("expected acc-2 ready after lazy sign, boots=%d status=%+v", boots.Load(), s2.Status())
	}
}

func TestWAAPoolMaxActiveWorkersLRUEviction(t *testing.T) {
	var mu sync.Mutex
	vms := map[string]*stubWAAVM{}
	pool := newWAAPool(context.Background(), waaPoolOptions{
		WarmWorkers:            0, // pure on-demand so activation order is deterministic
		MaxActiveWorkers:       2,
		WarmStartupConcurrency: 2,
		BootVM: func(_ context.Context, s *waaAccountSession, _, _ string) (waaVMHandle, string, error) {
			vm := &stubWAAVM{accountID: s.cfg.AccountID}
			mu.Lock()
			vms[s.cfg.AccountID] = vm
			mu.Unlock()
			return vm, "h-" + s.cfg.AccountID, nil
		},
	})
	defer pool.Close()

	s1, _ := pool.Attach(context.Background(), AccountConfig{AccountID: "acc-1"})
	s2, _ := pool.Attach(context.Background(), AccountConfig{AccountID: "acc-2"})
	s3, _ := pool.Attach(context.Background(), AccountConfig{AccountID: "acc-3"})

	if _, err := s1.SignBotGuard(context.Background(), "", "", "", ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)
	if _, err := s2.SignBotGuard(context.Background(), "", "", "", ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)
	// Touch acc-1 again so acc-2 becomes the LRU candidate.
	if _, err := s1.SignBotGuard(context.Background(), "", "", "", ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)

	// Activating acc-3 must evict LRU acc-2 while keeping acc-1 active.
	if _, err := s3.SignBotGuard(context.Background(), "", "", "", ""); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	vm1, vm2, vm3 := vms["acc-1"], vms["acc-2"], vms["acc-3"]
	mu.Unlock()
	if vm1.isClosed() || vm3.isClosed() {
		t.Fatalf("expected acc-1 and acc-3 to stay active, closed: vm1=%v vm3=%v", vm1.isClosed(), vm3.isClosed())
	}
	if !vm2.isClosed() || s2.Status().State != "standby" || s2.Status().BotGuardReady {
		t.Fatalf("expected LRU acc-2 to be evicted to standby, vm2Closed=%v status=%+v", vm2.isClosed(), s2.Status())
	}
	st := pool.Status()
	if st.ActiveWorkers != 2 || st.StandbyWorkers != 1 {
		t.Fatalf("expected active=2 standby=1, got %+v", st)
	}

	// Hitting evicted acc-2 later seamlessly re-activates it (evicting acc-1 as new LRU).
	if _, err := s2.SignBotGuard(context.Background(), "", "", "", ""); err != nil {
		t.Fatalf("re-activating evicted acc-2 failed: %v", err)
	}
	if !s2.Status().BotGuardReady || s1.Status().State != "standby" {
		t.Fatalf("expected acc-2 active and acc-1 evicted, s1=%+v s2=%+v", s1.Status(), s2.Status())
	}
}

func TestWAAPoolWarmStartupConcurrencyLimit(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var totalBoots atomic.Int32

	pool := newWAAPool(context.Background(), waaPoolOptions{
		WarmWorkers:            -1,
		MaxActiveWorkers:       0,
		WarmStartupConcurrency: 2,
		BootVM: func(_ context.Context, s *waaAccountSession, _, _ string) (waaVMHandle, string, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(30 * time.Millisecond)
			inFlight.Add(-1)
			totalBoots.Add(1)
			return &stubWAAVM{accountID: s.cfg.AccountID}, "h", nil
		},
	})
	defer pool.Close()

	for _, id := range []string{"a1", "a2", "a3", "a4", "a5"} {
		if _, err := pool.Attach(context.Background(), AccountConfig{AccountID: id}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if totalBoots.Load() == 5 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if totalBoots.Load() != 5 {
		t.Fatalf("expected 5 boots completed, got %d", totalBoots.Load())
	}
	if peak := maxInFlight.Load(); peak > 2 {
		t.Fatalf("expected warm_startup_concurrency<=2, observed peak=%d", peak)
	}
}

// TestWAAPoolEndToEndRealSpiderMonkeyGeminiProof 验证完整链路：
// Waa/Create 请求头/载荷 -> Base64+97 challenge 解码 -> 解释器下载与磁盘缓存校验 -> 真实 SpiderMonkey VM 执行 ->
// {"fxd":{"qh","cid","prqid","prsid"}} 在顶层 Realm JSON.parse 传入 snapshot -> 返回成对 BotGuardToken。
func TestWAAPoolEndToEndRealSpiderMonkeyGeminiProof(t *testing.T) {
	// Minimal BotGuard-compatible interpreter that asserts the snapshot binding object belongs to the
	// account top-level Realm and encodes fxd fields back in the proof string.
	interpreterJS := `var TestGeminiBG = {
  a: function(program, initCb) {
    initCb(
      function(cb, opts) {
        var arg = opts && opts[0];
        if (!arg || !arg.fxd || !(arg instanceof Object)) {
          cb("E:BAD_ARG");
          return;
        }
        cb("!sm_" + program + "_" + arg.fxd.qh + "_" + arg.fxd.cid + "_" + arg.fxd.prqid + "_" + arg.fxd.prsid);
      },
      function() {}
    );
  }
};`
	interpHash := waa.InterpreterHash([]byte(interpreterJS))

	var serverURL string
	var gotAuthHeader string
	var gotAPIKey string
	var gotOrigin string
	var gotCreateBody string
	var interpreterHits atomic.Int32
	var cookieMerged atomic.Bool

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/waa/create":
			gotAuthHeader = r.Header.Get("Authorization")
			gotAPIKey = r.Header.Get("X-Goog-Api-Key")
			gotOrigin = r.Header.Get("Origin")
			var payload []string
			_ = json.NewDecoder(r.Body).Decode(&payload)
			rawReq, _ := json.Marshal(payload)
			gotCreateBody = string(rawReq)

			// Pack challenge exactly as Google waa-pa does: outer[1] = base64(byte - 97) of 8-slot JSPB array.
			inner, _ := json.Marshal([]any{
				"msg-1",
				nil,
				[]any{serverURL + "/interp.js"},
				interpHash,
				"prog123",
				"TestGeminiBG",
				nil,
				"",
			})
			shifted := make([]byte, len(inner))
			for i, b := range inner {
				shifted[i] = byte(int(b) - 97)
			}
			encoded := base64.StdEncoding.EncodeToString(shifted)
			http.SetCookie(w, &http.Cookie{
				Name:     "__Secure-1PSIDCC",
				Value:    "rotated-sidcc",
				Domain:   ".google.com",
				Path:     "/",
				Secure:   true,
				HttpOnly: true,
			})
			w.Header().Set("Content-Type", "application/json+protobuf")
			_, _ = w.Write([]byte(`[null,"` + encoded + `"]`))
		case "/interp.js":
			interpreterHits.Add(1)
			w.Header().Set("Content-Type", "application/javascript")
			_, _ = w.Write([]byte(interpreterJS))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	serverURL = srv.URL

	cacheDir := filepath.Join(t.TempDir(), "waa-cache")
	// Clear memory cache entry for this test hash to verify disk cache creation cleanly.
	waaInterpreterMemCache.Delete(interpHash)
	defer waaInterpreterMemCache.Delete(interpHash)

	pool := newWAAPool(context.Background(), waaPoolOptions{
		WarmWorkers:            0,
		MaxActiveWorkers:       0,
		WarmStartupConcurrency: 1,
		CacheDir:               cacheDir,
		CreateURL:              srv.URL + "/waa/create",
		HTTPClient: func(string) (*http.Client, error) {
			return srv.Client(), nil
		},
	})
	defer pool.Close()

	cookies := []gemini.Cookie{
		{Name: "SAPISID", Value: "sap-val", Domain: ".google.com", Path: "/"},
		{Name: "__Secure-1PAPISID", Value: "sap1p-val", Domain: ".google.com", Path: "/"},
		{Name: "__Secure-3PAPISID", Value: "sap3p-val", Domain: ".google.com", Path: "/"},
		{Name: "__Secure-1PSID", Value: "psid-val", Domain: ".google.com", Path: "/", HTTPOnly: true},
	}

	sess, err := pool.Attach(context.Background(), AccountConfig{
		AccountID:     "acc-real-sm",
		ClientProfile: "desktop",
		Cookies:       func() []gemini.Cookie { return cookies },
		OnCookiesUpdated: func(updated []gemini.Cookie) {
			for _, c := range updated {
				if c.Name == "__Secure-1PSIDCC" && c.Value == "rotated-sidcc" {
					cookieMerged.Store(true)
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tok, err := sess.SignBotGuard(ctx, "", "c_xyz", "r_p", "rc_p")
	if err != nil {
		t.Fatalf("real SpiderMonkey SignBotGuard failed: %v", err)
	}

	wantSum := sha256.Sum256([]byte("" + tok.Salt))
	wantQH := hex.EncodeToString(wantSum[:])
	wantProof := "!sm_prog123_" + wantQH + "_c_xyz_r_p_rc_p"
	if tok.Response != wantProof {
		t.Fatalf("unexpected SpiderMonkey proof:\n got: %s\nwant: %s", tok.Response, wantProof)
	}
	if gotCreateBody != `["br1aemAN9owlYRs9NnsA"]` {
		t.Fatalf("unexpected Waa/Create request body: %s", gotCreateBody)
	}
	if gotAPIKey != geminiWAAAPIKey || gotOrigin != geminiOrigin || !strings.Contains(gotAuthHeader, "SAPISIDHASH ") {
		t.Fatalf("unexpected Waa/Create headers: apiKey=%q origin=%q auth=%q", gotAPIKey, gotOrigin, gotAuthHeader)
	}
	if !cookieMerged.Load() {
		t.Fatalf("expected rotated __Secure-1PSIDCC from Waa/Create response to be forwarded via OnCookiesUpdated")
	}
	if interpreterHits.Load() != 1 {
		t.Fatalf("expected 1 interpreter fetch, got %d", interpreterHits.Load())
	}
	if _, err := os.Stat(filepath.Join(cacheDir, interpHash+".js")); err != nil {
		t.Fatalf("expected interpreter disk cache written to %s: %v", cacheDir, err)
	}
}
