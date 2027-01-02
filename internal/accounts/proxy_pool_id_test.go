package accounts

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

// TestSetProxyResolvesPoolProxyPassword verifies that selecting a password-protected pool proxy persists the real proxy URL with password rather than the redacted placeholder.
func TestSetProxyResolvesPoolProxyPassword(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, "acc", "storage-state.json")
	state := auth.StorageState{
		Cookies: []auth.StateCookie{
			{Name: "SAPISID", Value: "s", Domain: ".google.com", Path: "/", Secure: true},
			{Name: "__Secure-1PSID", Value: "p", Domain: ".google.com", Path: "/", Secure: true},
		},
		Metadata: auth.Metadata{ID: "acc", Disabled: true},
	}
	f, err := auth.New(statePath, state)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Write(); err != nil {
		t.Fatal(err)
	}
	loaded, err := auth.Load(statePath)
	if err != nil {
		t.Fatal(err)
	}

	rawProxy := "http://alice:real-secret@127.0.0.1:18081"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := balancer.NewAccountPool(time.Minute, time.Hour)
	mgr := New(ctx, pool, Settings{
		InitTimeout:   time.Second,
		RetryInterval: time.Minute,
		Proxy:         rawProxy,
		AuthDir:       dir,
	})
	mgr.Start([]auth.LoadedAccount{loaded.Account()})

	statuses := mgr.ProxyStatus()
	if len(statuses) != 1 {
		t.Fatalf("statuses = %+v", statuses)
	}
	// Frontend dropdown passes the opaque ID statuses[0].ID, which the server resolves to the real URL and writes to the account file.
	selected := statuses[0].ID
	if selected == "" || selected == statuses[0].URL {
		t.Fatalf("expected opaque pool proxy ID, got %+v", statuses[0])
	}
	if err := mgr.SetProxy("acc", selected); err != nil {
		t.Fatalf("SetProxy err = %v", err)
	}
	reloaded, err := auth.Load(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if got := reloaded.Metadata().Proxy; got != rawProxy {
		t.Fatalf("saved proxy = %q, want real proxy %q", got, rawProxy)
	}
	mgr.Close()
}

func TestManagerPauseResumeAndClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := balancer.NewAccountPool(time.Minute, time.Hour)
	mgr := New(ctx, pool, Settings{
		InitTimeout:   200 * time.Millisecond,
		RetryInterval: time.Minute,
		AuthDir:       t.TempDir(),
	})
	mgr.Start(nil)
	mgr.Pause()
	mgr.mu.Lock()
	paused := mgr.paused
	proxyCancel := mgr.proxyCancel
	guest := mgr.guest
	mgr.mu.Unlock()
	if !paused || proxyCancel != nil || guest != nil {
		t.Fatalf("expected manager paused with proxy watcher & guest stopped, got paused=%v proxyCancel=%v guest=%v", paused, proxyCancel != nil, guest != nil)
	}

	mgr.Resume(false)
	mgr.mu.Lock()
	pausedAfter := mgr.paused
	hasWatcher := mgr.proxyCancel != nil
	mgr.mu.Unlock()
	if pausedAfter || !hasWatcher {
		t.Fatalf("expected manager resumed with proxy watcher running, got paused=%v hasWatcher=%v", pausedAfter, hasWatcher)
	}

	mgr.Close()
	mgr.mu.Lock()
	closedWatcher := mgr.proxyCancel == nil
	mgr.mu.Unlock()
	if !closedWatcher {
		t.Fatalf("expected Close to stop proxy watcher")
	}
}

func TestSetEnabledWriteErrorRestartsAccountWorker(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod read-only dir test requires non-root POSIX")
	}
	dir := t.TempDir()
	accDir := filepath.Join(dir, "acc")
	statePath := filepath.Join(accDir, "storage-state.json")
	state := auth.StorageState{
		Cookies: []auth.StateCookie{
			{Name: "SAPISID", Value: "s", Domain: ".google.com", Path: "/", Secure: true},
			{Name: "__Secure-1PSID", Value: "p", Domain: ".google.com", Path: "/", Secure: true},
		},
		Metadata: auth.Metadata{ID: "acc", Disabled: false},
	}
	f, err := auth.New(statePath, state)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Write(); err != nil {
		t.Fatal(err)
	}
	loaded, err := auth.Load(statePath)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := balancer.NewAccountPool(time.Minute, time.Hour)
	mgr := New(ctx, pool, Settings{
		InitTimeout:   150 * time.Millisecond,
		RetryInterval: time.Minute,
		AuthDir:       dir,
	})
	defer mgr.Close()
	mgr.Start([]auth.LoadedAccount{loaded.Account()})

	if err := os.Chmod(accDir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(accDir, 0o700)

	if err := mgr.SetEnabled("acc", false); err == nil {
		t.Fatal("expected SetEnabled to fail when storage dir is read-only")
	}
	if loaded.Metadata().Disabled {
		t.Fatal("expected auth.File in-memory Disabled flag rolled back to false on write failure")
	}
	mgr.mu.Lock()
	entry := mgr.accounts["acc"]
	hasWorker := entry != nil && entry.cancel != nil
	mgr.mu.Unlock()
	if !hasWorker {
		t.Fatal("expected account lifecycle goroutine to be restarted after SetEnabled write failure")
	}
}

func TestGuestDisabledPauseStartRaceAndCooldownPreservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool := balancer.NewAccountPool(time.Minute, time.Hour)
	mgr := New(ctx, pool, Settings{
		InitTimeout:   150 * time.Millisecond,
		RetryInterval: time.Minute,
		Proxy:         "http://127.0.0.1:18080",
		AuthDir:       t.TempDir(),
		GuestEnabled:  false,
	})
	defer mgr.Close()

	mgr.Start(nil)
	if st := pool.Status(); st.Guest != nil {
		t.Fatalf("expected no guest in pool when GuestEnabled=false, got %+v", st.Guest)
	}
	mgr.SetSettings(Settings{
		InitTimeout:   150 * time.Millisecond,
		RetryInterval: time.Minute,
		Proxy:         "http://127.0.0.1:18081",
		AuthDir:       mgr.Settings().AuthDir,
		Concurrency:   2,
		GuestEnabled:  false,
	})
	if st := pool.Status(); st.Guest != nil {
		t.Fatalf("expected SetSettings with GuestEnabled=false not to revive guest, got %+v", st.Guest)
	}
	mgr.moveAccounts([]string{gemini.GuestID})
	if st := pool.Status(); st.Guest != nil {
		t.Fatalf("expected moveAccounts not to revive disabled guest, got %+v", st.Guest)
	}

	pool2 := balancer.NewAccountPool(time.Minute, time.Hour)
	mgr2 := New(ctx, pool2, Settings{
		InitTimeout:   150 * time.Millisecond,
		RetryInterval: time.Minute,
		AuthDir:       t.TempDir(),
		GuestEnabled:  true,
	})
	defer mgr2.Close()

	dummyClient, err := gemini.NewClient(gemini.AccountSource{ID: "cool@example.com"}, "", false)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	pool2.Add(dummyClient, "cool@example.com")
	pool2.ReportFailure("cool@example.com", "", &gemini.ProtocolError{HTTPStatus: 429, Code: 1095, Message: "rate limit"})
	if len(pool2.Cooldowns()) == 0 {
		t.Fatal("expected active cooldown on cool@example.com")
	}

	mgr2.Pause()
	if !mgr2.isPaused() {
		t.Fatal("expected manager to be paused")
	}
	mgr2.Start([]auth.LoadedAccount{{ID: "cool@example.com"}})
	if !mgr2.isPaused() {
		t.Fatal("expected Start() not to clear paused flag set before Start()")
	}
	if st := pool2.Status(); st.Guest != nil {
		t.Fatalf("expected no guest started while paused, got %+v", st.Guest)
	}
	mgr2.mu.Lock()
	entry := mgr2.accounts["cool@example.com"]
	hasWorkerWhilePaused := entry != nil && entry.cancel != nil
	hasWatcherWhilePaused := mgr2.proxyCancel != nil
	mgr2.mu.Unlock()
	if hasWorkerWhilePaused || hasWatcherWhilePaused {
		t.Fatalf("expected no worker (%v) or proxy watcher (%v) launched while paused", hasWorkerWhilePaused, hasWatcherWhilePaused)
	}
	if verifyErr := mgr2.Verify("cool@example.com"); verifyErr == nil || !strings.Contains(verifyErr.Error(), "paused") {
		t.Fatalf("expected Verify while paused to return explicit paused error, got %v", verifyErr)
	}

	mgr2.Resume(false)
	pool2.MarkReady("cool@example.com")
	if cds := pool2.Cooldowns(); len(cds) == 0 {
		t.Fatalf("expected Pause -> Resume -> MarkReady to preserve unexpired cooldown")
	}
	if st := pool2.Status(); st.Guest != nil {
		t.Fatalf("expected Resume(false) to keep guest absent from pool, got %+v", st.Guest)
	}
}
