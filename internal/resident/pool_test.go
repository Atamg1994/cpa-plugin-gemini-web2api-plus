package resident

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/gorilla/websocket"
)

func TestCookieConversionPreservesHostOnlyAndDomain(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	in := []gemini.Cookie{
		{
			Name:     "__Secure-1PSID",
			Value:    "sid-val",
			Domain:   ".google.com",
			Path:     "/",
			Expires:  now.Add(time.Hour).Unix(),
			HTTPOnly: true,
			Secure:   true,
			SameSite: "None",
		},
		{
			Name:     "__Host-GAPS",
			Value:    "host-val",
			Domain:   "gemini.google.com",
			Path:     "/",
			Expires:  -1,
			HTTPOnly: true,
			Secure:   true,
		},
		{
			Name:    "EXPIRED",
			Value:   "old",
			Domain:  ".google.com",
			Expires: now.Add(-time.Minute).Unix(),
		},
	}

	params := toCDPCookies(in, now)
	if len(params) != 2 {
		t.Fatalf("expected 2 non-expired cookies, got %d", len(params))
	}

	// Domain cookie keeps leading dot.
	if params[0].Domain != ".google.com" || params[0].URL != "https://google.com/" {
		t.Fatalf("domain cookie broken: %+v", params[0])
	}
	// Host-only cookie omits Domain and supplies exact host URL.
	if params[1].Domain != "" || params[1].URL != "https://gemini.google.com/" || !params[1].Secure {
		t.Fatalf("host-only cookie broken: %+v", params[1])
	}

	roundTrip := fromCDPCookies([]cdpCookie{
		{Name: "__Secure-1PSID", Value: "sid-val", Domain: ".google.com", Path: "/", Expires: float64(now.Add(time.Hour).Unix()), Secure: true, HTTPOnly: true, SameSite: "None"},
		{Name: "__Host-GAPS", Value: "host-val", Domain: "gemini.google.com", Path: "/", Expires: -1, Secure: true, HTTPOnly: true},
		{Name: "OTHER", Value: "ignore", Domain: ".example.com", Path: "/"},
	})
	if len(roundTrip) != 2 {
		t.Fatalf("expected 2 Google cookies, got %d", len(roundTrip))
	}
	if roundTrip[0].Domain != ".google.com" {
		t.Fatalf("expected .google.com preserved, got %q", roundTrip[0].Domain)
	}
	if roundTrip[1].Domain != "gemini.google.com" {
		t.Fatalf("expected host-only gemini.google.com preserved without leading dot, got %q", roundTrip[1].Domain)
	}
}

func TestCDPClientMultiplexedCallAndEvents(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			var req cdpRequest
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			// Emit an event on this session before returning RPC response.
			if req.Method == "Test.emit" {
				_ = conn.WriteJSON(map[string]any{
					"sessionId": req.SessionID,
					"method":    "Runtime.bindingCalled",
					"params": map[string]any{
						"name":    residentStreamBinding,
						"payload": `{"id":"s1","type":"chunk","data":"hello"}`,
					},
				})
			}
			_ = conn.WriteJSON(map[string]any{
				"id":        req.ID,
				"sessionId": req.SessionID,
				"result":    map[string]any{"echo": req.Method, "sid": req.SessionID},
			})
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	client, err := dialCDP(context.Background(), wsURL)
	if err != nil {
		t.Fatalf("dialCDP failed: %v", err)
	}
	defer client.Close()

	evCh := make(chan string, 1)
	unsub := client.Subscribe("sess-A", func(method string, params json.RawMessage) {
		if method == "Runtime.bindingCalled" {
			evCh <- string(params)
		}
	})
	defer unsub()

	otherCalled := false
	unsubOther := client.Subscribe("sess-B", func(string, json.RawMessage) {
		otherCalled = true
	})
	defer unsubOther()

	var out struct {
		Echo string `json:"echo"`
		SID  string `json:"sid"`
	}
	if err := client.Call(context.Background(), "sess-A", "Test.emit", nil, &out); err != nil {
		t.Fatalf("Call failed: %v", err)
	}
	if out.Echo != "Test.emit" || out.SID != "sess-A" {
		t.Fatalf("unexpected call result: %+v", out)
	}

	select {
	case got := <-evCh:
		if !strings.Contains(got, "hello") {
			t.Fatalf("unexpected binding event payload: %s", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for session-scoped CDP event")
	}
	if otherCalled {
		t.Fatal("event leaked to unrelated session subscriber")
	}
}

func TestResidentStreamPushAndFail(t *testing.T) {
	sess := newAccountSession(nil, context.Background(), AccountConfig{AccountID: "acc-1"})
	st := newResidentStream(sess, "s1")
	sess.streams["s1"] = st

	st.push(bridgeStreamEvent{ID: "s1", Type: "chunk", Data: "part-1"})
	st.push(bridgeStreamEvent{ID: "s1", Type: "chunk", Data: "part-2"})
	st.push(bridgeStreamEvent{ID: "s1", Type: "eof"})

	c1, err := st.ReadChunk(context.Background())
	if err != nil || c1 != "part-1" {
		t.Fatalf("chunk 1 mismatch: %q, %v", c1, err)
	}
	c2, err := st.ReadChunk(context.Background())
	if err != nil || c2 != "part-2" {
		t.Fatalf("chunk 2 mismatch: %q, %v", c2, err)
	}
	if _, err := st.ReadChunk(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}

	// Verify failAllStreams unblocks pending readers with the failure error.
	st2 := newResidentStream(sess, "s2")
	sess.streams["s2"] = st2
	errCh := make(chan error, 1)
	go func() {
		_, err := st2.ReadChunk(context.Background())
		errCh <- err
	}()
	sess.failAllStreams(errTargetCrashed)
	select {
	case err := <-errCh:
		if !errors.Is(err, errTargetCrashed) {
			t.Fatalf("expected errTargetCrashed, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("failAllStreams did not unblock ReadChunk")
	}
}

func TestPoolDisabledLifecycle(t *testing.T) {
	pool := NewPool(context.Background(), PoolOptions{Enabled: false})
	defer pool.Close()

	if pool.Enabled() {
		t.Fatal("expected pool disabled")
	}
	if _, err := pool.Attach(context.Background(), AccountConfig{AccountID: "a1"}); err == nil {
		t.Fatal("expected Attach error on disabled pool")
	}
	st := pool.Status()
	if st.Enabled || st.Running || st.AccountsTotal != 0 {
		t.Fatalf("unexpected status on disabled pool: %+v", st)
	}
	pool.Detach("non-existent", nil)
	pool.StopAll()
	pool.Close()
}
