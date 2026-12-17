package gemini

import (
	"net/url"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"

	http "github.com/bogdanfinn/fhttp"
)

// TestCookieSaveDoesNotBlockRead verifies that persisting cookies does not block in-memory reads or subsequent updates, save callbacks execute serially in order, and the final persisted snapshot matches memory.
func TestCookieSaveDoesNotBlockRead(t *testing.T) {
	saveEntered := make(chan struct{})
	releaseSave := make(chan struct{})
	var firstCall atomic.Bool
	var inSave atomic.Bool
	var saveCalls int
	// lastSaved has no extra lock so -race also verifies save callbacks (including import writing item.state.Cookies) are never invoked concurrently.
	var lastSaved []Cookie

	c := &Client{
		cookies: map[string]Cookie{
			cookieKey(Cookie{Name: "__Secure-1PSID", Domain: ".google.com", Path: "/"}): {
				Name: "__Secure-1PSID", Value: "sid", Domain: ".google.com", Path: "/", Secure: true, HTTPOnly: true,
			},
		},
		save: func(cookies []Cookie) error {
			if !inSave.CompareAndSwap(false, true) {
				t.Error("save callback invoked concurrently")
			}
			defer inSave.Store(false)
			if firstCall.CompareAndSwap(false, true) {
				close(saveEntered)
				<-releaseSave
			}
			saveCalls++
			lastSaved = append([]Cookie(nil), cookies...)
			return nil
		},
	}

	u, _ := url.Parse("https://gemini.google.com/")
	respOne := &http.Response{
		Header: http.Header{
			"Set-Cookie": []string{"__Secure-1PSIDTS=one; Path=/; Domain=.google.com; Secure; HttpOnly"},
		},
	}
	respTwo := &http.Response{
		Header: http.Header{
			"Set-Cookie": []string{"__Secure-1PSIDTS=two; Path=/; Domain=.google.com; Secure; HttpOnly"},
		},
	}
	cookieVal := func(cookies []Cookie, name string) string {
		for _, cookie := range cookies {
			if cookie.Name == name {
				return cookie.Value
			}
		}
		return ""
	}

	doneOne := make(chan error, 1)
	go func() { doneOne <- c.absorbResponseCookies(u, respOne) }()
	<-saveEntered

	// Read the in-memory snapshot while save is blocked: if reading waited on the save lock, this would block.
	if got := cookieVal(c.cookieSnapshot(), "__Secure-1PSIDTS"); got != "one" {
		close(releaseSave)
		t.Fatalf("read __Secure-1PSIDTS = %q while save blocked, want one", got)
	}

	// Concurrently write a new cookie while save is blocked; neither memory update nor reads wait on disk writes.
	doneTwo := make(chan error, 1)
	go func() { doneTwo <- c.absorbResponseCookies(u, respTwo) }()
	for cookieVal(c.cookieSnapshot(), "__Secure-1PSIDTS") != "two" {
		runtime.Gosched()
	}

	close(releaseSave)
	if err := <-doneOne; err != nil {
		t.Fatalf("first absorbResponseCookies: %v", err)
	}
	if err := <-doneTwo; err != nil {
		t.Fatalf("second absorbResponseCookies: %v", err)
	}

	mem := c.cookieSnapshot()
	if saveCalls != 2 {
		t.Fatalf("save calls = %d, want 2", saveCalls)
	}
	if !slices.Equal(lastSaved, mem) {
		t.Fatalf("last saved snapshot = %+v, does not match memory %+v", lastSaved, mem)
	}
	if got := cookieVal(lastSaved, "__Secure-1PSIDTS"); got != "two" {
		t.Fatalf("last saved __Secure-1PSIDTS = %q, want two", got)
	}
}
