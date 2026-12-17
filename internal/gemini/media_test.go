package gemini

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	http "github.com/bogdanfinn/fhttp"
)

// TestRemoteMediaConnectsOnlyToPublicAddresses verifies that fetching client-supplied media URLs validates resolved IPs before connecting and refuses loopback hosts for both direct and proxied connections.
func TestRemoteMediaConnectsOnlyToPublicAddresses(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var connected atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			connected.Add(1)
			conn.Close()
		}
	}()
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	for _, proxyURL := range []string{"", "http://" + listener.Addr().String()} {
		client, err := newMediaClient(5*time.Second, proxyURL, 0)
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, fmt.Sprintf("http://localhost:%d/image.png", port), nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Do(request); err == nil || !strings.Contains(err.Error(), "non-public address") {
			t.Fatalf("proxy %q: err = %v", proxyURL, err)
		}
	}
	if connected.Load() != 0 {
		t.Fatalf("established %d connections", connected.Load())
	}
}
