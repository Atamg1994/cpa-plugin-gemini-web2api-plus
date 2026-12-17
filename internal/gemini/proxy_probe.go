package gemini

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	http "github.com/bogdanfinn/fhttp"
)

// exitIPServices lists endpoints concurrently queried during manual proxy checks to determine the proxy's exit IP.
var exitIPServices = []string{
	"https://api.ipify.org",
	"https://checkip.amazonaws.com",
	"https://ifconfig.me/ip",
}

// exitIPTimeout is the maximum duration for a single exit IP lookup during proxy probing.
const exitIPTimeout = 5 * time.Second

// ProbeProxyWithIP probes the Gemini Web home page through proxyURL and returns latency and exit IP (empty string if home page is reachable but exit IP lookup fails).
func ProbeProxyWithIP(ctx context.Context, proxyURL string) (time.Duration, string, error) {
	latency, err := ProbeProxy(ctx, proxyURL)
	if err != nil {
		return 0, "", err
	}
	return latency, fetchExitIP(ctx, proxyURL), nil
}

// fetchExitIP concurrently queries exit IP services through the proxy, returning the first valid IP and canceling the remaining requests.
func fetchExitIP(ctx context.Context, proxyURL string) string {
	client, err := NewHTTPClient(exitIPTimeout, proxyURL, 0)
	if err != nil {
		return ""
	}
	defer client.CloseIdleConnections()
	ipCtx, cancel := context.WithTimeout(ctx, exitIPTimeout)
	defer cancel()

	results := make(chan string, len(exitIPServices))
	var wg sync.WaitGroup
	for _, endpoint := range exitIPServices {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ipCtx, http.MethodGet, target, nil)
			if err != nil {
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				return
			}
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, 128))
			resp.Body.Close()
			if readErr != nil || resp.StatusCode != http.StatusOK {
				return
			}
			candidate := strings.TrimSpace(string(body))
			if net.ParseIP(candidate) != nil {
				results <- candidate
			}
		}(endpoint)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	var ip string
	select {
	case ip = <-results:
		cancel()
		<-done
	case <-done:
		select {
		case ip = <-results:
		default:
		}
	}
	return ip
}
