package proxypool

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
)

// containerLoopbackHint is troubleshooting guidance shown when a loopback proxy is unreachable from inside a container.
const containerLoopbackHint = "loopback addresses inside a container point to the container itself; to reach a host proxy, use host.docker.internal (on Linux add --add-host=host.docker.internal:host-gateway), the host LAN IP, or --network host"

// InContainer reports whether the current process is running inside a container.
var InContainer = detectContainer

// detectContainer checks container runtime marker files to determine if running in a container.
func detectContainer() bool {
	for _, marker := range []string{"/.dockerenv", "/run/.containerenv"} {
		if _, err := os.Stat(marker); err == nil {
			return true
		}
	}
	return false
}

// isLoopbackProxy reports whether the proxy host is a loopback address such as 127.0.0.1, localhost, or ::1.
func isLoopbackProxy(proxyURL string) bool {
	parsed, err := url.Parse(strings.TrimSpace(proxyURL))
	if err != nil {
		return false
	}
	host := strings.TrimSuffix(parsed.Hostname(), ".")
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// LoopbackHint returns troubleshooting guidance when running in a container and proxyURL points to a loopback address, or empty otherwise.
func LoopbackHint(proxyURL string) string {
	if !InContainer() || !isLoopbackProxy(proxyURL) {
		return ""
	}
	return containerLoopbackHint
}

// WithLoopbackHint appends troubleshooting guidance to err when running in a container and proxyURL points to a loopback address, or returns err unchanged otherwise.
func WithLoopbackHint(proxyURL string, err error) error {
	if err == nil {
		return nil
	}
	hint := LoopbackHint(proxyURL)
	if hint == "" || strings.Contains(err.Error(), hint) {
		return err
	}
	return fmt.Errorf("%w; %s", err, hint)
}
