//go:build !windows

package proxypool

// osProxyServer returns empty outside Windows; system proxy comes solely from environment variables.
func osProxyServer() string {
	return ""
}
