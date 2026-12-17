package proxypool

import (
	"net/url"
	"strings"

	"golang.org/x/net/http/httpproxy"
)

// systemTarget is the upstream URL used to check whether a system proxy applies.
var systemTarget = &url.URL{Scheme: "https", Host: "gemini.google.com"}

// System returns the proxy URL from environment variables or OS settings applicable to Gemini, or empty if none is configured.
func System() string {
	if proxy, err := httpproxy.FromEnvironment().ProxyFunc()(systemTarget); err == nil && proxy != nil {
		return proxy.String()
	}
	return windowsProxyURL(osProxyServer())
}

// windowsProxyURL converts Windows ProxyServer host:port or per-protocol syntax into a proxy URL, preferring https, http, then socks (treated as SOCKS4 per Chromium convention).
func windowsProxyURL(server string) string {
	server = strings.TrimSpace(server)
	if server == "" {
		return ""
	}
	if !strings.Contains(server, "=") {
		if strings.Contains(server, "://") {
			return server
		}
		return "http://" + server
	}
	entries := make(map[string]string)
	for _, item := range strings.Split(server, ";") {
		if name, address, ok := strings.Cut(strings.TrimSpace(item), "="); ok {
			entries[strings.ToLower(strings.TrimSpace(name))] = strings.TrimSpace(address)
		}
	}
	for _, name := range []string{"https", "http"} {
		if address := entries[name]; address != "" {
			return "http://" + address
		}
	}
	if address := entries["socks"]; address != "" {
		return "socks4://" + address
	}
	return ""
}
