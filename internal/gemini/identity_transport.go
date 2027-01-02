package gemini

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	fhttp "github.com/Mag1cFall/fhttp"
	"github.com/Mag1cFall/fhttp/http2"
	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	tls "github.com/bogdanfinn/utls"
	"golang.org/x/net/proxy"
)

// chromeTLSHandshakeTimeout is Chromium SSLConnectJob's kSSLHandshakeTimeout.
const chromeTLSHandshakeTimeout = 30 * time.Second

// chromeConnectTimeoutSeconds is the timeout in seconds for establishing TCP connections and proxy tunnels.
const chromeConnectTimeoutSeconds = 30

// chromeIdleConnTimeout is the idle HTTP/2 connection keepalive duration, matching Chromium kUsedIdleSocketTimeout (300s).
const chromeIdleConnTimeout = 5 * time.Minute

// directIPv6FallbackTTL is how long direct connections prefer IPv4 after IPv6 triggers a CAPTCHA redirect.
const directIPv6FallbackTTL = 2 * time.Hour

// directIPv6BlockedUntil stores the deadline (Unix nanoseconds) until which direct connections prefer IPv4 after IPv6 CAPTCHA interception.
var directIPv6BlockedUntil atomic.Int64

func preferDirectIPv4(now time.Time) bool {
	return now.UnixNano() < directIPv6BlockedUntil.Load()
}

func markDirectIPv6Blocked(until time.Time) {
	target := until.UnixNano()
	for {
		current := directIPv6BlockedUntil.Load()
		if current >= target {
			return
		}
		if directIPv6BlockedUntil.CompareAndSwap(current, target) {
			return
		}
	}
}

func clearDirectIPv6Blocked() {
	directIPv6BlockedUntil.Store(0)
}

// chromeWeights holds Chrome's HTTP/2 HEADERS frame weights minus 1 per priority header urgency u, matching Chromium Spdy3PriorityToHttp2Weight(u) - 1.
var chromeWeights = [8]uint8{255, 219, 182, 146, 109, 73, 36, 0}

// chromeStreamPriority returns the exclusive HTTP/2 priority for the priority header (default urgency 3); stream dependency is selected by the transport from open streams on the connection.
func chromeStreamPriority(priority string) http2.PriorityParam {
	urgency := 3
	for _, item := range strings.Split(priority, ",") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(item), "u="); ok {
			if parsed, err := strconv.Atoi(value); err == nil && parsed >= 0 && parsed < len(chromeWeights) {
				urgency = parsed
			}
		}
	}
	return http2.PriorityParam{Exclusive: true, Weight: chromeWeights[urgency]}
}

// atomicCookieJar wraps a swappable CookieJar behind an atomic pointer so cookie refreshes do not race with concurrent http.Client.Jar reads/writes.
type atomicCookieJar struct {
	current atomic.Pointer[http.CookieJar]
}

func newAtomicCookieJar(jar http.CookieJar) *atomicCookieJar {
	wrapped := &atomicCookieJar{}
	wrapped.swap(jar)
	return wrapped
}

func (a *atomicCookieJar) swap(jar http.CookieJar) {
	if jar == nil {
		a.current.Store(nil)
		return
	}
	a.current.Store(&jar)
}

func (a *atomicCookieJar) SetCookies(u *url.URL, cookies []*http.Cookie) {
	if current := a.current.Load(); current != nil {
		(*current).SetCookies(u, cookies)
	}
}

func (a *atomicCookieJar) Cookies(u *url.URL) []*http.Cookie {
	if current := a.current.Load(); current != nil {
		return (*current).Cookies(u)
	}
	return nil
}

// chromeClient executes requests using Chrome's network stack: HTTPS requests use the Chrome HTTP/2 pool, plaintext HTTP uses the embedded tls-client via HTTP/1.1 sharing the same cookie jar and proxy dialer, and requests are canceled after idle without I/O.
type chromeClient struct {
	tls_client.HttpClient
	jar            *atomicCookieJar
	client         http.Client
	noCookieClient http.Client
	idle           time.Duration
}

func (c *chromeClient) Do(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme == "http" {
		return doIdle(c.HttpClient.Do, req, c.idle)
	}
	return doIdle(c.client.Do, req, c.idle)
}

// DoNoCookie sends a request via the account's Chrome HTTP/2 transport and proxy without attaching the cookie jar.
func (c *chromeClient) DoNoCookie(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme == "http" {
		return doIdle(c.HttpClient.Do, req, c.idle)
	}
	return doIdle(c.noCookieClient.Do, req, c.idle)
}

func (c *chromeClient) CloseIdleConnections() {
	c.client.CloseIdleConnections()
	c.noCookieClient.CloseIdleConnections()
	c.HttpClient.CloseIdleConnections()
}

func (c *chromeClient) SetCookieJar(jar http.CookieJar) {
	if c.jar != nil {
		c.jar.swap(jar)
		return
	}
	c.HttpClient.SetCookieJar(jar)
	c.client.Jar = jar
}

type h2Transport interface {
	RoundTrip(*fhttp.Request) (*fhttp.Response, error)
	CloseIdleConnections()
}

type forcedNetworkDialer struct {
	dialer  proxy.ContextDialer
	network string
}

func (d forcedNetworkDialer) DialContext(ctx context.Context, _, address string) (net.Conn, error) {
	return d.dialer.DialContext(ctx, d.network, address)
}

func isIPv6Conn(conn net.Conn) bool {
	if conn == nil {
		return false
	}
	addr, ok := conn.RemoteAddr().(*net.TCPAddr)
	return ok && addr.IP != nil && addr.IP.To4() == nil
}

func isSorryRedirect(resp *http.Response) bool {
	if resp == nil || resp.StatusCode < 300 || resp.StatusCode >= 400 {
		return false
	}
	location, err := resp.Location()
	return err == nil && strings.HasSuffix(location.Hostname(), "google.com") && strings.HasPrefix(location.Path, "/sorry")
}

func cloneReplayableRequest(req *http.Request) (*http.Request, bool) {
	if req.Body == nil || req.Body == http.NoBody {
		return req.Clone(req.Context()), true
	}
	if req.GetBody == nil {
		return nil, false
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, false
	}
	cloned := req.Clone(req.Context())
	cloned.Body = body
	return cloned, true
}

// chromeTransport converts requests to Mag1cFall/fhttp requests using Chrome TLS handshakes, HTTP/2 settings, and per-request HEADERS priorities; in direct mode, if IPv6 egress triggers CAPTCHA while IPv4 succeeds, it falls back to IPv4.
type chromeTransport struct {
	transport     h2Transport
	ipv4Transport h2Transport
	direct        bool
	usedIPv6      atomic.Bool
}

// newChromeTransport creates a transport dialing TCP via dialer with profile's ClientHello and HTTP/2 settings, using stream dependencies across open streams on the connection.
func newChromeTransport(dialer proxy.ContextDialer, profile profiles.ClientProfile, direct bool) *chromeTransport {
	settings := make(map[http2.SettingID]uint32, len(profile.GetSettings()))
	for id, value := range profile.GetSettings() {
		settings[http2.SettingID(id)] = value
	}
	order := make([]http2.SettingID, 0, len(profile.GetSettingsOrder()))
	for _, id := range profile.GetSettingsOrder() {
		order = append(order, http2.SettingID(id))
	}
	hello := profile.GetClientHelloId()
	ct := &chromeTransport{direct: direct}
	newH2 := func(d proxy.ContextDialer, onDial func(net.Conn)) *http2.Transport {
		sessions := tls.NewLRUClientSessionCache(32)
		return &http2.Transport{
			DialTLS: func(network, address string, _ *tls.Config) (net.Conn, error) {
				return dialChromeTLS(d, sessions, hello, network, address, onDial)
			},
			Settings:             settings,
			SettingsOrder:        order,
			PseudoHeaderOrder:    profile.GetPseudoHeaderOrder(),
			ConnectionFlow:       profile.GetConnectionFlow(),
			IdleConnTimeout:      chromeIdleConnTimeout,
			PriorityDependencies: true,
		}
	}
	ct.transport = newH2(dialer, func(conn net.Conn) {
		ct.usedIPv6.Store(isIPv6Conn(conn))
	})
	if direct {
		ct.ipv4Transport = newH2(forcedNetworkDialer{dialer: dialer, network: "tcp4"}, nil)
	}
	return ct
}

// dialChromeTLS establishes a TLS connection requiring HTTP/2 negotiation, randomizing TLS extension order per connection like Chrome.
func dialChromeTLS(dialer proxy.ContextDialer, sessions tls.ClientSessionCache, hello tls.ClientHelloID, network, address string, onDial func(net.Conn)) (net.Conn, error) {
	raw, err := dialer.DialContext(context.Background(), network, address)
	if err != nil {
		return nil, err
	}
	if onDial != nil {
		onDial(raw)
	}
	host, _, _ := net.SplitHostPort(address)
	conn := tls.UClient(raw, &tls.Config{ServerName: host, ClientSessionCache: sessions, OmitEmptyPsk: true}, hello, true, false, false)
	ctx, cancel := context.WithTimeout(context.Background(), chromeTLSHandshakeTimeout)
	defer cancel()
	if err := conn.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	if protocol := conn.ConnectionState().NegotiatedProtocol; protocol != http2.NextProtoTLS {
		_ = conn.Close()
		return nil, fmt.Errorf("connection to %s did not negotiate HTTP/2 (got %q); proxy must tunnel HTTPS transparently", address, protocol)
	}
	return conn, nil
}

func (t *chromeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !t.direct || t.ipv4Transport == nil {
		return t.roundTrip(t.transport, req)
	}
	if preferDirectIPv4(time.Now()) {
		resp, err := t.roundTrip(t.ipv4Transport, req)
		if err == nil {
			return resp, nil
		}
		if req.Context().Err() == nil {
			if retryReq, ok := cloneReplayableRequest(req); ok {
				clearDirectIPv6Blocked()
				return t.roundTrip(t.transport, retryReq)
			}
		}
		return nil, err
	}
	resp, err := t.roundTrip(t.transport, req)
	if err != nil {
		return nil, err
	}
	if !isSorryRedirect(resp) || !t.usedIPv6.Load() {
		return resp, nil
	}
	retryReq, ok := cloneReplayableRequest(req)
	if !ok {
		return resp, nil
	}
	v4Resp, v4Err := t.roundTrip(t.ipv4Transport, retryReq)
	if v4Err != nil || isSorryRedirect(v4Resp) {
		if v4Resp != nil {
			v4Resp.Body.Close()
		}
		return resp, nil
	}
	resp.Body.Close()
	markDirectIPv6Blocked(time.Now().Add(directIPv6FallbackTTL))
	t.transport.CloseIdleConnections()
	return v4Resp, nil
}

func (t *chromeTransport) roundTrip(rt h2Transport, req *http.Request) (*http.Response, error) {
	body := req.Body
	if body == http.NoBody {
		body = nil
	}
	upstream := (&fhttp.Request{
		Method:        req.Method,
		URL:           req.URL,
		Header:        fhttp.Header(req.Header),
		Body:          body,
		GetBody:       req.GetBody,
		ContentLength: req.ContentLength,
		Host:          req.Host,
	}).WithContext(http2.WithHeaderPriority(req.Context(), chromeStreamPriority(req.Header.Get("priority"))))
	resp, err := rt.RoundTrip(upstream)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		Status:        resp.Status,
		StatusCode:    resp.StatusCode,
		Proto:         resp.Proto,
		ProtoMajor:    resp.ProtoMajor,
		ProtoMinor:    resp.ProtoMinor,
		Header:        http.Header(resp.Header),
		Body:          resp.Body,
		ContentLength: resp.ContentLength,
		Uncompressed:  resp.Uncompressed,
		Request:       req,
		TLS:           resp.TLS,
	}, nil
}

func (t *chromeTransport) CloseIdleConnections() {
	t.transport.CloseIdleConnections()
	if t.ipv4Transport != nil {
		t.ipv4Transport.CloseIdleConnections()
	}
}
