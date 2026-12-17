package gemini

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	fhttp "github.com/Mag1cFall/fhttp"
	"github.com/Mag1cFall/fhttp/http2"
	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	tls "github.com/bogdanfinn/utls"
	"golang.org/x/net/proxy"
)

// chromeTLSHandshakeTimeout matches Chromium SSLConnectJob's kSSLHandshakeTimeout.
const chromeTLSHandshakeTimeout = 30 * time.Second

// chromeConnectTimeoutSeconds is the timeout in seconds for establishing TCP connections and proxy tunnels.
const chromeConnectTimeoutSeconds = 30

// chromeIdleConnTimeout is how long idle HTTP/2 connections are kept, matching Chromium's kUsedIdleSocketTimeout (300s).
const chromeIdleConnTimeout = 5 * time.Minute

// chromeWeights maps HTTP priority urgency u to HEADERS frame weight minus one: Chromium Spdy3PriorityToHttp2Weight(u) - 1.
var chromeWeights = [8]uint8{255, 219, 182, 146, 109, 73, 36, 0}

// chromeStreamPriority returns the exclusive HEADERS priority derived from the priority header (default urgency 3); stream dependencies are chosen by the transport from open streams on the connection.
func chromeStreamPriority(priority string) http2.PriorityParam {
	urgency := 3
	for _, item := range strings.Split(priority, ",") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(item), "u="); ok {
			urgency, _ = strconv.Atoi(value)
		}
	}
	return http2.PriorityParam{Exclusive: true, Weight: chromeWeights[urgency]}
}

// chromeClient issues requests using Chrome's network stack: HTTPS goes through the Chrome HTTP/2 pool while plain HTTP goes over HTTP/1.1 via the embedded tls-client, sharing the cookie jar and proxy dialer and canceling after continuous idle with no I/O.
type chromeClient struct {
	tls_client.HttpClient
	client http.Client
	idle   time.Duration
}

func (c *chromeClient) Do(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme == "http" {
		return doIdle(c.HttpClient.Do, req, c.idle)
	}
	return doIdle(c.client.Do, req, c.idle)
}

func (c *chromeClient) CloseIdleConnections() {
	c.client.CloseIdleConnections()
	c.HttpClient.CloseIdleConnections()
}

func (c *chromeClient) SetCookieJar(jar http.CookieJar) {
	c.HttpClient.SetCookieJar(jar)
	c.client.Jar = jar
}

// chromeTransport translates requests to Mag1cFall/fhttp with Chrome TLS handshakes, HTTP/2 settings, and per-request HEADERS priorities.
type chromeTransport struct {
	transport *http2.Transport
}

// newChromeTransport creates a transport that dials TCP via dialer using the profile's ClientHello and HTTP/2 settings, chaining HEADERS dependencies over open streams like Chromium.
func newChromeTransport(dialer proxy.ContextDialer, profile profiles.ClientProfile) *chromeTransport {
	settings := make(map[http2.SettingID]uint32, len(profile.GetSettings()))
	for id, value := range profile.GetSettings() {
		settings[http2.SettingID(id)] = value
	}
	order := make([]http2.SettingID, 0, len(profile.GetSettingsOrder()))
	for _, id := range profile.GetSettingsOrder() {
		order = append(order, http2.SettingID(id))
	}
	hello := profile.GetClientHelloId()
	sessions := tls.NewLRUClientSessionCache(32)
	return &chromeTransport{transport: &http2.Transport{
		DialTLS: func(network, address string, _ *tls.Config) (net.Conn, error) {
			return dialChromeTLS(dialer, sessions, hello, network, address)
		},
		Settings:             settings,
		SettingsOrder:        order,
		PseudoHeaderOrder:    profile.GetPseudoHeaderOrder(),
		ConnectionFlow:       profile.GetConnectionFlow(),
		IdleConnTimeout:      chromeIdleConnTimeout,
		PriorityDependencies: true,
	}}
}

// dialChromeTLS establishes a TLS connection requiring HTTP/2 negotiation, randomizing TLS extension order per connection like Chrome.
func dialChromeTLS(dialer proxy.ContextDialer, sessions tls.ClientSessionCache, hello tls.ClientHelloID, network, address string) (net.Conn, error) {
	raw, err := dialer.DialContext(context.Background(), network, address)
	if err != nil {
		return nil, err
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
		return nil, fmt.Errorf("connection to %s did not negotiate HTTP/2 (got %q); proxy must tunnel HTTPS connections verbatim", address, protocol)
	}
	return conn, nil
}

func (t *chromeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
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
	resp, err := t.transport.RoundTrip(upstream)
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
}
