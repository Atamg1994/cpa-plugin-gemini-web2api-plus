package gemini

import (
	"context"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
)

const (
	maxMediaRedirects = 5
	// mediaPartialMaxAttempts is the maximum number of requests (including the initial attempt) when media downloads repeatedly return 206 (still transcoding).
	mediaPartialMaxAttempts = 12
)

// mediaPartialPollInterval is the polling wait interval when a media download returns 206.
var mediaPartialPollInterval = 10 * time.Second

// remoteMediaHeaderTimeout is the timeout waiting for response headers when fetching client-supplied media URLs; body reads afterward use the idle timeout.
var remoteMediaHeaderTimeout = 30 * time.Second

// FetchMedia downloads media content using the account's fixed identity and cookies, attaching authuser on the initial generated-media hop when set; polls on HTTP 206 transcoding until 200 or max attempts.
func (c *Client) FetchMedia(ctx context.Context, mediaURL string) ([]byte, error) {
	initialURL, err := url.Parse(mediaURL)
	if err != nil {
		return nil, err
	}
	generatedMedia := prepareGeneratedMediaURL(initialURL)
	if generatedMedia && c.authUser > 0 {
		initialURL.RawQuery = strings.TrimPrefix(initialURL.RawQuery+"&authuser="+strconv.Itoa(c.authUser), "&")
	}
	for attempt := 1; ; attempt++ {
		body, partial, err := c.fetchMediaOnce(ctx, initialURL, generatedMedia)
		if !partial {
			return body, err
		}
		if attempt >= mediaPartialMaxAttempts {
			return nil, retryableProtocolError(fmt.Sprintf("Gemini Web generated media is still transcoding (received HTTP 206 %d times in a row); please retry later", mediaPartialMaxAttempts), nil)
		}
		logging.FromContext(ctx).Stage("generated media still transcoding; waiting to retry download", "attempt", attempt)
		timer := time.NewTimer(mediaPartialPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// fetchMediaOnce downloads media across redirects and relay hops, closing the connection and returning partial=true on HTTP 206.
func (c *Client) fetchMediaOnce(ctx context.Context, initialURL *url.URL, generatedMedia bool) ([]byte, bool, error) {
	currentURL := initialURL
	for redirects := 0; redirects <= maxMediaRedirects; redirects++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, currentURL.String(), nil)
		if err != nil {
			return nil, false, err
		}
		googleHost := isGoogleMediaHost(currentURL.Hostname())
		if generatedMedia && googleHost {
			c.applyChromeHeaders(req, true)
			req.Header.Set("accept", "*/*")
			req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
			req.Header.Set("origin", "https://gemini.google.com")
			req.Header.Set("referer", "https://gemini.google.com/")
			req.Header.Set("sec-fetch-mode", "cors")
			req.Header.Set("sec-fetch-dest", "empty")
			req.Header.Set("priority", "u=1, i")
			if strings.HasSuffix(currentURL.Hostname(), ".usercontent.google.com") {
				req.Header.Set("sec-fetch-site", "same-site")
			} else {
				req.Header.Set("sec-fetch-site", "cross-site")
				req.Header.Set("sec-fetch-storage-access", "active")
			}
			req.Header[http.HeaderOrderKey] = generatedMediaHeaderOrder
		} else {
			c.applyChromeHeaders(req, false)
			if googleHost {
				req.Header.Set("Referer", "https://gemini.google.com/")
			}
			req.Header.Set("Accept", "image/avif,image/webp,image/apng,image/*,*/*;q=0.8")
			req.Header[http.HeaderOrderKey] = xhrHeaderOrder
		}
		req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, false, transportProtocolError("downloading media", err)
		}
		if googleHost {
			if err := c.absorbResponseCookies(req.URL, resp); err != nil {
				resp.Body.Close()
				return nil, false, err
			}
		}
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			location := resp.Header.Get("Location")
			resp.Body.Close()
			if location == "" {
				return nil, false, fmt.Errorf("media download redirect missing Location header")
			}
			nextURL, err := currentURL.Parse(location)
			if err != nil {
				return nil, false, err
			}
			if nextURL.Scheme != "https" && nextURL.Scheme != "http" {
				return nil, false, fmt.Errorf("unsupported media redirect scheme %q", nextURL.Scheme)
			}
			if currentURL.Scheme == "https" && nextURL.Scheme != "https" {
				return nil, false, fmt.Errorf("refusing HTTPS downgrade media redirect to %q", nextURL.Scheme)
			}
			currentURL = nextURL
			continue
		}
		if resp.StatusCode == http.StatusPartialContent {
			resp.Body.Close()
			return nil, true, nil
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, false, responseStatusError(resp, "downloading media")
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, false, retryableProtocolError("failed to read response body while downloading media", err)
		}
		contentType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		if generatedMedia && contentType == "text/plain" {
			nextURL, err := parseGeneratedMediaRelay(body)
			if err != nil {
				return nil, false, err
			}
			currentURL = nextURL
			continue
		}
		return body, false, nil
	}
	return nil, false, fmt.Errorf("too many redirects while downloading media")
}

// FetchRemoteMedia downloads a client-supplied media URL using the account's browser identity and egress without account cookies, connecting only to verified public IPs and erroring if declared or read size exceeds limit.
func (c *Client) FetchRemoteMedia(ctx context.Context, mediaURL string, limit int64) ([]byte, error) {
	currentURL, err := url.Parse(mediaURL)
	if err != nil {
		return nil, err
	}
	for redirects := 0; redirects <= maxMediaRedirects; redirects++ {
		requestCtx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, currentURL.String(), nil)
		if err != nil {
			return nil, err
		}
		c.applyChromeHeaders(req, false)
		req.Header.Set("Referer", "https://gemini.google.com/")
		req.Header.Set("Accept", "image/avif,image/webp,image/apng,image/*,*/*;q=0.8")
		req.Header[http.HeaderOrderKey] = xhrHeaderOrder
		req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
		headerTimer := time.AfterFunc(remoteMediaHeaderTimeout, func() {
			cancel(fmt.Errorf("no response headers from %s within %s", currentURL.Host, remoteMediaHeaderTimeout))
		})
		resp, err := c.mediaClient.Do(req)
		headerTimer.Stop()
		if err != nil {
			if cause := context.Cause(requestCtx); cause != nil && ctx.Err() == nil {
				return nil, cause
			}
			return nil, err
		}
		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			location := resp.Header.Get("Location")
			resp.Body.Close()
			if currentURL, err = currentURL.Parse(location); err != nil || location == "" {
				return nil, fmt.Errorf("redirect missing valid Location: %q", location)
			}
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("HTTP %s", resp.Status)
		}
		if resp.ContentLength > limit {
			return nil, fmt.Errorf("file exceeds %d bytes", limit)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > limit {
			return nil, fmt.Errorf("file exceeds %d bytes", limit)
		}
		return data, nil
	}
	return nil, fmt.Errorf("exceeded %d redirects", maxMediaRedirects)
}

func isGoogleMediaHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	for _, domain := range []string{"google.com", "googleusercontent.com", "gstatic.com", "googleapis.com", "ggpht.com", "youtube.com"} {
		if h == domain || strings.HasSuffix(h, "."+domain) {
			return true
		}
	}
	return false
}

// newMediaClient creates an HTTP client for fetching client-supplied media URLs: shares the account's request identity and proxy without cookies, resolves hosts before dialing, allows only public IPs, and tunnels verified IPs through the proxy.
func newMediaClient(idle time.Duration, proxyURL string, major int) (tls_client.HttpClient, error) {
	build, err := chromeBuildFor(major)
	if err != nil {
		return nil, err
	}
	var dialContext func(ctx context.Context, network, address string) (net.Conn, error)
	if strings.TrimSpace(proxyURL) == "" {
		directDialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		dialContext = directDialer.DialContext
	} else {
		tunnel, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(), tls_client.WithProxyUrl(proxyURL))
		if err != nil {
			return nil, err
		}
		dialContext = tunnel.GetDialer().DialContext
	}
	client, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(),
		tls_client.WithTimeoutSeconds(0),
		tls_client.WithClientProfile(build.clientProfile()),
		tls_client.WithRandomTLSExtensionOrder(),
		tls_client.WithNotFollowRedirects(),
		tls_client.WithCookieJar(nil),
		tls_client.WithDialContext(func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			checked, err := publicAddress(ctx, host)
			if err != nil {
				return nil, err
			}
			return dialContext(ctx, network, net.JoinHostPort(checked.String(), port))
		}),
	)
	if err != nil {
		return nil, err
	}
	return &idleClient{HttpClient: client, idle: idle}, nil
}

// idleClient is a tls-client wrapper that cancels requests after idle duration without I/O.
type idleClient struct {
	tls_client.HttpClient
	idle time.Duration
}

func (c *idleClient) Do(req *http.Request) (*http.Response, error) {
	return doIdle(c.HttpClient.Do, req, c.idle)
}

// publicAddress resolves host and returns its first IP, failing if any resolved IP is loopback, private, CGNAT, link-local, multicast, or unspecified.
func publicAddress(ctx context.Context, host string) (netip.Addr, error) {
	addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return netip.Addr{}, err
	}
	for _, address := range addresses {
		if IsDisallowedRemoteIP(address) {
			return netip.Addr{}, fmt.Errorf("host %s resolved to non-public address %s", host, address.Unmap())
		}
	}
	return addresses[0].Unmap(), nil
}

// generatedMediaHeaderOrder is the header order used by Chrome stable for generated media fetch hops.
var generatedMediaHeaderOrder = []string{
	"sec-ch-ua-full-version-list", "sec-ch-ua-platform", "sec-ch-ua", "sec-ch-ua-bitness",
	"sec-ch-ua-model", "sec-ch-ua-mobile", "sec-ch-ua-form-factors", "sec-ch-ua-wow64",
	"sec-ch-ua-arch", "sec-ch-ua-full-version", "user-agent", "sec-ch-ua-platform-version",
	"accept", "origin", "x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "sec-fetch-storage-access", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// prepareGeneratedMediaURL aligns generated media URLs with Gemini Web's fetch parameters, adding =s1024-rj for generated image previews.
func prepareGeneratedMediaURL(mediaURL *url.URL) bool {
	if mediaURL.Scheme != "https" {
		return false
	}
	if mediaURL.Hostname() == "contribution.usercontent.google.com" {
		return true
	}
	if mediaURL.Hostname() != "lh3.googleusercontent.com" || !strings.HasPrefix(mediaURL.Path, "/gg-dl/") && !strings.HasPrefix(mediaURL.Path, "/gg/") {
		return false
	}
	if !strings.Contains(mediaURL.Path[strings.LastIndex(mediaURL.Path, "/")+1:], "=") {
		mediaURL.Path += "=s1024-rj"
	}
	query := mediaURL.Query()
	query.Set("alr", "yes")
	mediaURL.RawQuery = query.Encode()
	return true
}

// parseGeneratedMediaRelay parses the next hop URL returned by a generated image download relay.
func parseGeneratedMediaRelay(body []byte) (*url.URL, error) {
	nextURL, err := url.Parse(strings.TrimSpace(string(body)))
	if err != nil {
		return nil, fmt.Errorf("parse generated media relay URL: %w", err)
	}
	host := nextURL.Hostname()
	allowedHost := host == "lh3.googleusercontent.com" || host == "lh3.google.com" || strings.HasSuffix(host, ".usercontent.google.com")
	if nextURL.Scheme != "https" || !allowedHost || !strings.HasPrefix(nextURL.Path, "/rd-gg-dl/") && !strings.HasPrefix(nextURL.Path, "/rd-gg/") {
		return nil, fmt.Errorf("unrecognized generated media URL returned by Gemini Web")
	}
	return nextURL, nil
}

// imageDownload holds the generated image entry, session identifiers, and page state needed for the Gemini Web c8o8Fe original-image download RPC.
type imageDownload struct {
	entry         []any
	cid           string
	rid           string
	rcid          string
	index         int
	mode          int
	variant       string
	level         ThinkingLevel
	temporaryChat bool
}

// FetchMediaContent downloads media content, fetching full-size original images via the Gemini Web c8o8Fe RPC when available.
func (c *Client) FetchMediaContent(ctx context.Context, media Media) ([]byte, error) {
	if media.download == nil {
		return c.FetchMedia(ctx, media.URL)
	}
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return nil, err
	}
	payload, err := media.download.payload()
	if err != nil {
		return nil, err
	}
	result, err := c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: "c8o8Fe", payload: payload, sourcePath: "/app", language: bootstrap.Language, extension: "[0]",
		mode: media.download.mode, variant: media.download.variant, level: media.download.level, conversation: true, temporaryChat: media.download.temporaryChat,
	})
	if err != nil {
		return nil, err
	}
	downloadURL, ok := stringAt(result, 0)
	if !ok || downloadURL == "" {
		return nil, fmt.Errorf("Gemini Web returned no original image download URL")
	}
	return c.FetchMedia(ctx, downloadURL+"=d-I")
}

// payload reconstructs the image entry field by field matching the web UI: token, placeholder URL and variant, category/name/flags/generator/thought signature, artifact ID and image ID, followed by web source, Temporary Chat flag, and recommended size.
func (d imageDownload) payload() (string, error) {
	token, _ := stringAt(d.entry, 0, 3, 5)
	placeholder, _ := stringAt(d.entry, 1, 0)
	variant, _ := intAt(d.entry, 1, 1)
	source, _ := arrayAt(d.entry, 3)
	details := make([]any, 23)
	details[0], details[1], details[16] = 0, "", 0
	if category, ok := intAt(source, 0); ok {
		details[0] = category
	}
	if name, ok := stringAt(source, 1); ok {
		details[1] = name
	}
	if flag, _ := valueAt(source, 16); flag == true {
		details[16] = 1
	}
	details[18], _ = valueAt(source, 18)
	signature, _ := valueAt(source, 22)
	details[22] = jspbBooleans(signature)
	for len(details) > 0 && details[len(details)-1] == nil {
		details = details[:len(details)-1]
	}
	artifactID, _ := stringAt(d.entry, 8)
	imageID, _ := stringAt(d.entry, 9)
	if imageID == "" {
		imageID = generatedImageID(d.rcid, variant, d.index)
	}
	image := []any{
		[]any{nil, nil, nil, []any{nil, nil, nil, nil, nil, token}}, []any{placeholder, variant}, nil, details,
		nil, nil, nil, nil, artifactID, imageID,
	}
	temporaryChat := 0
	if d.temporaryChat {
		temporaryChat = 1
	}
	return pageJSON([]any{image, []any{d.rid, d.rcid, d.cid, nil, imageID}, 1, temporaryChat, 1})
}

// jspbBooleans returns a copy with booleans serialized as 1 and 0, matching web JSPB serialization.
func jspbBooleans(value any) any {
	switch typed := value.(type) {
	case bool:
		if typed {
			return 1
		}
		return 0
	case []any:
		copied := make([]any, len(typed))
		for index, item := range typed {
			copied[index] = jspbBooleans(item)
		}
		return copied
	default:
		return value
	}
}

// generatedImageID computes the 16-character image ID from RCID, variant, and image index matching the web UI rules (also used for download filenames).
func generatedImageID(rcid string, variant, index int) string {
	var hash int32
	for _, unit := range utf16.Encode([]rune(fmt.Sprintf("%s_%d_%d", rcid, variant, index))) {
		hash = hash<<5 - hash + int32(unit)
	}
	encoded := strconv.FormatInt(int64(math.Abs(float64(hash))), 36)
	encoded = encoded[max(0, len(encoded)-12):]
	return strings.Repeat(encoded, 8)[:16]
}
