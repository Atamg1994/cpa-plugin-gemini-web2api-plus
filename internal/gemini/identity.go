package gemini

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math/bits"
	"net/netip"
	"strconv"
	"strings"
	"time"

	http "github.com/bogdanfinn/fhttp"
	"github.com/bogdanfinn/fhttp/cookiejar"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	tls "github.com/bogdanfinn/utls"
	"golang.org/x/net/publicsuffix"
)

const defaultLanguage = "en-US,en;q=0.9"

const (
	// ClientProfileWeb emulates the Windows Chrome stable web client (SOURCE_BARD_WEB = 1).
	ClientProfileWeb = "web"
	// ClientProfileDesktop emulates the official Windows Gemini desktop client (SOURCE_JXP = 40).
	ClientProfileDesktop = "desktop"

	requestSourceBardWeb = 1
	requestSourceJXP     = 40
	desktopTermsCategory = 13

	desktopAppVersion      = "1.29.3"
	desktopChromiumMajor   = 156
	desktopChromiumVersion = "156.0.8078.129"
	desktopUserAgent       = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Gemini/" + desktopAppVersion + " Chrome/" + desktopChromiumVersion + " Safari/537.36 GeminiWindowsApp/" + desktopAppVersion + " (prod)"
	desktopBrands          = `"Not:A-Brand";v="8", "Chromium";v="156"`
	desktopFullBrands      = `"Not:A-Brand";v="8.0.0.0", "Chromium";v="156.0.8078.129"`
)

// NormalizeClientProfile normalizes a client profile string; desktop/windows/client/app/jxp map to "desktop", otherwise "web".
func NormalizeClientProfile(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "desktop", "windows", "client", "app", "jxp", "gemini-desktop":
		return ClientProfileDesktop
	default:
		return ClientProfileWeb
	}
}

// DesktopChromiumMajor returns the Chromium major version used by the Windows Gemini desktop client.
func DesktopChromiumMajor() int {
	return desktopChromiumMajor
}

// DesktopUserAgent returns the full User-Agent string of the official Windows Gemini desktop client.
func DesktopUserAgent() string {
	return desktopUserAgent
}

// DesktopChromiumVersion returns the full Chromium version string used by the Windows Gemini desktop client.
func DesktopChromiumVersion() string {
	return desktopChromiumVersion
}

// chromeBuild holds the request identity of a Windows x64 Chrome stable build in the pool, captured from live Gemini Web traffic.
type chromeBuild struct {
	major int
	// version is the full Chrome version string.
	version string
	// released is the stable release date for this milestone (YYYY-MM-DD, from ChromiumDash).
	released string
	// brands is the sec-ch-ua header value.
	brands string
	// fullBrands is the sec-ch-ua-full-version-list header value.
	fullBrands string
	// accept is the accept header for page and iframe navigations.
	accept     string
	validation string
	// year is the x-browser-year header value.
	year string
	// copyright is the x-browser-copyright header value.
	copyright string
	// seed is the seed for x-sec-ch-ua-not-a-border; omitted when empty.
	seed string
	// anchors is the hex-encoded TLS trust_anchors extension payload.
	anchors string
}

// chromeUpdateLagDays is the maximum delay in days for an account to adopt a new Chrome version, simulating staged rollouts.
const chromeUpdateLagDays = 28

// chromeAPIKey is the built-in Google API key in Chrome stable used in computing x-sec-ch-ua-not-a-border.
const chromeAPIKey = "AIzaSyA2KlwBX3mkFo30om9LUFYQhpqLoa_BNhE"

// chromeLatest is the newest build in the pool, used for requests not tied to a specific account.
var chromeLatest = &chromeBuilds[len(chromeBuilds)-1]

// IsChromeVersion reports whether major is a supported Chrome major version in the pool.
func IsChromeVersion(major int) bool {
	_, err := chromeBuildFor(major)
	return major != 0 && err == nil
}

// ChromeVersion returns the Chrome major version used by accountID at the current date, or the latest version in the pool when accountID is empty.
func ChromeVersion(accountID string) int {
	return ChromeVersionAt(accountID, time.Now())
}

// ChromeVersionAt returns the Chrome major version for accountID at time at: deterministically assigns a 0-28 day rollout lag from accountID, picks the latest build released on or before (at - lag) or the earliest build if all are newer, or the latest version when accountID is empty.
func ChromeVersionAt(accountID string, at time.Time) int {
	if accountID == "" {
		return chromeLatest.major
	}
	hash := fnv.New32a()
	hash.Write([]byte(accountID))
	lag := int(hash.Sum32() % (chromeUpdateLagDays + 1))
	cutoff := at.UTC().AddDate(0, 0, -lag).Format(time.DateOnly)
	chosen := chromeBuilds[0].major
	for _, build := range chromeBuilds {
		if build.released <= cutoff {
			chosen = build.major
		}
	}
	return chosen
}

// chromeBuildFor returns the build for Chrome major version, or the latest build when major is 0.
func chromeBuildFor(major int) (*chromeBuild, error) {
	if major == 0 {
		return chromeLatest, nil
	}
	for index := range chromeBuilds {
		if chromeBuilds[index].major == major {
			return &chromeBuilds[index], nil
		}
	}
	return nil, fmt.Errorf("Chrome %d is not in the supported build pool", major)
}

// ChromeUserAgent returns the Chrome User-Agent string for major, or the latest version in the pool when major is 0.
func ChromeUserAgent(major int) string {
	if major == 0 {
		major = chromeLatest.major
	}
	return "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + strconv.Itoa(major) + ".0.0.0 Safari/537.36"
}

// NewHTTPClient creates an HTTP client configured with proxyURL and Chrome stable TLS/HTTP2 fingerprints for major (0 for latest), canceling requests after idle duration without I/O.
func NewHTTPClient(idle time.Duration, proxyURL string, major int) (tls_client.HttpClient, error) {
	build, err := chromeBuildFor(major)
	if err != nil {
		return nil, err
	}
	return build.httpClient(idle, proxyURL)
}

// httpClient creates an HTTP client for this build that cancels requests after idle without I/O: HTTPS requests use Chrome HTTP/2 transport with randomized TLS extension order per connection, PRIORITY weights from the priority header, and stream dependencies matching Chrome's network stack.
func (b *chromeBuild) httpClient(idle time.Duration, proxyURL string) (tls_client.HttpClient, error) {
	profile := b.clientProfile()
	jar := newAtomicCookieJar(newCookieJar())
	base, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(),
		tls_client.WithTimeoutSeconds(chromeConnectTimeoutSeconds),
		tls_client.WithClientProfile(profile),
		tls_client.WithRandomTLSExtensionOrder(),
		tls_client.WithNotFollowRedirects(),
		tls_client.WithCookieJar(jar),
		tls_client.WithProxyUrl(proxyURL),
	)
	if err != nil {
		return nil, err
	}
	transport := newChromeTransport(base.GetDialer(), profile, strings.TrimSpace(proxyURL) == "")
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &chromeClient{
		HttpClient: base,
		jar:        jar,
		idle:       idle,
		client: http.Client{
			Transport:     transport,
			Jar:           jar,
			CheckRedirect: noRedirect,
		},
		noCookieClient: http.Client{
			Transport:     transport,
			CheckRedirect: noRedirect,
		},
	}, nil
}

// clientProfile returns a tls-client profile based on Chrome_152 with trust_anchors overridden for this build.
func (b *chromeBuild) clientProfile() profiles.ClientProfile {
	base := profiles.Chrome_152
	anchors, _ := hex.DecodeString(b.anchors)
	hello := base.GetClientHelloId()
	hello.Version = strconv.Itoa(b.major)
	hello.SpecFactory = func() (tls.ClientHelloSpec, error) {
		spec, err := base.GetClientHelloSpec()
		if err != nil {
			return tls.ClientHelloSpec{}, err
		}
		for _, extension := range spec.Extensions {
			if typed, ok := extension.(*tls.GenericExtension); ok && typed.Id == 0xca34 {
				typed.Data = anchors
			}
		}
		return spec, nil
	}
	return profiles.NewClientProfile(hello, base.GetSettings(), base.GetSettingsOrder(), base.GetPseudoHeaderOrder(), base.GetConnectionFlow(),
		base.GetPriorities(), base.GetHeaderPriority(), base.GetStreamID(), base.GetAllowHTTP(),
		base.GetHttp3Settings(), base.GetHttp3SettingsOrder(), base.GetHttp3PriorityParam(), base.GetHttp3PseudoHeaderOrder(), base.GetHttp3SendGreaseFrames())
}

var disallowedRemotePrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2002::/16"),
}

// IsDisallowedRemoteIP reports whether ip is loopback, private, CGNAT, reserved, link-local, multicast, or unspecified.
func IsDisallowedRemoteIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsValid() ||
		ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() {
		return true
	}
	for _, prefix := range disallowedRemotePrefixes {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// newCookieJar creates an RFC 6265 cookie jar matching domains, host-only cookies, and paths.
func newCookieJar() http.CookieJar {
	jar, _ := cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	return jar
}

// chromeBuild returns the build pinned to this client's account, or the latest build for unassociated clients.
func (c *Client) chromeBuild() *chromeBuild {
	if c.chrome == nil {
		return chromeLatest
	}
	return c.chrome
}

// isDesktop reports whether this client sends authenticated requests as the Windows desktop app (GeminiWindowsApp / SOURCE_JXP).
func (c *Client) isDesktop() bool {
	return c != nil && c.clientProfile == ClientProfileDesktop && !c.guest
}

// ClientProfile returns the effective request profile ("web" or "desktop").
func (c *Client) ClientProfile() string {
	if c.isDesktop() {
		return ClientProfileDesktop
	}
	return ClientProfileWeb
}

// requestSource returns the protocol requestSource integer (1 for web, 40 for Windows desktop).
func (c *Client) requestSource() int {
	if c.isDesktop() {
		return requestSourceJXP
	}
	return requestSourceBardWeb
}

// requestSourceName returns the request_source label used in telemetry reporting.
func (c *Client) requestSourceName() string {
	if c.isDesktop() {
		return "SOURCE_JXP"
	}
	return "SOURCE_BARD_WEB"
}

func (c *Client) userAgent() string {
	if c.isDesktop() {
		return desktopUserAgent
	}
	return ChromeUserAgent(c.chromeBuild().major)
}

func (c *Client) brands() string {
	if c.isDesktop() {
		return desktopBrands
	}
	return c.chromeBuild().brands
}

func (c *Client) fullBrands() string {
	if c.isDesktop() {
		return desktopFullBrands
	}
	return c.chromeBuild().fullBrands
}

func (c *Client) browserVersion() string {
	if c.isDesktop() {
		return desktopChromiumVersion
	}
	return c.chromeBuild().version
}

// applyChromeHeaders sets User-Agent, low-entropy client hints, and accept-language for the bound profile; when google is true, it also sets Google-specific client hints and browser headers.
func (c *Client) applyChromeHeaders(req *http.Request, google bool) {
	if c.isDesktop() {
		req.Header.Set("user-agent", desktopUserAgent)
		req.Header.Set("accept-language", c.language)
		req.Header.Set("sec-ch-ua", desktopBrands)
		req.Header.Set("sec-ch-ua-mobile", "?0")
		req.Header.Set("sec-ch-ua-platform", `"Windows"`)
		if !google {
			return
		}
		req.Header.Set("sec-ch-ua-arch", `"x86"`)
		req.Header.Set("sec-ch-ua-bitness", `"64"`)
		req.Header.Set("sec-ch-ua-form-factors", `"Desktop"`)
		req.Header.Set("sec-ch-ua-full-version", strconv.Quote(desktopChromiumVersion))
		req.Header.Set("sec-ch-ua-full-version-list", desktopFullBrands)
		req.Header.Set("sec-ch-ua-model", `""`)
		req.Header.Set("sec-ch-ua-platform-version", `"10.0.0"`)
		req.Header.Set("sec-ch-ua-wow64", "?0")
		return
	}
	b := c.chromeBuild()
	req.Header.Set("user-agent", ChromeUserAgent(b.major))
	req.Header.Set("accept-language", c.language)
	req.Header.Set("sec-ch-ua", b.brands)
	req.Header.Set("sec-ch-ua-mobile", "?0")
	req.Header.Set("sec-ch-ua-platform", `"Windows"`)
	if !google {
		return
	}
	req.Header.Set("sec-ch-ua-arch", `"x86"`)
	req.Header.Set("sec-ch-ua-bitness", `"64"`)
	req.Header.Set("sec-ch-ua-form-factors", `"Desktop"`)
	req.Header.Set("sec-ch-ua-full-version", strconv.Quote(b.version))
	req.Header.Set("sec-ch-ua-full-version-list", b.fullBrands)
	req.Header.Set("sec-ch-ua-model", `""`)
	req.Header.Set("sec-ch-ua-platform-version", `"10.0.0"`)
	req.Header.Set("sec-ch-ua-wow64", "?0")
	req.Header.Set("x-browser-channel", "stable")
	req.Header.Set("x-browser-year", b.year)
	req.Header.Set("x-browser-validation", b.validation)
	req.Header.Set("x-browser-copyright", b.copyright)
	if b.seed != "" {
		req.Header.Set("x-sec-ch-ua-not-a-border", b.notABorder(time.Now()))
	}
}

// notABorder computes x-sec-ch-ua-not-a-border matching Chrome's GetCompaneroValue: seeds four big-endian words from seed, absorbs the API key, User-Agent, and decimal UnixMillis/300000 byte by byte, and encodes each word little-endian low-nibble-first using alphabet qazwsxedcrfvtgby.
func (b *chromeBuild) notABorder(now time.Time) string {
	state := [4]uint32{}
	for index := range state {
		state[index] = binary.BigEndian.Uint32([]byte(b.seed[index*4 : index*4+4]))
	}
	w0, w1, w2, w3 := state[0], state[1], state[2], state[3]
	absorb := func(data string) {
		for index := 0; index < len(data); index++ {
			mixed := bits.RotateLeft32(uint32(data[index])+w0, 7)
			w1 ^= mixed
			w2 += w1
			next := bits.RotateLeft32(w2, 13)
			folded := w3 ^ next
			w0, w1, w2, w3 = w1+folded, next^mixed, folded+mixed, next
		}
	}
	absorb(chromeAPIKey)
	absorb(ChromeUserAgent(b.major))
	absorb(strconv.FormatInt(now.UnixMilli()/300000, 10))
	const alphabet = "qazwsxedcrfvtgby"
	out := make([]byte, 0, 32)
	for _, word := range [4]uint32{w0, w1, w2, w3} {
		for shift := 0; shift < 32; shift += 8 {
			value := byte(word >> shift)
			out = append(out, alphabet[value&15], alphabet[value>>4])
		}
	}
	return string(out)
}
