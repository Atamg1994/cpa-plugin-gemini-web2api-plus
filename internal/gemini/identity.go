package gemini

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math/bits"
	"math/rand/v2"
	"net/netip"
	"slices"
	"strconv"
	"time"

	http "github.com/bogdanfinn/fhttp"
	"github.com/bogdanfinn/fhttp/cookiejar"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	tls "github.com/bogdanfinn/utls"
	"golang.org/x/net/publicsuffix"
)

const defaultLanguage = "en-US,en;q=0.9"

// chromeBuild describes the request identity of a Windows x64 Chrome stable build in the version pool, captured from live Gemini Web traffic.
type chromeBuild struct {
	major int
	// version is the full Chrome version string.
	version string
	// brands is the sec-ch-ua header value.
	brands string
	// fullBrands is the sec-ch-ua-full-version-list header value.
	fullBrands string
	// accept is the Accept header for page and iframe navigation.
	accept     string
	validation string
	// year is the x-browser-year header value.
	year string
	// copyright is the x-browser-copyright header value.
	copyright string
	// lowEntropy indicates whether new profiles report the low-entropy source variation ID via x-client-data.
	lowEntropy bool
	// seed is the seed for x-sec-ch-ua-not-a-border; omitted when empty.
	seed string
	// anchors is the hex-encoded trust_anchors TLS extension payload; omitted when empty.
	anchors string
	// grease indicates whether signature algorithms start with a GREASE value.
	grease bool
	// mldsa indicates whether signature algorithms include ML-DSA (0x0904–0x0906).
	mldsa bool
	// share is the market share weight of this version among Chrome users.
	share float64
}

// chromeLowEntropyBase is Chromium's kLowEntropySourceVariationIdRangeMin base for reporting low-entropy sources (0–7999) as variation IDs.
const chromeLowEntropyBase = 3320978

// chromeAPIKey is the built-in Google API key in Chrome stable used in computing x-sec-ch-ua-not-a-border.
const chromeAPIKey = "AIzaSyA2KlwBX3mkFo30om9LUFYQhpqLoa_BNhE"

// chromeLatest is the newest build in the version pool, used for requests not bound to any account.
var chromeLatest = &chromeBuilds[len(chromeBuilds)-1]

// IsChromeVersion reports whether major is a Chrome major version present in the version pool.
func IsChromeVersion(major int) bool {
	_, err := chromeBuildFor(major)
	return major != 0 && err == nil
}

// PickChromeVersion randomly selects a Chrome major version weighted by user share in the version pool.
func PickChromeVersion() int {
	total := 0.0
	for _, build := range chromeBuilds {
		total += build.share
	}
	point := rand.Float64() * total
	for _, build := range chromeBuilds {
		if point -= build.share; point < 0 {
			return build.major
		}
	}
	return chromeLatest.major
}

// chromeBuildFor returns the build for major version major, or the latest build in the pool when major is 0.
func chromeBuildFor(major int) (*chromeBuild, error) {
	if major == 0 {
		return chromeLatest, nil
	}
	for index := range chromeBuilds {
		if chromeBuilds[index].major == major {
			return &chromeBuilds[index], nil
		}
	}
	return nil, fmt.Errorf("Chrome %d is not in the version pool", major)
}

// ChromeUserAgent returns the Chrome User-Agent for major version major (or the latest pool version when major is 0).
func ChromeUserAgent(major int) string {
	if major == 0 {
		major = chromeLatest.major
	}
	return "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + strconv.Itoa(major) + ".0.0.0 Safari/537.36"
}

// NewHTTPClient creates an HTTP client using proxyURL whose TLS and HTTP/2 match Chrome stable for major version major, canceling requests after continuous idle with no I/O; empty proxyURL connects directly, and major 0 selects the latest version in the pool.
func NewHTTPClient(idle time.Duration, proxyURL string, major int) (tls_client.HttpClient, error) {
	build, err := chromeBuildFor(major)
	if err != nil {
		return nil, err
	}
	return build.httpClient(idle, tls_client.WithProxyUrl(proxyURL))
}

// httpClient creates an HTTP client for this build that cancels requests after continuous idle with no I/O, using connect to configure the proxy or TCP dialer: HTTPS requests use Chrome HTTP/2 with randomized TLS extension order per connection, HEADERS frame weights derived from the priority header, and stream dependencies matching Chromium's network stack over open streams.
func (b *chromeBuild) httpClient(idle time.Duration, connect tls_client.HttpClientOption) (tls_client.HttpClient, error) {
	profile := b.clientProfile()
	jar := newCookieJar()
	base, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(),
		tls_client.WithTimeoutSeconds(chromeConnectTimeoutSeconds),
		tls_client.WithClientProfile(profile),
		tls_client.WithRandomTLSExtensionOrder(),
		tls_client.WithNotFollowRedirects(),
		tls_client.WithCookieJar(jar),
		connect,
	)
	if err != nil {
		return nil, err
	}
	return &chromeClient{HttpClient: base, idle: idle, client: http.Client{
		Transport:     newChromeTransport(base.GetDialer(), profile),
		Jar:           jar,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// clientProfile returns a profile based on tls-client's Chrome 152 profile with signature algorithms and trust_anchors adjusted to match this build; the base profile orders signature algorithms as GREASE, ML-DSA, then the remaining algorithms.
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
		extensions := spec.Extensions[:0]
		for _, extension := range spec.Extensions {
			switch typed := extension.(type) {
			case *tls.SignatureAlgorithmsExtension:
				typed.SupportedSignatureAlgorithms = slices.DeleteFunc(typed.SupportedSignatureAlgorithms, func(scheme tls.SignatureScheme) bool {
					return !b.grease && scheme&0x0f0f == 0x0a0a || !b.mldsa && scheme >= 0x0904 && scheme <= 0x0906
				})
			case *tls.GenericExtension:
				if typed.Id == 0xca34 {
					if len(anchors) == 0 {
						continue
					}
					typed.Data = anchors
				}
			}
			extensions = append(extensions, extension)
		}
		spec.Extensions = extensions
		return spec, nil
	}
	return profiles.NewClientProfile(hello, base.GetSettings(), base.GetSettingsOrder(), base.GetPseudoHeaderOrder(), base.GetConnectionFlow(),
		base.GetPriorities(), base.GetHeaderPriority(), base.GetStreamID(), base.GetAllowHTTP(),
		base.GetHttp3Settings(), base.GetHttp3SettingsOrder(), base.GetHttp3PriorityParam(), base.GetHttp3PseudoHeaderOrder(), base.GetHttp3SendGreaseFrames())
}

var cgnatPrefix = netip.MustParsePrefix("100.64.0.0/10")

// IsDisallowedRemoteIP reports whether a remote media destination IP is loopback, private, CGNAT, link-local, multicast, or unspecified.
func IsDisallowedRemoteIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	return !ip.IsValid() ||
		ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() ||
		cgnatPrefix.Contains(ip)
}

// newCookieJar creates an RFC 6265 cookie jar matching domains, host-only cookies, and paths.
func newCookieJar() http.CookieJar {
	jar, _ := cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	return jar
}

// chromeBuild returns the build bound to the client's account, or the latest build in the pool if unbound.
func (c *Client) chromeBuild() *chromeBuild {
	if c.chrome == nil {
		return chromeLatest
	}
	return c.chrome
}

// applyChromeHeaders sets the User-Agent, low-entropy client hints, and language for the account's Chrome version; when google is true, Google-domain-specific headers are also set.
func (c *Client) applyChromeHeaders(req *http.Request, google bool) {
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
	if b.lowEntropy {
		req.Header.Set("x-client-data", lowEntropyClientData(c.accountID))
	}
	if b.seed != "" {
		req.Header.Set("x-sec-ch-ua-not-a-border", b.notABorder(time.Now()))
	}
}

// lowEntropyClientData returns an x-client-data header containing only the low-entropy variation ID (protobuf field 1 varint, base64-encoded); Chromium picks a random low-entropy source per install, and here it is derived from the account ID's FNV-1a hash modulo 8000.
func lowEntropyClientData(accountID string) string {
	hash := fnv.New32a()
	hash.Write([]byte(accountID))
	return base64.StdEncoding.EncodeToString(binary.AppendUvarint([]byte{0x08}, uint64(chromeLowEntropyBase+hash.Sum32()%8000)))
}

// notABorder computes x-sec-ch-ua-not-a-border per Chrome's GetCompaneroValue: initialized from four big-endian seed words, it absorbs the API key, User-Agent, and decimal floor(UnixMillis/300000) byte by byte, then encodes the four little-endian words (low nibble first) using the alphabet qazwsxedcrfvtgby.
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
