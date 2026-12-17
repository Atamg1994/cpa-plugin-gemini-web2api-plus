package chromeauth

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/proxypool"
)

const (
	defaultImportLanguage = "en-US,en;q=0.9"
	storageFileName       = "storage-state.json"
)

var slugPattern = regexp.MustCompile(`[^a-z0-9]+`)

// pendingImport holds a validated auth state to be written to path and the proxy used for validation; when path is empty, it is written to output/<id>/storage-state.json after verifying the homepage email.
type pendingImport struct {
	state        auth.StorageState
	path         string
	output       string
	requestProxy string
}

// CookieImportOptions holds parameters for cookie import; Cookies may be a Cookie header, Playwright storage-state.json, browser-exported JSON, or Netscape cookies.txt.
type CookieImportOptions struct {
	Cookies      string
	ID           string
	Output       string
	Proxy        string
	RequestProxy string
	AuthUser     int
}

// ImportCookies creates an account state from cookie text, returning the state file path and model count; if ID is empty, it is derived from the homepage email after verification.
func ImportCookies(ctx context.Context, options CookieImportOptions) (string, int, error) {
	id := ""
	if strings.TrimSpace(options.ID) != "" {
		id = AccountID(options.ID)
		if id == "" {
			return "", 0, fmt.Errorf("id must contain ASCII letters or digits")
		}
	}
	if options.AuthUser < 0 {
		return "", 0, fmt.Errorf("authuser cannot be negative")
	}
	cookies, err := parseCookies(options.Cookies)
	if err != nil {
		return "", 0, err
	}
	path := ""
	if id != "" {
		path = filepath.Join(options.Output, id, storageFileName)
	}
	metadata, requestProxy, err := importIdentity(path, auth.Metadata{
		ID:       id,
		Proxy:    options.Proxy,
		Source:   auth.ImportSource{Browser: "cookie-header"},
		Language: defaultImportLanguage,
		AuthUser: options.AuthUser,
	}, options.RequestProxy)
	if err != nil {
		return "", 0, err
	}
	pending := pendingImport{
		state:        auth.StorageState{Cookies: cookies, Metadata: metadata},
		path:         path,
		output:       options.Output,
		requestProxy: requestProxy,
	}
	paths, modelCount, err := validateAndWriteImports(ctx, []pendingImport{pending})
	if err != nil {
		return "", 0, withMissingCookieHint(cookies, err)
	}
	return paths[0], modelCount, nil
}

// importIdentity returns the account identity written to path and the proxy used for import requests: if the account was already imported, it inherits its disabled flag, Chrome version, pairing renewal digest, and unset fixed proxy; new accounts get a Chrome version proportionally from the pool.
func importIdentity(path string, metadata auth.Metadata, fallback string) (auth.Metadata, string, error) {
	metadata.Proxy = strings.TrimSpace(metadata.Proxy)
	if path != "" {
		metadata = auth.Inherit(path, metadata)
	}
	if !gemini.IsChromeVersion(metadata.Chrome) {
		metadata.Chrome = gemini.PickChromeVersion()
	}
	fixed, requestProxy, err := importProxies(metadata.Proxy, fallback)
	metadata.Proxy = fixed
	return metadata, requestProxy, err
}

func importProxies(proxy string, fallback string) (string, string, error) {
	proxy = strings.TrimSpace(proxy)
	if proxy == proxypool.Direct {
		return proxy, "", nil
	}
	fixed, err := ValidateProxy(proxy)
	if err != nil {
		return "", "", err
	}
	return fixed, cmp.Or(fixed, fallback), nil
}

// withImportProxyHint attaches host-proxy troubleshooting guidance when an import fails due to a connection or timeout error via a loopback proxy inside a container.
func withImportProxyHint(proxyURL string, err error) error {
	if errors.Is(err, gemini.ErrTransport) || errors.Is(err, context.DeadlineExceeded) {
		return proxypool.WithLoopbackHint(proxyURL, err)
	}
	return err
}

// ValidateProxy validates an HTTP, HTTPS, SOCKS4, or SOCKS5 proxy URL and returns the trimmed value.
func ValidateProxy(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Hostname() == "" {
		return "", fmt.Errorf("proxy must be an http, https, socks4, socks4a, socks5, or socks5h URL")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks4", "socks4a", "socks5", "socks5h":
		return value, nil
	default:
		return "", fmt.Errorf("proxy must be an http, https, socks4, socks4a, socks5, or socks5h URL")
	}
}

// validateAndWriteImports validates each account via homepage, model catalog, and usage requests, writes auth states after all pass, and returns the state file paths and model count.
func validateAndWriteImports(ctx context.Context, pending []pendingImport) ([]string, int, error) {
	models := make(map[string]struct{})
	for index := range pending {
		item := &pending[index]
		sourceID := cmp.Or(item.state.Metadata.ID, "cookie")
		source := gemini.AccountSource{
			ID:       sourceID,
			Cookies:  auth.GeminiCookies(item.state.Cookies),
			Language: item.state.Metadata.Language,
			AuthUser: item.state.Metadata.AuthUser,
			Chrome:   item.state.Metadata.Chrome,
			Save: func(cookies []gemini.Cookie) error {
				item.state.Cookies = auth.StateCookies(cookies)
				return nil
			},
		}
		client, err := gemini.NewClient(source, item.requestProxy, false)
		if err != nil {
			return nil, 0, fmt.Errorf("verify account %s: %w", sourceID, err)
		}
		accountContext, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = client.Init(accountContext)
		if err == nil {
			if _, usageErr := client.FetchUsage(accountContext); usageErr != nil && !errors.Is(usageErr, gemini.ErrUsageUnavailable) {
				err = usageErr
			}
		}
		cancel()
		email := client.Email()
		client.CloseIdleConnections()
		if err != nil {
			return nil, 0, fmt.Errorf("verify account %s: %w", sourceID, withImportProxyHint(item.requestProxy, err))
		}
		if item.state.Metadata.ID == "" {
			id := AccountID(email)
			if id == "" {
				return nil, 0, fmt.Errorf("could not detect account email from homepage; please specify an account name")
			}
			item.state.Metadata.ID = id
			item.path = filepath.Join(item.output, id, storageFileName)
			item.state.Metadata = auth.Inherit(item.path, item.state.Metadata)
		}
		for _, model := range client.Models() {
			models[model.ID] = struct{}{}
		}
	}
	paths := make([]string, len(pending))
	for index, item := range pending {
		file, err := auth.New(item.path, item.state)
		if err != nil {
			return nil, 0, err
		}
		if err := file.Write(); err != nil {
			return nil, 0, err
		}
		paths[index] = file.Path()
	}
	return paths, len(models), nil
}

// AccountID derives an account ID from an email address.
func AccountID(email string) string {
	return strings.Trim(slugPattern.ReplaceAllString(strings.ToLower(strings.TrimSpace(email)), "-"), "-")
}

// withMissingCookieHint identifies missing gemini.google.com site cookies or __Secure-1PSIDTS when official web rejects the cookies as signed out.
func withMissingCookieHint(cookies []auth.StateCookie, err error) error {
	if !errors.Is(err, gemini.ErrSignedOut) {
		return err
	}
	hasAccounts := hasAccountsSessionCookie(cookies)
	hasOSID := hasAccounts || hasGeminiCookie(cookies, "OSID")
	hasSecureOSID := hasAccounts || hasGeminiCookie(cookies, "__Secure-OSID")
	hasPSIDTS := hasGoogleCookie(cookies, "__Secure-1PSIDTS")
	switch {
	case !hasOSID && !hasSecureOSID && !hasPSIDTS:
		return fmt.Errorf("%w: cookies are missing OSID, __Secure-OSID, and __Secure-1PSIDTS; official web responded as signed out, please copy the full cookies", err)
	case !hasOSID && !hasSecureOSID:
		return fmt.Errorf("%w: cookies are missing OSID and __Secure-OSID; official web responded as signed out, please copy the full cookies", err)
	case !hasOSID:
		return fmt.Errorf("%w: cookies are missing OSID; official web responded as signed out, please copy the full cookies", err)
	case !hasSecureOSID:
		return fmt.Errorf("%w: cookies are missing __Secure-OSID; official web responded as signed out, please copy the full cookies", err)
	case !hasPSIDTS:
		return fmt.Errorf("%w: cookies are missing __Secure-1PSIDTS; official web responded as signed out, include this cookie when copying", err)
	default:
		return err
	}
}

// hasAccountsSessionCookie reports whether the cookie list contains an accounts.google.com login session cookie (which allows issuing OSID for gemini.google.com via ServiceLogin/SetOSID on homepage load).
func hasAccountsSessionCookie(cookies []auth.StateCookie) bool {
	return slices.ContainsFunc(cookies, func(cookie auth.StateCookie) bool {
		if cookie.Name != "LSID" && cookie.Name != "__Host-1PLSID" && cookie.Name != "__Host-3PLSID" {
			return false
		}
		domain := strings.ToLower(strings.TrimSpace(cookie.Domain))
		return domain == "accounts.google.com" || domain == ".accounts.google.com"
	})
}

// hasGeminiCookie reports whether the cookie list contains the named cookie targeted at gemini.google.com (excluding same-named cookies on other subdomains such as console.cloud.google.com).
func hasGeminiCookie(cookies []auth.StateCookie, name string) bool {
	return slices.ContainsFunc(cookies, func(cookie auth.StateCookie) bool {
		if cookie.Name != name {
			return false
		}
		domain := strings.ToLower(strings.TrimSpace(cookie.Domain))
		return domain == "gemini.google.com" || domain == ".gemini.google.com" || domain == ".google.com" || domain == "google.com"
	})
}

// hasGoogleCookie reports whether the cookie list contains the named cookie targeted at google.com or gemini.google.com.
func hasGoogleCookie(cookies []auth.StateCookie, name string) bool {
	return hasGeminiCookie(cookies, name)
}
