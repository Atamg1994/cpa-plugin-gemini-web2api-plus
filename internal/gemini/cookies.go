package gemini

import (
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	http "github.com/bogdanfinn/fhttp"
)

func (c *Client) replaceCookies(cookies []Cookie) error {
	jar := newCookieJar()
	next := make(map[string]Cookie, len(cookies))
	for _, cookie := range cookies {
		cookie = normalizeCookie(cookie, "gemini.google.com")
		if cookie.Name == "" {
			return fmt.Errorf("empty cookie name")
		}
		target, err := cookieURL(cookie)
		if err != nil {
			return err
		}
		next[cookieKey(cookie)] = cookie
		jar.SetCookies(target, []*http.Cookie{toHTTPCookie(cookie)})
	}
	c.cookieMu.Lock()
	c.cookies = next
	c.httpClient.SetCookieJar(jar)
	snap := c.cookieSnapshotLocked()
	c.cookieMu.Unlock()
	if r := c.Resident(); r != nil {
		go r.SyncCookies(snap)
	}
	return nil
}

func (c *Client) absorbResponseCookies(requestURL *url.URL, resp *http.Response) error {
	setCookies := resp.Cookies()
	if len(setCookies) == 0 {
		return nil
	}
	c.cookieMu.Lock()
	now := time.Now()
	changed := false
	for _, source := range setCookies {
		cookie := Cookie{
			Name:     source.Name,
			Value:    source.Value,
			Domain:   cookieDomain(source.Domain),
			Path:     source.Path,
			HTTPOnly: source.HttpOnly,
			Secure:   source.Secure,
			SameSite: sameSiteString(source.SameSite),
		}
		switch {
		case source.MaxAge > 0:
			cookie.Expires = now.Add(time.Duration(source.MaxAge) * time.Second).Unix()
		case !source.Expires.IsZero():
			cookie.Expires = source.Expires.Unix()
		default:
			cookie.Expires = -1
		}
		cookie = normalizeCookie(cookie, requestURL.Hostname())
		key := cookieKey(cookie)
		existing, exists := c.cookies[key]
		if source.MaxAge < 0 || cookie.Expires > 0 && cookie.Expires <= now.Unix() {
			if exists {
				delete(c.cookies, key)
				changed = true
			}
			continue
		}
		if exists && existing == cookie {
			continue
		}
		c.cookies[key] = cookie
		changed = true
	}
	snap := c.cookieSnapshotLocked()
	c.cookieMu.Unlock()
	if !changed {
		return nil
	}
	if r := c.Resident(); r != nil {
		go r.SyncCookies(snap)
	}
	if err := c.saveLatestCookies(); err != nil {
		return fmt.Errorf("save account cookies: %w", err)
	}
	return nil
}

// CookiesSnapshot returns the account's current cookie snapshot for resident worker hot-loading.
func (c *Client) CookiesSnapshot() []Cookie {
	return c.cookieSnapshot()
}

// MergeCookies merges refreshed cookies from a resident worker into the client and persists them without dropping other cookies.
func (c *Client) MergeCookies(incoming []Cookie) error {
	if len(incoming) == 0 {
		return nil
	}
	c.cookieMu.Lock()
	changed := false
	for _, cookie := range incoming {
		if cookie.Name == "" || cookie.Value == "" {
			continue
		}
		cookie = normalizeCookie(cookie, "gemini.google.com")
		key := cookieKey(cookie)
		existing, exists := c.cookies[key]
		if exists && existing.Value == cookie.Value && existing.Expires == cookie.Expires {
			continue
		}
		c.cookies[key] = cookie
		if target, err := cookieURL(cookie); err == nil {
			c.httpClient.GetCookieJar().SetCookies(target, []*http.Cookie{toHTTPCookie(cookie)})
		}
		changed = true
	}
	c.cookieMu.Unlock()
	if !changed {
		return nil
	}
	return c.saveLatestCookies()
}

// saveLatestCookies reads the latest cookie snapshot under the save lock and persists it without blocking in-memory cookie reads.
func (c *Client) saveLatestCookies() error {
	if c.save == nil {
		return nil
	}
	c.saveMu.Lock()
	defer c.saveMu.Unlock()
	return c.save(c.cookieSnapshot())
}

func (c *Client) cookieSnapshotLocked() []Cookie {
	result := make([]Cookie, 0, len(c.cookies))
	for _, cookie := range c.cookies {
		result = append(result, cookie)
	}
	sort.Slice(result, func(left, right int) bool {
		if result[left].Domain != result[right].Domain {
			return result[left].Domain < result[right].Domain
		}
		if result[left].Path != result[right].Path {
			return result[left].Path < result[right].Path
		}
		return result[left].Name < result[right].Name
	})
	return result
}

// cookieSnapshot returns a copy of the current cookies.
func (c *Client) cookieSnapshot() []Cookie {
	c.cookieMu.Lock()
	defer c.cookieMu.Unlock()
	return c.cookieSnapshotLocked()
}

// normalizeCookie fills in missing domain and path for a cookie: defaults domain to requestHost when empty, and maps bare google.com to .google.com (except for __Host- cookies).
func normalizeCookie(cookie Cookie, requestHost string) Cookie {
	cookie.Domain = strings.ToLower(strings.TrimSpace(cookie.Domain))
	if cookie.Domain == "" {
		cookie.Domain = strings.ToLower(requestHost)
	} else if cookie.Domain == "google.com" && !strings.HasPrefix(cookie.Name, "__Host-") {
		cookie.Domain = ".google.com"
	}
	if cookie.Path == "" {
		cookie.Path = "/"
	}
	return cookie
}

func cookieKey(cookie Cookie) string {
	return cookie.Domain + "\x00" + cookie.Path + "\x00" + cookie.Name
}

func cookieURL(cookie Cookie) (*url.URL, error) {
	host := strings.TrimPrefix(cookie.Domain, ".")
	if host == "" {
		return nil, fmt.Errorf("cookie %q has no domain", cookie.Name)
	}
	return url.Parse("https://" + host + "/")
}

// cookieDomain formats a Set-Cookie Domain attribute with a leading dot, leaving it empty (host-only) when absent.
func cookieDomain(attribute string) string {
	attribute = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(attribute)), ".")
	if attribute == "" {
		return ""
	}
	return "." + attribute
}

// toHTTPCookie converts a Cookie for use in the jar, setting Domain only for leading-dot domain cookies.
func toHTTPCookie(cookie Cookie) *http.Cookie {
	domain := ""
	if strings.HasPrefix(cookie.Domain, ".") {
		domain = cookie.Domain
	}
	result := &http.Cookie{
		Name:     cookie.Name,
		Value:    cookie.Value,
		Domain:   domain,
		Path:     cookie.Path,
		Secure:   cookie.Secure,
		HttpOnly: cookie.HTTPOnly,
		SameSite: parseSameSite(cookie.SameSite),
	}
	if cookie.Expires > 0 {
		result.Expires = time.Unix(cookie.Expires, 0)
	}
	return result
}

func parseSameSite(value string) http.SameSite {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "lax":
		return http.SameSiteLaxMode
	case "strict":
		return http.SameSiteStrictMode
	case "none":
		return http.SameSiteNoneMode
	default:
		return http.SameSiteDefaultMode
	}
}

func sameSiteString(value http.SameSite) string {
	switch value {
	case http.SameSiteLaxMode:
		return "Lax"
	case http.SameSiteStrictMode:
		return "Strict"
	case http.SameSiteNoneMode:
		return "None"
	default:
		return ""
	}
}
