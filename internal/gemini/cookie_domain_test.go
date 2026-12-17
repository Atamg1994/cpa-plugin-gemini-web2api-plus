package gemini

import (
	"net/url"
	"testing"

	http "github.com/bogdanfinn/fhttp"
)

// TestBareGoogleDomainCookieReachesGemini verifies that imported cookies with bare domain google.com are still sent to gemini.google.com, while __Host- cookies remain scoped to the explicit host.
func TestBareGoogleDomainCookieReachesGemini(t *testing.T) {
	jar := newCookieJar()
	for _, cookie := range []Cookie{
		{Name: "__Secure-1PSID", Value: "sid", Domain: "google.com", Secure: true},
		{Name: "__Host-GAPS", Value: "gaps", Domain: "google.com", Secure: true},
	} {
		cookie = normalizeCookie(cookie, "gemini.google.com")
		target, err := cookieURL(cookie)
		if err != nil {
			t.Fatal(err)
		}
		jar.SetCookies(target, []*http.Cookie{toHTTPCookie(cookie)})
	}
	gemini, _ := url.Parse("https://gemini.google.com/app")
	sent := map[string]string{}
	for _, cookie := range jar.Cookies(gemini) {
		sent[cookie.Name] = cookie.Value
	}
	if sent["__Secure-1PSID"] != "sid" {
		t.Errorf("bare google.com cookie not sent to gemini.google.com: %v", sent)
	}
	if _, leaked := sent["__Host-GAPS"]; leaked {
		t.Errorf("__Host- cookie sent to another host: %v", sent)
	}
}
