package gemini

import (
	"context"
	"time"

	http "github.com/bogdanfinn/fhttp"
)

// Cookie represents an HTTP cookie whose authentication state can be persisted losslessly.
type Cookie struct {
	Name     string `json:"name"`
	Value    string `json:"value"`
	Domain   string `json:"domain"`
	Path     string `json:"path"`
	Expires  int64  `json:"expires"`
	HTTPOnly bool   `json:"http_only"`
	Secure   bool   `json:"secure"`
	SameSite string `json:"same_site"`
}

// AccountSource holds an account's stable identity and cookie persistence hooks.
type AccountSource struct {
	ID       string
	Cookies  []Cookie
	Language string
	// AuthUser is the account index in multi-account cookies, matching the /u/N URL path (0 for the default account).
	AuthUser int
	// Chrome is the Chrome major version bound to the account (0 selects the latest version in the pool).
	Chrome  int
	Save    func([]Cookie) error
	Refresh func(context.Context) ([]Cookie, error)
	// RotateBound refreshes the device-bound session when bound cookies are near expiration and returns the wait duration until the next refresh. cookies returns the account's current cookies, and send executes a request with the account's client and persists response cookies.
	RotateBound func(ctx context.Context, cookies func() []Cookie, send func(*http.Request) (int, http.Header, error)) (time.Duration, error)
	// Concurrency is the maximum number of concurrent upstream requests for the account; 0 is treated as 1.
	Concurrency int
}
