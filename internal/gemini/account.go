package gemini

import (
	"context"
	"time"

	http "github.com/bogdanfinn/fhttp"
)

// Cookie represents a cookie whose authentication attributes can be persisted losslessly.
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

// AccountSource provides the fixed identity and cookie persistence hooks for an account.
type AccountSource struct {
	ID       string
	Cookies  []Cookie
	Language string
	// AuthUser is the target account index in multi-account cookies, corresponding to /u/N in Gemini Web URLs (0 for the default account).
	AuthUser int
	// Chrome is the pinned Chrome major version for the account; 0 selects the latest version in the pool.
	Chrome int
	// ClientProfile selects the upstream request identity ("web" or "desktop"); empty defaults to "web".
	ClientProfile string
	// Save is called serially under the client's save lock, receiving the latest cookie snapshot taken after acquiring the lock.
	Save    func([]Cookie) error
	Refresh func(context.Context) ([]Cookie, error)
	// RotateBound refreshes the device-bound session before the bound cookie expires and returns the wait duration until the next refresh; cookies returns the account's current cookies, and send issues requests with the account client and absorbs response cookies.
	RotateBound func(ctx context.Context, cookies func() []Cookie, send func(*http.Request) (int, http.Header, error)) (time.Duration, error)
	// Concurrency is the maximum number of concurrent upstream requests for the account; 0 is treated as 1.
	Concurrency int
	// DisableTelemetry disables background page telemetry reporting, used for temporary verification clients during import and discovery.
	DisableTelemetry bool
}
