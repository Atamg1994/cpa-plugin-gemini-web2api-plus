package adapter

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestRequestBaseURLForwardedPrefix verifies that when a reverse proxy declares a subpath via X-Forwarded-Prefix, the external URL includes that prefix without a trailing slash, and otherwise contains only scheme and host
func TestRequestBaseURLForwardedPrefix(t *testing.T) {
	for _, test := range []struct{ prefix, want string }{
		{"/gemini", "https://example.com/gemini"},
		{"/gemini/", "https://example.com/gemini"},
		{"", "https://example.com"},
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "http://127.0.0.1:8007/v1beta/files", nil)
		c.Request.Header.Set("X-Forwarded-Proto", "https")
		c.Request.Header.Set("X-Forwarded-Host", "example.com")
		if test.prefix != "" {
			c.Request.Header.Set("X-Forwarded-Prefix", test.prefix)
		}
		if got := RequestBaseURL(c); got != test.want {
			t.Errorf("prefix %q: %s, want %s", test.prefix, got, test.want)
		}
	}
}
