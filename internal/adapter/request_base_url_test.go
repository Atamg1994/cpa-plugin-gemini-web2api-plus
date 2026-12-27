package adapter

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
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

func TestResumableUploadSizeLimitAndConcurrency(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store, err := requestdb.Open(filepath.Join(t.TempDir(), "requests.db"))
	if err != nil {
		t.Fatalf("requestdb.Open: %v", err)
	}
	defer store.Close()

	prevLimit := fileUploadLimit
	fileUploadLimit = 64
	defer func() { fileUploadLimit = prevLimit }()

	router := gin.New()
	router.POST("/upload/v1beta/files", GeminiFileUploadHandler(store))

	reqOver := httptest.NewRequest(http.MethodPost, "http://api.local/upload/v1beta/files", bytes.NewReader([]byte(`{"file":{"displayName":"big.bin"}}`)))
	reqOver.Header.Set("X-Goog-Upload-Protocol", "resumable")
	reqOver.Header.Set("X-Goog-Upload-Header-Content-Length", "65")
	recOver := httptest.NewRecorder()
	router.ServeHTTP(recOver, reqOver)
	if recOver.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for expected > fileUploadLimit, got %d body=%s", recOver.Code, recOver.Body.String())
	}

	reqStart := httptest.NewRequest(http.MethodPost, "http://api.local/upload/v1beta/files", bytes.NewReader([]byte(`{"file":{"displayName":"chunked.bin"}}`)))
	reqStart.Header.Set("X-Goog-Upload-Protocol", "resumable")
	reqStart.Header.Set("X-Goog-Upload-Header-Content-Type", "application/octet-stream")
	recStart := httptest.NewRecorder()
	router.ServeHTTP(recStart, reqStart)
	if recStart.Code != http.StatusOK {
		t.Fatalf("start resumable upload failed: %d body=%s", recStart.Code, recStart.Body.String())
	}
	uploadURL, err := url.Parse(recStart.Header().Get("X-Goog-Upload-URL"))
	if err != nil || uploadURL.Query().Get("upload_id") == "" {
		t.Fatalf("invalid X-Goog-Upload-URL: %q err=%v", recStart.Header().Get("X-Goog-Upload-URL"), err)
	}
	target := uploadURL.RequestURI()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		qReq := httptest.NewRequest(http.MethodPost, target, nil)
		qReq.Header.Set("X-Goog-Upload-Command", "query")
		qRec := httptest.NewRecorder()
		router.ServeHTTP(qRec, qReq)
		if qRec.Code != http.StatusOK {
			t.Errorf("concurrent query failed: %d", qRec.Code)
		}
	}()
	go func() {
		defer wg.Done()
		c1Req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(bytes.Repeat([]byte("a"), 40)))
		c1Req.Header.Set("X-Goog-Upload-Command", "upload")
		c1Req.Header.Set("X-Goog-Upload-Offset", "0")
		c1Rec := httptest.NewRecorder()
		router.ServeHTTP(c1Rec, c1Req)
		if c1Rec.Code != http.StatusOK {
			t.Errorf("chunk 1 upload failed: %d body=%s", c1Rec.Code, c1Rec.Body.String())
		}
	}()
	wg.Wait()

	c2Req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(bytes.Repeat([]byte("b"), 40)))
	c2Req.Header.Set("X-Goog-Upload-Command", "upload")
	c2Req.Header.Set("X-Goog-Upload-Offset", strconv.Itoa(40))
	c2Rec := httptest.NewRecorder()
	router.ServeHTTP(c2Rec, c2Req)
	if c2Rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 when cumulative chunks exceed limit, got %d body=%s", c2Rec.Code, c2Rec.Body.String())
	}

	qAfter := httptest.NewRequest(http.MethodPost, target, nil)
	qAfter.Header.Set("X-Goog-Upload-Command", "query")
	recAfter := httptest.NewRecorder()
	router.ServeHTTP(recAfter, qAfter)
	if recAfter.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after aborted oversized upload, got %d", recAfter.Code)
	}
}
