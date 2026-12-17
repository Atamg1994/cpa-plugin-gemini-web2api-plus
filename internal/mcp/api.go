package mcp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// forwardedHeaders lists auth and origin headers forwarded to in-process public API calls.
var forwardedHeaders = []string{"Authorization", "X-Api-Key", "X-Goog-Api-Key", "Origin"}

// recorder captures responses from in-process public API requests.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header {
	return r.header
}

func (r *recorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(data)
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (r *recorder) Flush() {}

// do dispatches an internal public API request using the MCP request's auth headers, key query parameter, remote address, and context.
func (s *server) do(c *gin.Context, method string, path string, body any) (int, http.Header, []byte) {
	var reader io.Reader = http.NoBody
	if body != nil {
		encoded, _ := json.Marshal(body)
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(c.Request.Context(), method, path, reader)
	if err != nil {
		return http.StatusInternalServerError, nil, []byte(err.Error())
	}
	request.Host, request.RemoteAddr = c.Request.Host, c.Request.RemoteAddr
	if key := c.Query("key"); key != "" {
		query := request.URL.Query()
		query.Set("key", key)
		request.URL.RawQuery = query.Encode()
	}
	for _, name := range forwardedHeaders {
		if value := c.GetHeader(name); value != "" {
			request.Header.Set(name, value)
		}
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response := &recorder{header: http.Header{}}
	s.api.ServeHTTP(response, request)
	return response.status, response.header, response.body.Bytes()
}

// call invokes a public API endpoint and decodes a 200 response into target, returning an error with the API message for other statuses.
func (s *server) call(c *gin.Context, method string, path string, body any, target any) error {
	status, _, data := s.do(c, method, path, body)
	if status != http.StatusOK {
		return apiError(status, data)
	}
	return json.Unmarshal(data, target)
}

// apiError extracts the status code and error message from a public API error response.
func apiError(status int, body []byte) error {
	var envelope struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	message := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &envelope) == nil && envelope.Error.Message != "" {
		message = envelope.Error.Message
	}
	return fmt.Errorf("HTTP %d: %s", status, message)
}
