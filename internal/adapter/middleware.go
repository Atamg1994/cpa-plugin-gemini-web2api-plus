package adapter

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
	"github.com/gin-gonic/gin"
	"github.com/klauspost/compress/zstd"
)

// maxJSONRequestBodyBytes caps JSON API request bodies (including after decompression) to prevent decompression bombs or OOM.
var maxJSONRequestBodyBytes int64 = 256 << 20

func decompressedBodyLimit(path string) int64 {
	if strings.HasPrefix(path, "/v1/files") || strings.HasPrefix(path, "/upload/") {
		return fileUploadLimit
	}
	return maxJSONRequestBodyBytes
}

// DecompressMiddleware decompresses gzip and zstd request bodies per Content-Encoding; decompression runs synchronously as the handler reads the body, body size limits apply to the decompressed bytes, and the decompressor closes when the request ends.
func DecompressMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		encoding := strings.ToLower(strings.TrimSpace(c.GetHeader("Content-Encoding")))
		if encoding == "" || encoding == "identity" {
			c.Next()
			return
		}
		var body io.ReadCloser
		switch encoding {
		case "gzip", "x-gzip":
			reader, err := gzip.NewReader(c.Request.Body)
			if err != nil {
				writeProtocolError(c, http.StatusBadRequest, fmt.Sprintf("request body is not valid %s data: %v", encoding, err))
				c.Abort()
				return
			}
			body = reader
		case "zstd":
			decoder, err := zstd.NewReader(c.Request.Body, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20))
			if err != nil {
				writeProtocolError(c, http.StatusBadRequest, fmt.Sprintf("request body is not valid %s data: %v", encoding, err))
				c.Abort()
				return
			}
			body = decoder.IOReadCloser()
		default:
			writeProtocolError(c, http.StatusUnsupportedMediaType, fmt.Sprintf("unsupported request body compression %q; supported encodings are gzip and zstd", encoding))
			c.Abort()
			return
		}
		defer body.Close()
		c.Request.Body = http.MaxBytesReader(c.Writer, body, decompressedBodyLimit(c.Request.URL.Path))
		c.Request.Header.Del("Content-Encoding")
		c.Request.ContentLength = -1
		c.Next()
	}
}

// writeProtocolError writes an error response formatted for the request's protocol
func writeProtocolError(c *gin.Context, status int, message string) {
	switch {
	case IsGeminiRequest(c):
		writeGeminiError(c, status, geminiStatusName(status), message)
	case strings.HasPrefix(c.Request.URL.Path, "/v1/messages") || c.GetHeader("anthropic-version") != "":
		writeClaudeError(c, status, claudeErrorType(status), message)
	default:
		writeOpenAIError(c, status, "invalid_request", message)
	}
}

// RequestMiddleware assigns an ID to public API requests, tracks generation stages, logs the outcome on completion, and records generation requests in the ledger
func RequestMiddleware(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()
		request, ctx := logging.NewRequest(c.Request.Context(), c.Request.Method, c.Request.URL.Path, c.ClientIP())
		c.Request = c.Request.WithContext(ctx)
		c.Header("X-Request-ID", request.ID())
		var capture *bodyCapture
		if store.BodyCapture() {
			capture = captureBodies(c)
		}
		c.Next()
		status := c.Writer.Status()
		info := request.Finish(status, ctx.Err() != nil)
		if request.Begun() {
			store.Record(info, capture.body())
			return
		}
		target := c.Request.Method + " " + c.Request.URL.Path
		switch {
		case status == http.StatusNotFound && c.FullPath() == "":
			logging.Warn(logging.SourceRequest, "Unknown route", "", target, "IP", c.ClientIP())
		case status >= 400:
			logging.Warn(logging.SourceRequest, "Request rejected", "", target, "", status, "", info.Error)
		default:
			logging.Debug(logging.SourceRequest, "Request", "", target, "", status, "", time.Since(started))
		}
	}
}

// bodyCapture records the first requestdb.BodyLimit bytes and raw byte counts of the request and response bodies
type bodyCapture struct {
	gin.ResponseWriter
	request  limitedBuffer
	response limitedBuffer
}

// limitedBuffer retains only the first requestdb.BodyLimit bytes while counting total bytes
type limitedBuffer struct {
	data  bytes.Buffer
	total int64
}

func (buffer *limitedBuffer) Write(data []byte) (int, error) {
	buffer.total += int64(len(data))
	if room := requestdb.BodyLimit - buffer.data.Len(); room > 0 {
		buffer.data.Write(data[:min(len(data), room)])
	}
	return len(data), nil
}

// captureBodies tees request body reads and response writes to record bodies simultaneously
func captureBodies(c *gin.Context) *bodyCapture {
	capture := &bodyCapture{ResponseWriter: c.Writer}
	if c.Request.Body != nil {
		c.Request.Body = struct {
			io.Reader
			io.Closer
		}{io.TeeReader(c.Request.Body, &capture.request), c.Request.Body}
	}
	c.Writer = capture
	return capture
}

func (capture *bodyCapture) Write(data []byte) (int, error) {
	_, _ = capture.response.Write(data)
	return capture.ResponseWriter.Write(data)
}

func (capture *bodyCapture) WriteString(data string) (int, error) {
	_, _ = capture.response.Write([]byte(data))
	return capture.ResponseWriter.WriteString(data)
}

func (capture *bodyCapture) Unwrap() http.ResponseWriter {
	return capture.ResponseWriter
}

// body returns the captured bodies, or nil if body capture was not enabled
func (capture *bodyCapture) body() *requestdb.Body {
	if capture == nil {
		return nil
	}
	return &requestdb.Body{
		Request: capture.request.data.Bytes(), RequestSize: capture.request.total,
		Response: capture.response.data.Bytes(), ResponseSize: capture.response.total,
	}
}

// thinkingLevelNames returns the lowercase names of a model's supported thinking levels
func thinkingLevelNames(levels []gemini.ThinkingLevel) []string {
	names := make([]string, 0, len(levels))
	for _, level := range levels {
		names = append(names, level.String())
	}
	return names
}

// IsGeminiRequest reports whether the request belongs to the Gemini protocol; requests under /v1 are identified by model method paths or the x-goog-api-key header, and on shared model/file query routes also by a key query parameter without Authorization or anthropic-version headers
func IsGeminiRequest(c *gin.Context) bool {
	path := c.Request.URL.Path
	return strings.HasPrefix(path, "/v1beta/") || strings.HasPrefix(path, "/upload/") || strings.HasPrefix(path, "/ws/google.ai.generativelanguage.") ||
		strings.HasPrefix(path, "/v1/models/") && strings.Contains(path, ":") || strings.HasPrefix(path, "/v1/interactions") || strings.HasPrefix(path, "/v1/cachedContents") ||
		c.GetHeader("x-goog-api-key") != "" || c.Query("key") != "" && c.GetHeader("Authorization") == "" && c.GetHeader("anthropic-version") == "" && sharedGeminiRoute(c)
}

// sharedGeminiRoute reports whether the request hits a route shared between Gemini and OpenAI: GET /v1/models, /v1/models/{id}, /v1/files, /v1/files/{id}, and DELETE /v1/files/{id}
func sharedGeminiRoute(c *gin.Context) bool {
	path := c.Request.URL.Path
	switch c.Request.Method {
	case http.MethodGet:
		return path == "/v1/models" || strings.HasPrefix(path, "/v1/models/") || path == "/v1/files" || strings.HasPrefix(path, "/v1/files/") && strings.Count(path, "/") == 3
	case http.MethodDelete:
		return strings.HasPrefix(path, "/v1/files/") && strings.Count(path, "/") == 3
	}
	return false
}

// GeminiOr dispatches between Gemini and OpenAI handlers on routes shared by both protocols
func GeminiOr(gemini, openAI gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		if IsGeminiRequest(c) {
			gemini(c)
			return
		}
		openAI(c)
	}
}
