package adapter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/fieldorder"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/gin-gonic/gin"
)

// requestScopeKey is the Gin context key storing the account pool and requested model
const requestScopeKey = "gemini_web2api.scope"

// requestScope holds the account pool and requested model needed to compute Retry-After and redact account IDs in error responses
type requestScope struct {
	pool  *balancer.AccountPool
	model string
}

// bindScope records the request's account pool and model so subsequent 429/503 errors include Retry-After and redact account IDs
func bindScope(c *gin.Context, pool *balancer.AccountPool, model string) {
	c.Set(requestScopeKey, requestScope{pool: pool, model: model})
}

// scopeOf returns the account pool and model bound to the request
func scopeOf(c *gin.Context) (requestScope, bool) {
	value, ok := c.Get(requestScopeKey)
	scope, _ := value.(requestScope)
	return scope, ok && scope.pool != nil
}

// upstreamStatus maps an upstream error to an HTTP status: account context window exhaustion returns 400 (request too large), and temporary egress IP restriction (1060) returns 503 so clients retry automatically
func upstreamStatus(err error) int {
	if errors.Is(err, context.Canceled) {
		return logging.StatusClientClosed
	}
	if isAccountContextError(err) {
		return http.StatusBadRequest
	}
	var protocolErr *gemini.ProtocolError
	if errors.As(err, &protocolErr) {
		if protocolErr.Code == 1060 {
			return http.StatusServiceUnavailable
		}
		if protocolErr.HTTPStatus >= 400 && protocolErr.HTTPStatus <= 599 {
			return protocolErr.HTTPStatus
		}
		if protocolErr.Retryable {
			return http.StatusServiceUnavailable
		}
	}
	return http.StatusBadGateway
}

// openAIUpstreamCode returns the OpenAI error code for an upstream error; upstream input filtering maps to invalid_prompt
func openAIUpstreamCode(err error) string {
	if isAccountContextError(err) {
		return "context_length_exceeded"
	}
	if errors.Is(err, gemini.ErrInputBlocked) {
		return "invalid_prompt"
	}
	var mismatch *outputMismatchError
	if errors.As(err, &mismatch) && mismatch.validation {
		return "output_validation_error"
	}
	switch upstreamStatus(err) {
	case http.StatusNotFound:
		return "model_not_found"
	case http.StatusTooManyRequests:
		return "rate_limit_exceeded"
	case http.StatusBadRequest:
		return "invalid_request"
	case logging.StatusClientClosed:
		return "request_cancelled"
	}
	return "upstream_error"
}

// claudeUpstreamType returns the Anthropic error type for an upstream error
func claudeUpstreamType(err error) string {
	return claudeErrorType(upstreamStatus(err))
}

// claudeStreamErrorType returns the error event type for an already-started Anthropic stream: 5xx maps to overloaded_error matching Anthropic's in-stream overload error so clients like Claude Code retry; others map by status code
func claudeStreamErrorType(err error) string {
	if upstreamStatus(err) >= http.StatusInternalServerError {
		return "overloaded_error"
	}
	return claudeUpstreamType(err)
}

// claudeErrorType returns the Anthropic error type corresponding to an HTTP status code
func claudeErrorType(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusRequestEntityTooLarge:
		return "request_too_large"
	case http.StatusTooManyRequests:
		return "rate_limit_error"
	case http.StatusServiceUnavailable, 529:
		return "overloaded_error"
	case http.StatusGatewayTimeout:
		return "timeout_error"
	case logging.StatusClientClosed:
		return "api_error"
	default:
		if status >= 400 && status < 500 {
			return "invalid_request_error"
		}
		return "api_error"
	}
}

// geminiUpstreamStatus returns the Google RPC status name for an upstream error
func geminiUpstreamStatus(err error) string {
	return geminiStatusName(upstreamStatus(err))
}

// geminiStatusName returns the Google RPC status name corresponding to an HTTP status code
func geminiStatusName(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return "INVALID_ARGUMENT"
	case http.StatusUnauthorized:
		return "UNAUTHENTICATED"
	case http.StatusForbidden:
		return "PERMISSION_DENIED"
	case http.StatusNotFound:
		return "NOT_FOUND"
	case http.StatusConflict:
		return "ABORTED"
	case http.StatusTooManyRequests:
		return "RESOURCE_EXHAUSTED"
	case 499:
		return "CANCELLED"
	case http.StatusNotImplemented:
		return "UNIMPLEMENTED"
	case http.StatusServiceUnavailable:
		return "UNAVAILABLE"
	case http.StatusGatewayTimeout:
		return "DEADLINE_EXCEEDED"
	default:
		if status >= 400 && status < 500 {
			return "FAILED_PRECONDITION"
		}
		return "INTERNAL"
	}
}

// openAIErrorType returns the OpenAI error type for an HTTP status code: invalid_request_error for client errors, requests for rate limits, and server_error for server errors and admin cancellations
func openAIErrorType(status int) string {
	switch {
	case status == http.StatusTooManyRequests:
		return "requests"
	case status >= 500 || status == logging.StatusClientClosed:
		return "server_error"
	default:
		return "invalid_request_error"
	}
}

// writeOpenAIError writes an OpenAI error response with message, type, param, and code fields
func writeOpenAIError(c *gin.Context, status int, code string, message string) {
	message = publicMessage(c, message)
	logging.FromContext(c.Request.Context()).Fail(status, message)
	c.JSON(status, gin.H{"error": openAIErrorObject(status, code, retryMessage(publicErrorText(status, message), setRetryAfter(c, status)))})
}

// openAIError is the OpenAI error object with fields in official order
type openAIError struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    string  `json:"code"`
}

// openAIErrorObject returns an OpenAI error object
func openAIErrorObject(status int, code string, message string) openAIError {
	return openAIError{Message: message, Type: openAIErrorType(status), Code: code}
}

func writeClaudeError(c *gin.Context, status int, errorType string, message string) {
	message = publicMessage(c, message)
	logging.FromContext(c.Request.Context()).Fail(status, message)
	c.JSON(status, fieldorder.Official("anthropic", gin.H{
		"type":  "error",
		"error": gin.H{"type": errorType, "message": retryMessage(publicErrorText(status, message), setRetryAfter(c, status))},
	}))
}

func writeGeminiError(c *gin.Context, status int, statusName string, message string) {
	message = publicMessage(c, message)
	logging.FromContext(c.Request.Context()).Fail(status, message)
	c.JSON(status, fieldorder.Official("gemini", gin.H{"error": geminiErrorObject(status, statusName, publicErrorText(status, message), setRetryAfter(c, status))}))
}

// geminiErrorObject returns a Gemini error object; when seconds > 0, details includes google.rpc.RetryInfo with that delay
func geminiErrorObject(status int, statusName string, message string, seconds int) gin.H {
	object := gin.H{"code": status, "message": message, "status": statusName}
	if seconds > 0 {
		object["details"] = []gin.H{{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": strconv.Itoa(seconds) + "s"}}
	}
	return object
}

// setRetryAfter writes the retryAfterSeconds value to Retry-After on 429/503 responses and returns it; writes nothing and returns 0 when no accounts are in cooldown
func setRetryAfter(c *gin.Context, status int) int {
	seconds := retryAfterFor(c, status)
	if seconds > 0 {
		c.Header("Retry-After", strconv.Itoa(seconds))
	}
	return seconds
}

// retryAfterFor returns the retry delay in seconds for 429/503 errors, or 0 for other statuses
func retryAfterFor(c *gin.Context, status int) int {
	if status != http.StatusTooManyRequests && status != http.StatusServiceUnavailable {
		return 0
	}
	return retryAfterSeconds(c)
}

// retryMessage appends "Please try again in <seconds>s." at the end of message when seconds > 0, matching OpenAI rate-limit messages
func retryMessage(message string, seconds int) string {
	if seconds <= 0 {
		return message
	}
	if !strings.HasSuffix(message, ".") {
		message += "."
	}
	return message + " Please try again in " + strconv.Itoa(seconds) + "s."
}

// retryAfterSeconds returns the seconds until a retried request will be queued and accepted (the earliest cooldown expiry for the requested model minus modelRecoveryWindow, minimum 1s), or 0 if no accounts are cooling down
func retryAfterSeconds(c *gin.Context) int {
	scope, ok := scopeOf(c)
	if !ok {
		return 0
	}
	until := scope.pool.RetryAfter(c.Request.Context(), config.MapModel(scope.model))
	if until.IsZero() {
		return 0
	}
	return max(int(math.Ceil((time.Until(until) - recoveryWindow(scope.pool)).Seconds())), 1)
}

// responsesErrorCode returns the error code for a Responses failed object: rate limits, context overflow, and blocked input use OpenAI error codes, and all others use server_error
func responsesErrorCode(err error) string {
	if code := openAIUpstreamCode(err); code == "rate_limit_exceeded" || code == "context_length_exceeded" || code == "invalid_prompt" {
		return code
	}
	return "server_error"
}

// responsesFailure records a failure after streaming headers have been sent and returns the error object for response.failed
func responsesFailure(c *gin.Context, err error) gin.H {
	return gin.H{"code": responsesErrorCode(err), "message": streamFailure(c, err).Error()}
}

// upstreamURLPattern matches the HTTP method and URL prefix in Go HTTP client errors
var upstreamURLPattern = regexp.MustCompile(`(?:Get|Post|Put|Delete|Head) "https?://[^"]*": `)

// upstreamQueryPattern matches URL query strings containing f.sid, _reqid, and signature parameters
var upstreamQueryPattern = regexp.MustCompile(`(https?://[^\s"?]+)\?[^\s"]*`)

// publicMessage strips upstream request URLs, query strings, and account IDs from error text
func publicMessage(c *gin.Context, message string) string {
	message = upstreamURLPattern.ReplaceAllString(message, "")
	message = upstreamQueryPattern.ReplaceAllString(message, "$1")
	if scope, ok := scopeOf(c); ok {
		for _, accountID := range scope.pool.AccountIDs() {
			message = replaceWord(message, accountID, "account")
		}
	}
	return message
}

func isWordBoundaryByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b == '_' || b == '.' || b == '-'
}

// replaceWord replaces whole-word occurrences of word in text with replacement via byte scanning.
func replaceWord(text string, word string, replacement string) string {
	if strings.TrimSpace(word) == "" || !strings.Contains(text, word) {
		return text
	}
	var out strings.Builder
	out.Grow(len(text))
	wlen := len(word)
	cursor := 0
	for cursor < len(text) {
		idx := strings.Index(text[cursor:], word)
		if idx < 0 {
			out.WriteString(text[cursor:])
			break
		}
		start := cursor + idx
		end := start + wlen
		leftOK := start == 0 || !isWordBoundaryByte(text[start-1])
		rightOK := end == len(text) || !isWordBoundaryByte(text[end])
		if leftOK && rightOK {
			out.WriteString(text[cursor:start])
			out.WriteString(replacement)
			cursor = end
		} else {
			out.WriteString(text[cursor : start+1])
			cursor = start + 1
		}
	}
	return out.String()
}

// serverErrorPrefix returns the official English API prefix for 5xx error text, or an empty string for other statuses
func serverErrorPrefix(status int) string {
	switch {
	case status == http.StatusServiceUnavailable:
		return "Service unavailable: "
	case status == http.StatusGatewayTimeout:
		return "Request timed out: "
	case status >= 500:
		return "Internal server error: "
	}
	return ""
}

// publicErrorText prepends the official English API prefix to public 5xx error text
func publicErrorText(status int, message string) string {
	return serverErrorPrefix(status) + message
}

// streamFailure records a failure after streaming headers have been sent and returns the error with upstream URLs, query strings, and account IDs stripped; 5xx errors start with the official English prefix, and 429/503 errors append the retry delay in seconds
func streamFailure(c *gin.Context, err error) error {
	status := upstreamStatus(err)
	logging.FromContext(c.Request.Context()).Fail(status, err.Error())
	return errors.New(retryMessage(publicErrorText(status, publicMessage(c, err.Error())), retryAfterFor(c, status)))
}

// unavailableCapability returns a message explaining that Gemini Web does not provide a given capability
func unavailableCapability(capability string) string {
	return fmt.Sprintf("Gemini Web does not provide %s; this service only exposes capabilities that the Gemini web app can perform", capability)
}
