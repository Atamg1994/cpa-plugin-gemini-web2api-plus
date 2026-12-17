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

// requestScopeKey is the gin context key storing the account pool and requested model
const requestScopeKey = "gemini_web2api.scope"

// requestScope holds the account pool and requested model needed to compute Retry-After and redact account IDs in error responses
type requestScope struct {
	pool  *balancer.AccountPool
	model string
}

// bindScope records the request's account pool and model so subsequent 429/503 responses include Retry-After and error bodies redact account IDs
func bindScope(c *gin.Context, pool *balancer.AccountPool, model string) {
	c.Set(requestScopeKey, requestScope{pool: pool, model: model})
}

// scopeOf returns the account pool and model bound to the request
func scopeOf(c *gin.Context) (requestScope, bool) {
	value, ok := c.Get(requestScopeKey)
	scope, _ := value.(requestScope)
	return scope, ok && scope.pool != nil
}

// upstreamStatus maps upstream errors to HTTP status codes: insufficient account context window maps to 400 (request too large), temporary egress IP restriction (1060) maps to 503 so clients retry automatically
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

// openAIUpstreamCode returns the OpenAI error code for an upstream error; upstream input blocking maps to invalid_prompt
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

// claudeStreamErrorType returns the error event type for an already-started Anthropic stream: 5xx uses overloaded_error (matching Anthropic's in-stream overload error so Claude Code and similar clients retry); others map by status code
func claudeStreamErrorType(err error) string {
	if upstreamStatus(err) >= http.StatusInternalServerError {
		return "overloaded_error"
	}
	return claudeUpstreamType(err)
}

// claudeErrorType maps an HTTP status code to an Anthropic error type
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

// geminiStatusName maps an HTTP status code to a Google RPC status name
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

// openAIErrorType maps an HTTP status code to an OpenAI error type: invalid_request_error for client errors, requests for rate limits, server_error for 5xx and admin cancellation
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

// writeOpenAIError writes an OpenAI error object with message, type, param, and code
func writeOpenAIError(c *gin.Context, status int, code string, message string) {
	message = publicMessage(c, message)
	logging.FromContext(c.Request.Context()).Fail(status, message)
	c.JSON(status, gin.H{"error": openAIErrorObject(status, code, retryMessage(message, setRetryAfter(c, status)))})
}

// openAIError represents an OpenAI error object with fields in official order
type openAIError struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    string  `json:"code"`
}

// openAIErrorObject constructs an OpenAI error object
func openAIErrorObject(status int, code string, message string) openAIError {
	return openAIError{Message: message, Type: openAIErrorType(status), Code: code}
}

func writeClaudeError(c *gin.Context, status int, errorType string, message string) {
	message = publicMessage(c, message)
	logging.FromContext(c.Request.Context()).Fail(status, message)
	c.JSON(status, fieldorder.Official("anthropic", gin.H{
		"type":  "error",
		"error": gin.H{"type": errorType, "message": retryMessage(message, setRetryAfter(c, status))},
	}))
}

func writeGeminiError(c *gin.Context, status int, statusName string, message string) {
	message = publicMessage(c, message)
	logging.FromContext(c.Request.Context()).Fail(status, message)
	c.JSON(status, fieldorder.Official("gemini", gin.H{"error": geminiErrorObject(status, statusName, message, setRetryAfter(c, status))}))
}

// geminiErrorObject constructs a Gemini error object; when seconds > 0, details includes google.rpc.RetryInfo with that delay
func geminiErrorObject(status int, statusName string, message string, seconds int) gin.H {
	object := gin.H{"code": status, "message": message, "status": statusName}
	if seconds > 0 {
		object["details"] = []gin.H{{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": strconv.Itoa(seconds) + "s"}}
	}
	return object
}

// setRetryAfter writes the Retry-After header from retryAfterSeconds on 429/503 responses and returns it, or 0 if no account is cooling down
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

// retryMessage appends "Please try again in <seconds>s." at the end of message when seconds > 0, matching OpenAI rate-limit phrasing
func retryMessage(message string, seconds int) string {
	if seconds <= 0 {
		return message
	}
	if !strings.HasSuffix(message, ".") {
		message += "."
	}
	return message + " Please try again in " + strconv.Itoa(seconds) + "s."
}

// retryAfterSeconds returns how many seconds until a retried request can be queued, i.e., earliest model cooldown end minus modelRecoveryWindow (at least 1s), or 0 if no accounts are cooling down
func retryAfterSeconds(c *gin.Context) int {
	scope, ok := scopeOf(c)
	if !ok {
		return 0
	}
	until := scope.pool.RetryAfter(c.Request.Context(), config.MapModel(scope.model))
	if until.IsZero() {
		return 0
	}
	return max(int(math.Ceil((time.Until(until) - modelRecoveryWindow).Seconds())), 1)
}

// responsesErrorCode returns the Responses failure error code: rate limits, context overflow, and input blocks use OpenAI codes; others use server_error
func responsesErrorCode(err error) string {
	if code := openAIUpstreamCode(err); code == "rate_limit_exceeded" || code == "context_length_exceeded" || code == "invalid_prompt" {
		return code
	}
	return "server_error"
}

// responsesFailure records a post-headers streaming failure and returns the error object for response.failed
func responsesFailure(c *gin.Context, err error) gin.H {
	return gin.H{"code": responsesErrorCode(err), "message": streamFailure(c, err).Error()}
}

// upstreamURLPattern matches the HTTP method and URL prefix in Go HTTP client errors
var upstreamURLPattern = regexp.MustCompile(`(?:Get|Post|Put|Delete|Head) "https?://[^"]*": `)

// upstreamQueryPattern matches the query string of a URL, which contains f.sid, _reqid, and signature parameters
var upstreamQueryPattern = regexp.MustCompile(`(https?://[^\s"?]+)\?[^\s"]*`)

// publicMessage strips upstream request URLs, query strings, and account IDs from error text
func publicMessage(c *gin.Context, message string) string {
	message = upstreamURLPattern.ReplaceAllString(message, "")
	message = upstreamQueryPattern.ReplaceAllString(message, "$1")
	if scope, ok := scopeOf(c); ok {
		for _, account := range scope.pool.Status().Accounts {
			message = replaceWord(message, account.AccountID, "account")
		}
	}
	return message
}

// replaceWord replaces whole-word occurrences of word in text with replacement
func replaceWord(text string, word string, replacement string) string {
	if strings.TrimSpace(word) == "" || !strings.Contains(text, word) {
		return text
	}
	pattern := regexp.MustCompile(`(^|[^\w.-])` + regexp.QuoteMeta(word) + `($|[^\w.-])`)
	for {
		replaced := pattern.ReplaceAllString(text, "${1}"+replacement+"${2}")
		if replaced == text {
			return replaced
		}
		text = replaced
	}
}

// serverErrorPrefix returns the official API English prefix for 5xx error messages, or empty for other statuses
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

// streamFailure records a post-headers streaming failure and returns an error with upstream URLs, query strings, and account IDs redacted, prefixed for 5xx and suffixed with retry seconds for 429/503
func streamFailure(c *gin.Context, err error) error {
	status := upstreamStatus(err)
	logging.FromContext(c.Request.Context()).Fail(status, err.Error())
	return errors.New(retryMessage(serverErrorPrefix(status)+publicMessage(c, err.Error()), retryAfterFor(c, status)))
}

// unavailableCapability returns an explanation that Gemini Web does not provide the requested capability
func unavailableCapability(capability string) string {
	return fmt.Sprintf("Gemini Web does not provide %s; this service only exposes capabilities that the Gemini web app can perform", capability)
}
