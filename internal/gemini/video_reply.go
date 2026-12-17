package gemini

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ErrVideoQuota indicates the account's video generation quota is exhausted or temporarily rate-limited.
var ErrVideoQuota = errors.New("account video generation quota is exhausted or temporarily limited")

// VideoQuotaError carries the reset timestamp reported in an upstream video quota refusal; zero ResetAt falls back to the default model cooldown.
type VideoQuotaError struct {
	ResetAt time.Time
}

// Error returns the video quota limit error message.
func (e *VideoQuotaError) Error() string {
	return ErrVideoQuota.Error()
}

// Is matches VideoQuotaError against ErrVideoQuota.
func (e *VideoQuotaError) Is(target error) bool {
	return target == ErrVideoQuota
}

// VideoQuotaReset returns the video quota reset timestamp carried by err, or zero if absent.
func VideoQuotaReset(err error) time.Time {
	var quotaErr *VideoQuotaError
	if errors.As(err, &quotaErr) {
		return quotaErr.ResetAt
	}
	return time.Time{}
}

// videoQuotaPhrases are characteristic phrases (matched lowercase) in text replies when video quota is exhausted or rate-limited.
var videoQuotaPhrases = []string{
	"out of video generation quota",
	"limit resets",
	"reached your limit",
	"video limit",
	"usage limit",
	"a lot of requests",
	"too many requests",
	"try again later",
	"try again in",
}

// videoRefusalPhrases are refusal phrases (matched lowercase) when Gemini Web refuses to generate a video without returning a fixed failure text.
var videoRefusalPhrases = []string{
	"can't generate",
	"cannot generate",
	"can't create",
	"unable to generate",
	"can't help with",
}

// maxVideoResetHorizon is the maximum future horizon accepted for an upstream reset timestamp.
const maxVideoResetHorizon = 7*24*time.Hour + time.Hour

var (
	videoResetRelativePattern = regexp.MustCompile(`(?i)\bin\s+(\d+)\s*(seconds?|secs?|minutes?|mins?|hours?|hrs?)\b`)
	videoResetMonthDayPattern = regexp.MustCompile(`(?i)\b(?:on\s+)?(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+(\d{1,2})(?:,\s*|\s+at\s+)(\d{1,2}:\d{2}\s*(?:AM|PM))\b`)
	videoResetClockPattern    = regexp.MustCompile(`(?i)\b(?:at|until)\s+(\d{1,2}:\d{2}\s*(?:AM|PM))\b`)
)

// isVideoQuotaText reports whether a video request's text reply indicates quota exhaustion or rate limiting.
func isVideoQuotaText(text string) bool {
	lower := strings.ToLower(text)
	for _, phrase := range videoQuotaPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// isVideoRefusalText reports whether a video request's text reply is a video generation refusal.
func isVideoRefusalText(text string) bool {
	lower := strings.ToLower(text)
	for _, phrase := range videoRefusalPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// parseVideoResetTime parses a future reset timestamp from upstream quota notices or refusal text, returning zero if not found or out of range.
func parseVideoResetTime(now time.Time, texts ...string) time.Time {
	for _, text := range texts {
		if text == "" {
			continue
		}
		if match := videoResetRelativePattern.FindStringSubmatch(text); match != nil {
			amount, err := strconv.Atoi(match[1])
			if err == nil && amount > 0 {
				var unit time.Duration
				switch strings.ToLower(match[2][:1]) {
				case "s":
					unit = time.Second
				case "m":
					unit = time.Minute
				case "h":
					unit = time.Hour
				}
				if delay := time.Duration(amount) * unit; delay > 0 && delay <= maxVideoResetHorizon {
					return now.Add(delay).Round(0)
				}
			}
		}
		if match := videoResetMonthDayPattern.FindStringSubmatch(text); match != nil {
			month := strings.ToUpper(match[1][:1]) + strings.ToLower(match[1][1:3])
			stamp := fmt.Sprintf("%d %s %s %s", now.Year(), month, match[2], normalizeMeridiemClock(match[3]))
			if parsed, err := time.ParseInLocation("2006 Jan 2 3:04 PM", stamp, now.Location()); err == nil {
				if !parsed.After(now) && now.Month() == time.December && parsed.Month() == time.January {
					parsed = parsed.AddDate(1, 0, 0)
				}
				if validVideoReset(now, parsed) {
					return parsed
				}
			}
		}
		if match := videoResetClockPattern.FindStringSubmatch(text); match != nil {
			stamp := fmt.Sprintf("%s %s", now.Format("2006-01-02"), normalizeMeridiemClock(match[1]))
			if parsed, err := time.ParseInLocation("2006-01-02 3:04 PM", stamp, now.Location()); err == nil {
				if !parsed.After(now) {
					parsed = parsed.AddDate(0, 0, 1)
				}
				if validVideoReset(now, parsed) {
					return parsed
				}
			}
		}
	}
	return time.Time{}
}

// normalizeMeridiemClock normalizes a 12-hour clock string into "3:04 PM" form.
func normalizeMeridiemClock(raw string) string {
	cleaned := strings.ToUpper(strings.TrimSpace(raw))
	suffix := cleaned[len(cleaned)-2:]
	clock := strings.TrimSpace(cleaned[:len(cleaned)-2])
	return clock + " " + suffix
}

// validVideoReset reports whether a candidate reset timestamp lies within a reasonable future window.
func validVideoReset(now, reset time.Time) bool {
	return reset.After(now) && !reset.After(now.Add(maxVideoResetHorizon))
}

// videoQuotaErrorFromRichContent extracts quota-exhausted status and reset timestamp from video rich content, returning nil if absent or if a finished video URL is present.
func videoQuotaErrorFromRichContent(raw any) *ProtocolError {
	file, _ := valueAt(raw, 0, 0, 0, 0)
	if mediaURL, _ := stringAt(file, 7, 1); mediaURL != "" {
		return nil
	}
	detail, resetUnix := scanVideoQuotaRichContent(raw)
	if detail == "" {
		return nil
	}
	now := time.Now()
	var resetAt time.Time
	if resetUnix > 0 {
		if candidate := time.Unix(resetUnix, 0); validVideoReset(now, candidate) {
			resetAt = candidate
		}
	}
	return videoQuotaError("", detail, resetAt)
}

// scanVideoQuotaRichContent recursively scans video rich content for quota exhaustion text and [unixSeconds, nanos] reset timestamps.
func scanVideoQuotaRichContent(value any) (string, int64) {
	var detail string
	var resetUnix int64
	var walk func(any)
	walk = func(node any) {
		switch typed := node.(type) {
		case string:
			if detail == "" && strings.Contains(strings.ToLower(typed), "out of video generation quota") {
				detail = typed
			}
		case []any:
			if len(typed) == 2 {
				sec, okSec := int64Value(typed[0])
				ns, okNS := int64Value(typed[1])
				if okSec && okNS && sec >= 1_700_000_000 && sec < 2_000_000_000 && ns >= 0 && ns < 1_000_000_000 && sec > resetUnix {
					resetUnix = sec
				}
			}
			for _, item := range typed {
				walk(item)
			}
		case map[string]any:
			for _, item := range typed {
				walk(item)
			}
		}
	}
	walk(value)
	return detail, resetUnix
}

// int64Value converts a JSON-decoded number to int64.
func int64Value(value any) (int64, bool) {
	switch typed := value.(type) {
	case float64:
		return int64(typed), float64(int64(typed)) == typed
	case int:
		return int64(typed), true
	case int64:
		return typed, true
	}
	return 0, false
}

// videoQuotaError returns a retryable 429 ProtocolError for video quota exhaustion or rate limiting.
func videoQuotaError(text, limitNotice string, resetAt time.Time) *ProtocolError {
	detail := strings.TrimSpace(limitNotice)
	if detail == "" {
		detail = strings.TrimSpace(text)
	}
	message := "account video generation quota is exhausted or temporarily limited; retry later or switch accounts"
	if !resetAt.IsZero() {
		message = fmt.Sprintf("account video generation quota is exhausted or temporarily limited; expected to reset at %s", resetAt.Local().Format(time.TimeOnly))
	}
	if detail != "" {
		message += ": " + detail
	}
	return &ProtocolError{
		HTTPStatus: 429,
		Code:       429,
		Message:    message,
		Retryable:  true,
		Cause:      &VideoQuotaError{ResetAt: resetAt},
	}
}

// videoRefusalError returns a retryable 502 ProtocolError when Gemini Web refuses to generate a video.
func videoRefusalError(text string) *ProtocolError {
	return &ProtocolError{
		HTTPStatus: 502,
		Code:       502,
		Message:    fmt.Sprintf("Gemini Web refused to generate video and returned no video file: %s", strings.TrimSpace(text)),
		Retryable:  true,
		Cause:      ErrUpstreamFailureText,
	}
}

// noVideoError returns a retryable 502 ProtocolError when video generation returns only text or empty content without producing a video.
func noVideoError(text string) *ProtocolError {
	message := "Gemini Web did not return a generated video; please retry later"
	if text = strings.TrimSpace(text); text != "" {
		message = "Gemini Web did not generate a video and returned text instead: " + text
	}
	return &ProtocolError{HTTPStatus: 502, Code: 502, Message: message, Retryable: true, Cause: ErrUpstreamFailureText}
}
