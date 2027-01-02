package gemini

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ErrVideoQuota indicates the account's video generation quota is exhausted or temporarily limited.
var ErrVideoQuota = errors.New("account video generation quota exhausted or temporarily limited")

// VideoQuotaError carries the quota reset time from an upstream video quota refusal; a zero ResetAt falls back to the default model cooldown duration.
type VideoQuotaError struct {
	ResetAt time.Time
}

// Error returns the video quota error description.
func (e *VideoQuotaError) Error() string {
	return ErrVideoQuota.Error()
}

// Is matches VideoQuotaError to ErrVideoQuota.
func (e *VideoQuotaError) Is(target error) bool {
	return target == ErrVideoQuota
}

// VideoQuotaReset returns the video quota reset time carried by err, or zero if none.
func VideoQuotaReset(err error) time.Time {
	var quotaErr *VideoQuotaError
	if errors.As(err, &quotaErr) {
		return quotaErr.ResetAt
	}
	return time.Time{}
}

// videoQuotaPhrases lists characteristic text-reply phrases returned by Gemini Web when video quota is exhausted or rate-limited (lowercase match).
var videoQuotaPhrases = []string{
	"out of video generation quota",
	"limit resets",
	"reached your limit",
	"video limit",
	"usage limit",
	"a lot of requests",
	"too many requests",
	"try again in",
	"at full capacity",
	"达到容量上限",
	"已達容量上限",
}

// videoRefusalPhrases lists refusal phrases returned by Gemini Web when declining video generation without a canned failure reply (lowercase match).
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
	videoResetRelativePattern   = regexp.MustCompile(`(?i)\bin\s+(\d+)\s*(seconds?|secs?|minutes?|mins?|hours?|hrs?)\b`)
	videoResetMonthDayPattern   = regexp.MustCompile(`(?i)\b(?:on\s+)?(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+(\d{1,2})(?:,\s*|\s+at\s+|\s+)(\d{1,2}:\d{2})(?:\s*(AM|PM)\b|(?:[^0-9A-Za-z:]|$))`)
	videoResetDayMonthPattern   = regexp.MustCompile(`(?i)\b(?:on\s+)?(\d{1,2})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?(?:,\s*|\s+at\s+|\s+)(\d{1,2}:\d{2})(?:\s*(AM|PM)\b|(?:[^0-9A-Za-z:]|$))`)
	videoResetViDayMonthPattern = regexp.MustCompile(`(?i)(?:^|[\s,(:])(?:(?:on|vào|ngày)\s+)?(\d{1,2})\s+(?:thg|tháng)\.?\s*(\d{1,2})(?:,?\s*(?:at|lúc)\s+|,\s*|\s+)(\d{1,2}:\d{2})(?:\s*(AM|PM)\b|(?:[^0-9A-Za-z:]|$))`)
	videoResetViTimeDayPattern  = regexp.MustCompile(`(?i)(?:^|[\s,(:])(?:(?:vào|lúc|at)\s+)?(\d{1,2}:\d{2})(?:\s*(AM|PM)\b)?(?:,?\s*ngày\s+|,\s*|\s+)(\d{1,2})\s+(?:thg|tháng)\.?\s*(\d{1,2})(?:[^0-9]|$)`)
	videoResetCJKMonthPattern   = regexp.MustCompile(`(?i)(\d{1,2})月(\d{1,2})日\s*(上午|下午)?\s*(\d{1,2}:\d{2})(?:\s*(AM|PM)\b)?`)
	videoResetClockPattern      = regexp.MustCompile(`(?i)(?:^|[\s,(:])(?:at|until|lúc|vào|đến)\s+(\d{1,2}:\d{2})(?:\s*(AM|PM)\b|(?:[^0-9A-Za-z:]|$))`)
)

// isVideoQuotaText reports whether a text reply to a video request indicates quota exhaustion or rate limiting.
func isVideoQuotaText(text string) bool {
	lower := strings.ToLower(text)
	for _, phrase := range videoQuotaPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// isVideoRefusalText reports whether a text reply to a video request is a video refusal.
func isVideoRefusalText(text string) bool {
	lower := strings.ToLower(text)
	for _, phrase := range videoRefusalPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// parseVideoResetTime parses a future reset timestamp from upstream quota or refusal notices, returning zero if not found or outside the valid horizon.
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
				if unit > 0 && time.Duration(amount) <= maxVideoResetHorizon/unit {
					if delay := time.Duration(amount) * unit; delay > 0 && delay <= maxVideoResetHorizon {
						return now.Add(delay).Round(0)
					}
				}
			}
		}
		if parsed, matched := parseExplicitDateReset(now, text); matched {
			if !parsed.IsZero() {
				return parsed
			}
			continue
		}
		if match := videoResetClockPattern.FindStringSubmatch(text); match != nil {
			if hour, min, ok := parseResetClock(match[1], match[2]); ok {
				parsed := time.Date(now.Year(), now.Month(), now.Day(), hour, min, 0, 0, now.Location())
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

// parseExplicitDateReset parses a reset timestamp with an explicit month and day; matched=true indicates the text contained an explicit date so it won't fall back to clock-only next-day inference.
func parseExplicitDateReset(now time.Time, text string) (time.Time, bool) {
	if match := videoResetMonthDayPattern.FindStringSubmatch(text); match != nil {
		if month, ok := parseEnglishMonth(match[1]); ok {
			return resolveMonthDayReset(now, month, match[2], match[3], match[4]), true
		}
	}
	if match := videoResetDayMonthPattern.FindStringSubmatch(text); match != nil {
		if month, ok := parseEnglishMonth(match[2]); ok {
			return resolveMonthDayReset(now, month, match[1], match[3], match[4]), true
		}
	}
	if match := videoResetViDayMonthPattern.FindStringSubmatch(text); match != nil {
		if month, err := strconv.Atoi(match[2]); err == nil && month >= 1 && month <= 12 {
			return resolveMonthDayReset(now, time.Month(month), match[1], match[3], match[4]), true
		}
	}
	if match := videoResetViTimeDayPattern.FindStringSubmatch(text); match != nil {
		if month, err := strconv.Atoi(match[4]); err == nil && month >= 1 && month <= 12 {
			return resolveMonthDayReset(now, time.Month(month), match[3], match[1], match[2]), true
		}
	}
	if match := videoResetCJKMonthPattern.FindStringSubmatch(text); match != nil {
		if month, err := strconv.Atoi(match[1]); err == nil && month >= 1 && month <= 12 {
			meridiem := match[5]
			if meridiem == "" {
				meridiem = match[3]
			}
			return resolveMonthDayReset(now, time.Month(month), match[2], match[4], meridiem), true
		}
	}
	return time.Time{}, false
}

// parseEnglishMonth converts an English month abbreviation to time.Month.
func parseEnglishMonth(raw string) (time.Month, bool) {
	if len(raw) < 3 {
		return 0, false
	}
	switch strings.ToLower(raw[:3]) {
	case "jan":
		return time.January, true
	case "feb":
		return time.February, true
	case "mar":
		return time.March, true
	case "apr":
		return time.April, true
	case "may":
		return time.May, true
	case "jun":
		return time.June, true
	case "jul":
		return time.July, true
	case "aug":
		return time.August, true
	case "sep":
		return time.September, true
	case "oct":
		return time.October, true
	case "nov":
		return time.November, true
	case "dec":
		return time.December, true
	}
	return 0, false
}

// parseResetClock parses a 12-hour or 24-hour clock string into (hour, minute).
func parseResetClock(rawClock, meridiem string) (int, int, bool) {
	parts := strings.Split(strings.TrimSpace(rawClock), ":")
	if len(parts) != 2 {
		return 0, 0, false
	}
	hour, errH := strconv.Atoi(parts[0])
	min, errM := strconv.Atoi(parts[1])
	if errH != nil || errM != nil || min < 0 || min > 59 {
		return 0, 0, false
	}
	switch strings.ToUpper(strings.TrimSpace(meridiem)) {
	case "":
		if hour < 0 || hour > 23 {
			return 0, 0, false
		}
		return hour, min, true
	case "AM", "上午":
		if hour < 1 || hour > 12 {
			if meridiem == "上午" && hour == 0 {
				return 0, min, true
			}
			return 0, 0, false
		}
		if hour == 12 {
			hour = 0
		}
		return hour, min, true
	case "PM", "下午":
		if hour >= 1 && hour <= 11 {
			return hour + 12, min, true
		}
		if hour == 12 {
			return 12, min, true
		}
		if meridiem == "下午" && hour >= 13 && hour <= 23 {
			return hour, min, true
		}
		return 0, 0, false
	}
	return 0, 0, false
}

// resolveMonthDayReset combines month/day with clock time, handles year rollover, and returns zero if outside the valid future window.
func resolveMonthDayReset(now time.Time, month time.Month, rawDay, rawClock, meridiem string) time.Time {
	day, err := strconv.Atoi(rawDay)
	if err != nil || day < 1 || day > 31 {
		return time.Time{}
	}
	hour, min, ok := parseResetClock(rawClock, meridiem)
	if !ok {
		return time.Time{}
	}
	parsed := time.Date(now.Year(), month, day, hour, min, 0, 0, now.Location())
	if parsed.Month() != month || parsed.Day() != day {
		return time.Time{}
	}
	if !parsed.After(now) && now.Month() == time.December && month == time.January {
		next := time.Date(now.Year()+1, month, day, hour, min, 0, 0, now.Location())
		if next.Month() == month && next.Day() == day {
			parsed = next
		}
	}
	if validVideoReset(now, parsed) {
		return parsed
	}
	return time.Time{}
}

// validVideoReset reports whether candidate reset time lies within the valid future window.
func validVideoReset(now, reset time.Time) bool {
	return reset.After(now) && !reset.After(now.Add(maxVideoResetHorizon))
}

// videoQuotaErrorFromRichContent extracts quota-exhausted status and reset timestamp from video rich content, returning nil when absent or when a finished video URL is present.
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

// scanVideoQuotaRichContent recursively scans video rich content for the quota-exhausted message and [unixSeconds, nanos] reset timestamp.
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

// int64Value converts a decoded JSON numeric value to int64.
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

// videoQuotaError returns a retryable 429 protocol error for exhausted or rate-limited video quota.
func videoQuotaError(text, limitNotice string, resetAt time.Time) *ProtocolError {
	detail := strings.TrimSpace(limitNotice)
	if detail == "" {
		detail = strings.TrimSpace(text)
	}
	message := "account video generation quota exhausted or temporarily limited; retry later or switch accounts"
	if !resetAt.IsZero() {
		message = fmt.Sprintf("account video generation quota exhausted or temporarily limited; expected to reset at %s", resetAt.Local().Format(time.TimeOnly))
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

// videoPollRefusal checks an incomplete candidate during background video polling and returns an error to stop polling if the text is already a quota notice or refusal.
func videoPollRefusal(candidate []any) error {
	text, _ := stringAt(candidate, 1, 0)
	switch {
	case isVideoQuotaText(text):
		return videoQuotaError(text, "", parseVideoResetTime(time.Now(), text))
	case isVideoRefusalText(text):
		return videoRefusalError(text)
	}
	return nil
}

// videoRefusalError returns a retryable 502 protocol error when Gemini Web refuses to generate a video.
func videoRefusalError(text string) *ProtocolError {
	return &ProtocolError{
		HTTPStatus: 502,
		Code:       502,
		Message:    fmt.Sprintf("Gemini Web refused to generate video and returned no video file: %s", strings.TrimSpace(text)),
		Retryable:  true,
		Cause:      ErrUpstreamFailureText,
	}
}

// noVideoError returns a retryable 502 protocol error when video generation returns only text or empty content without a video.
func noVideoError(text string) *ProtocolError {
	message := "Gemini Web returned no generated video; please retry later"
	if text = strings.TrimSpace(text); text != "" {
		message = "Gemini Web did not generate a video and returned text instead: " + text
	}
	return &ProtocolError{HTTPStatus: 502, Code: 502, Message: message, Retryable: true, Cause: ErrUpstreamFailureText}
}
