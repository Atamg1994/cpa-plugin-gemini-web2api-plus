package gemini

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrImageQuota indicates the account's image generation quota is exhausted or temporarily limited.
var ErrImageQuota = errors.New("account image generation quota exhausted or temporarily limited")

// ImageQuotaError carries the quota reset time from the upstream refusal notice; a zero ResetAt falls back to the default model cooldown duration.
type ImageQuotaError struct {
	ResetAt time.Time
}

// Error returns the image quota error description.
func (e *ImageQuotaError) Error() string {
	return ErrImageQuota.Error()
}

// Is matches ImageQuotaError to ErrImageQuota.
func (e *ImageQuotaError) Is(target error) bool {
	return target == ErrImageQuota
}

// ImageQuotaReset returns the image quota reset time carried by err, or zero if none.
func ImageQuotaReset(err error) time.Time {
	var quotaErr *ImageQuotaError
	if errors.As(err, &quotaErr) {
		return quotaErr.ResetAt
	}
	return time.Time{}
}

// imageQuotaPhrases lists characteristic text-reply phrases returned by Gemini Web when image quota is exhausted or rate-limited (matched in lowercase with straight apostrophes).
var imageQuotaPhrases = []string{
	"create more images as soon as your limit resets",
	"generate more images as soon as your limit resets",
	"limit resets",
	"reached your limit",
	"image limit",
	"image generation limit",
	"out of image",
	"usage limit",
	"a lot of requests",
	"too many requests",
	"try again in",
	"达到生图上限",
	"達到生圖上限",
	"图片生成上限",
	"圖片生成上限",
	"达到使用上限",
	"達到使用上限",
	"额度重置",
	"額度重置",
	"达到容量上限",
	"已達容量上限",
}

// imageRefusalPhrases lists refusal phrases returned by Gemini Web when declining image generation without a canned failure reply (matched in lowercase with straight apostrophes).
var imageRefusalPhrases = []string{
	"can't generate",
	"cannot generate",
	"can't create",
	"cannot create",
	"unable to generate",
	"unable to create",
	"can't help with",
	"cannot help with",
	"couldn't generate",
	"unable to fulfill",
	"无法生成图片",
	"無法生成圖片",
	"无法为你生成",
	"無法為你生成",
	"不能生成图片",
	"不能生成圖片",
}

// isImageQuotaText reports whether a text reply to an image request indicates quota exhaustion or rate limiting.
func isImageQuotaText(text string) bool {
	lower := strings.ToLower(normalizeFailureText(text))
	for _, phrase := range imageQuotaPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// isImageRefusalText reports whether a text reply to an image request is an image generation refusal.
func isImageRefusalText(text string) bool {
	lower := strings.ToLower(normalizeFailureText(text))
	for _, phrase := range imageRefusalPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// imageQuotaError returns a retryable 429 protocol error for exhausted or rate-limited image generation quota.
func imageQuotaError(text, limitNotice string, resetAt time.Time) *ProtocolError {
	detail := strings.TrimSpace(limitNotice)
	if detail == "" {
		detail = strings.TrimSpace(text)
	}
	message := "account image generation quota exhausted or temporarily limited; retry later or switch accounts"
	if !resetAt.IsZero() {
		message = fmt.Sprintf("account image generation quota exhausted or temporarily limited; expected to reset at %s", resetAt.Local().Format(time.TimeOnly))
	}
	if detail != "" {
		message += ": " + detail
	}
	return &ProtocolError{
		HTTPStatus: 429,
		Code:       429,
		Message:    message,
		Retryable:  true,
		Cause:      &ImageQuotaError{ResetAt: resetAt},
	}
}

// imageRefusalError returns a retryable 502 protocol error when Gemini Web refuses to generate an image, preserving upstream text without cooling down the account.
func imageRefusalError(text string) *ProtocolError {
	message := "Gemini Web returned no generated image; please retry later"
	if trimmed := strings.TrimSpace(text); trimmed != "" {
		message = "Gemini Web refused to generate image: " + trimmed
	}
	return &ProtocolError{
		HTTPStatus: 502,
		Code:       502,
		Message:    message,
		Retryable:  true,
		Cause:      ErrUpstreamFailureText,
	}
}
