package gemini

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"
)

const usageRPC = "jSf9Qc"

// ErrUsageUnavailable indicates the account is signed in, but the Gemini Web usage endpoint returns no usage data for it (e.g., Google Workspace accounts).
var ErrUsageUnavailable = errors.New("Gemini Web does not provide usage data for this account")

var errUsageEmpty = errors.New("Gemini Web usage response is empty")

// AccountTier holds the account tier derived from otAQ7b payload[16] and payload[17].
type AccountTier struct {
	Tier           string
	TierCode       int
	EnterpriseTier int
}

// parseAccountTier derives the account tier and enterprise tier from otAQ7b payload[16] and payload[17].
func parseAccountTier(payload []any) AccountTier {
	if len(payload) <= 16 {
		return AccountTier{}
	}
	attrs, _ := arrayAt(payload, 16)
	caps, _ := arrayAt(payload, 17)
	has := func(values []any, target int) bool {
		for _, item := range values {
			if value, ok := item.(float64); ok && int(value) == target {
				return true
			}
		}
		return false
	}
	code := 1
	switch {
	case has(attrs, 16) || has(caps, 106):
		code = 3
	case has(caps, 198):
		code = 6
	case has(attrs, 8) || (has(caps, 19) && !has(caps, 106)):
		code = 2
	case has(caps, 115):
		code = 4
	}
	enterprise := 0
	switch {
	case has(attrs, 21):
		enterprise = 1
	case has(attrs, 22):
		enterprise = 2
	}
	tier := usageTier(code)
	if enterprise != 0 && code == 1 {
		tier = "pro"
	}
	return AccountTier{Tier: tier, TierCode: code, EnterpriseTier: enterprise}
}

// buildAccountModelHeader constructs the model extension header protobuf for generation sessions, placing enterprise tier in slot 12 for non-Ultra enterprise accounts and account tier in slot 11 otherwise.
func buildAccountModelHeader(features []int, model Model, language string, chatMode any, tier int, enterpriseTier int, thinkingLevel ThinkingLevel, clientID string, buildLabel string, timing []any) []byte {
	return buildAccountModelHeaderWithSource(requestSourceBardWeb, features, model, language, chatMode, tier, enterpriseTier, thinkingLevel, clientID, buildLabel, timing)
}

func buildAccountModelHeaderWithSource(requestSource int, features []int, model Model, language string, chatMode any, tier int, enterpriseTier int, thinkingLevel ThinkingLevel, clientID string, buildLabel string, timing []any) []byte {
	if requestSource <= 0 {
		requestSource = requestSourceBardWeb
	}
	var tierSlot, enterpriseSlot, levelSlot any
	if enterpriseTier != 0 && tier != 3 && tier != 6 {
		enterpriseSlot = enterpriseTier
	} else {
		tierSlot = tier
	}
	if thinkingLevel != 0 {
		levelSlot = int(thinkingLevel)
	}
	return encodeJSPB(withVariantsAndTimezone([]any{
		requestSource, nil, nil, nil, model.Hash, nil, language, chatMode,
		features, nil, nil, tierSlot, enterpriseSlot, nil, model.Mode, levelSlot, clientID,
		[]string{buildLabel}, nil, timing,
	}, model.Variant, model.routingVariant(thinkingLevel)))
}

// Tier returns the current account's plan name, preferring the usage endpoint and falling back to otAQ7b; empty for guest sessions.
func (c *Client) Tier() string {
	if c.guest {
		return ""
	}
	if usage := c.usage.Load(); usage != nil && usage.Tier != "" {
		return usage.Tier
	}
	if bootstrap, err := c.bootstrapSnapshot(); err == nil {
		return bootstrap.AccountTier.Tier
	}
	return ""
}

// tierFor returns the account's plan name using the provided bootstrap snapshot; empty for guest sessions.
func (c *Client) tierFor(bootstrap Bootstrap) string {
	if c.guest {
		return ""
	}
	if usage := c.usage.Load(); usage != nil && usage.Tier != "" {
		return usage.Tier
	}
	return bootstrap.AccountTier.Tier
}

// headerTier returns the account tier code and enterprise tier code for generation request model headers using the provided bootstrap snapshot.
func (c *Client) headerTier(bootstrap Bootstrap) (int, int) {
	if c.guest {
		return 1, 0
	}
	tier := bootstrap.AccountTier.TierCode
	if usage := c.usage.Load(); usage != nil {
		tier = usage.TierCode
	}
	return tier, bootstrap.AccountTier.EnterpriseTier
}

// UsageWindow represents a usage window reported by Gemini Web.
type UsageWindow struct {
	UsedRatio float64   `json:"used_ratio"`
	ResetAt   time.Time `json:"reset_at"`
	// Remaining is the remaining credits/points for this window reported by Gemini Web.
	Remaining *float64 `json:"remaining,omitempty"`
}

// UsageInfo holds the Gemini Web usage details for a single account.
type UsageInfo struct {
	Tier                string       `json:"tier"`
	TierCode            int          `json:"tier_code"`
	Current             *UsageWindow `json:"current,omitempty"`
	Weekly              *UsageWindow `json:"weekly,omitempty"`
	RemainingCredits    *float64     `json:"remaining_credits,omitempty"`
	UseOverageAICredits bool         `json:"use_overage_ai_credits"`
	FetchedAt           time.Time    `json:"fetched_at"`
}

// FetchUsage fetches the current account's usage from Gemini Web.
func (c *Client) FetchUsage(ctx context.Context) (UsageInfo, error) {
	usage, err := c.fetchUsage(ctx, true)
	if err != nil {
		if errors.Is(err, ErrUsageUnavailable) {
			c.usage.Store(nil)
		}
		return UsageInfo{}, err
	}
	c.usage.Store(&usage)
	return usage, nil
}

func (c *Client) fetchUsage(ctx context.Context, allowRefresh bool) (UsageInfo, error) {
	version := c.cookieVersion.Load()
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return UsageInfo{}, err
	}
	body, err := c.postBatch(ctx, bootstrap, batchRequest{rpcID: usageRPC, payload: "[]", sourcePath: "/usage", language: bootstrap.Language, extension: "[0]"})
	renew := false
	switch {
	case err != nil:
		renew = renewable(err)
	case bytes.Contains(body, []byte("accounts.google.com")):
		err, renew = retryableProtocolError(ErrSignedOut.Error(), ErrSignedOut), true
	default:
		var usage UsageInfo
		usage, err = decodeUsageResponse(body)
		if !errors.Is(err, errUsageEmpty) {
			return usage, err
		}
		if _, err = c.fetchPreferences(ctx, bootstrap); err == nil {
			return UsageInfo{}, ErrUsageUnavailable
		}
		renew = renewable(err)
	}
	if !renew || !allowRefresh || c.refresh == nil {
		return UsageInfo{}, err
	}
	if err := c.refreshCookies(ctx, version); err != nil {
		return UsageInfo{}, err
	}
	if err := c.init(ctx, false); err != nil {
		return UsageInfo{}, err
	}
	return c.fetchUsage(ctx, false)
}

// decodeUsageResponse parses the usage RPC response body, returning errUsageEmpty when no usage payload is present.
func decodeUsageResponse(body []byte) (UsageInfo, error) {
	payload, err := rpcPayload(bytes.NewReader(body), usageRPC, func(record []any) error {
		if code, ok := intAt(record, 5, 0); ok && code != 7 {
			return rpcStatusError("reading usage", record)
		}
		return errUsageEmpty
	})
	if err != nil {
		return UsageInfo{}, err
	}
	return parseUsageInfo(payload)
}

func parseUsageInfo(payload []any) (UsageInfo, error) {
	tierCode, ok := intAt(payload, 0)
	if !ok {
		return UsageInfo{}, fmt.Errorf("Gemini Web usage data missing tier")
	}
	var rows []any
	if len(payload) > 1 && payload[1] != nil {
		rows, ok = arrayAt(payload, 1)
		if !ok {
			return UsageInfo{}, fmt.Errorf("Gemini Web usage data missing usage windows")
		}
	}
	usage := UsageInfo{Tier: usageTier(tierCode), TierCode: tierCode, FetchedAt: time.Now().UTC()}
	usage.UseOverageAICredits, _ = boolAt(payload, 2)
	for _, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok {
			return UsageInfo{}, fmt.Errorf("unrecognized usage window format")
		}
		kind, ok := intAt(row, 2)
		if !ok {
			return UsageInfo{}, fmt.Errorf("usage window missing type")
		}
		switch kind {
		case 1:
			window, err := parseUsageWindow(row)
			if err != nil {
				return UsageInfo{}, err
			}
			usage.Current = window
		case 2:
			window, err := parseUsageWindow(row)
			if err != nil {
				return UsageInfo{}, err
			}
			usage.Weekly = window
		case 3:
			remaining, ok := numberAt(row, 0)
			if !ok {
				return UsageInfo{}, fmt.Errorf("Gemini Web AI credits missing remaining value")
			}
			usage.RemainingCredits = &remaining
		}
	}
	return usage, nil
}

func parseUsageWindow(row []any) (*UsageWindow, error) {
	ratio, ok := numberAt(row, 1)
	if !ok {
		return nil, fmt.Errorf("usage window missing used ratio")
	}
	resetOuter, ok := arrayAt(row, 3)
	if !ok || len(resetOuter) != 1 {
		return nil, fmt.Errorf("usage window missing reset time")
	}
	reset, ok := resetOuter[0].([]any)
	if !ok {
		return nil, fmt.Errorf("unrecognized usage reset time")
	}
	seconds, secondsOK := numberAt(reset, 0)
	nanos, nanosOK := numberAt(reset, 1)
	if !secondsOK || !nanosOK {
		return nil, fmt.Errorf("incomplete usage reset time")
	}
	window := &UsageWindow{UsedRatio: ratio, ResetAt: time.Unix(int64(seconds), int64(nanos)).UTC()}
	if remaining, ok := numberAt(row, 0); ok {
		window.Remaining = &remaining
	}
	return window, nil
}

func usageTier(code int) string {
	switch code {
	case 1:
		return "free"
	case 2:
		return "pro"
	case 3, 6:
		return "ultra"
	case 4:
		return "plus"
	default:
		return "unknown"
	}
}

// usageContextWindow returns the context window in tokens for a tier, or 0 for unknown tiers to skip local window checks.
func usageContextWindow(tier string) int {
	switch tier {
	case "free":
		return 32 * 1024
	case "plus":
		return 128 * 1024
	case "pro", "ultra":
		return 1024 * 1024
	}
	return 0
}
