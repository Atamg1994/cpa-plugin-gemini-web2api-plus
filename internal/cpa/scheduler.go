package cpa

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginabi"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginapi"
)

type rpcRequestCompletion struct {
	pluginapi.RequestCompletion
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

type rpcQuotaFetchRequest struct {
	pluginapi.QuotaFetchRequest
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

type rpcQuotaResetRequest struct {
	pluginapi.QuotaResetRequest
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

func (p *Plugin) handleSchedulerPick(raw []byte) (any, error) {
	var req pluginapi.SchedulerPickRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("decode scheduler.pick request: %w", err)
	}
	if len(req.Candidates) == 0 {
		return pluginapi.SchedulerPickResponse{Handled: false}, nil
	}

	// Only handle scheduling when candidates belong to gemini-web2api-plus.
	geminiWebCandidates := make([]pluginapi.SchedulerAuthCandidate, 0, len(req.Candidates))
	allGeminiAuthIDs := make([]string, 0, len(req.Candidates))
	seenAuthIDs := make(map[string]struct{}, len(req.Candidates))
	for _, cand := range req.Candidates {
		if isGeminiWebProvider(cand.Provider) || isGeminiWebCandidate(cand) {
			geminiWebCandidates = append(geminiWebCandidates, cand)
			if id := strings.TrimSpace(cand.ID); id != "" {
				if _, dup := seenAuthIDs[id]; !dup {
					seenAuthIDs[id] = struct{}{}
					allGeminiAuthIDs = append(allGeminiAuthIDs, id)
				}
			}
		}
	}
	if len(geminiWebCandidates) == 0 {
		return pluginapi.SchedulerPickResponse{Handled: false}, nil
	}
	hasOtherProvider := len(geminiWebCandidates) < len(req.Candidates) || slices.ContainsFunc(req.Providers, func(provider string) bool {
		provider = strings.TrimSpace(provider)
		return provider != "" && !isGeminiWebProvider(provider)
	})
	if p.serviceStopped.Load() {
		if hasOtherProvider {
			return pluginapi.SchedulerPickResponse{
				Handled:           false,
				ExcludeCandidates: allGeminiAuthIDs,
			}, nil
		}
		return pluginapi.SchedulerPickResponse{
			Handled:          true,
			Reject:           true,
			RejectCode:       "service_stopped",
			RejectHTTPStatus: http.StatusServiceUnavailable,
			RejectReason:     "gemini-web2api-plus service is stopped",
		}, nil
	}

	rt, err := p.Runtime()
	if err != nil {
		return pluginapi.SchedulerPickResponse{
			Handled:         true,
			DelegateBuiltin: pluginapi.SchedulerBuiltinRoundRobin,
		}, nil
	}

	cleanModel := StripModelPrefix(req.Model, p.Config().ModelPrefix)
	cleanModel = strings.TrimPrefix(cleanModel, "models/")
	cleanModel = gemini.CanonicalModelID(config.MapModel(cleanModel))

	candidateByAccount := make(map[string]string, len(geminiWebCandidates))
	accountByAuthID := make(map[string]string, len(geminiWebCandidates))
	ineligibleAuthIDs := make(map[string]struct{})
	candidateIDs := make(map[string]struct{}, len(geminiWebCandidates))
	var poolFallbackCandidateID string
	for _, cand := range geminiWebCandidates {
		candID := strings.TrimSpace(cand.ID)
		if strings.EqualFold(cand.Status, "disabled") || strings.EqualFold(cand.Status, "unavailable") {
			if candID != "" {
				ineligibleAuthIDs[candID] = struct{}{}
			}
			continue
		}
		accID := strings.ToLower(strings.TrimSpace(extractAccountIDFromAuth(nil, cand.Metadata, cand.Attributes)))
		if accID == "" && strings.Contains(candID, "@") {
			accID = strings.ToLower(candID)
		}
		if accID != "" {
			if candID != "" {
				candidateByAccount[accID] = candID
				accountByAuthID[candID] = accID
			}
			candidateIDs[accID] = struct{}{}
		} else if poolFallbackCandidateID == "" {
			poolFallbackCandidateID = candID
		}
	}

	now := time.Now()
	baseCtx := p.baseContext()
	hostDispatched := false
	if req.Options.Metadata != nil {
		if selID, ok := req.Options.Metadata[pluginapi.SelectionIDMetadataKey].(string); ok && strings.TrimSpace(selID) != "" {
			hostDispatched = true
		}
	}

	// When dispatched natively by the CPA host (carrying selection_id), filter unavailable/cooling
	// accounts via ExcludeCandidates and return Handled: false so host priority + SessionAffinitySelector
	// can preserve session_id / prompt_cache_key pinning.
	if hostDispatched && len(candidateIDs) > 0 {
		cls := rt.Pool.ClassifyCandidates(baseCtx, cleanModel, candidateIDs)
		blockedAuthIDs := make([]string, 0, len(ineligibleAuthIDs)+len(cls.Blocked))
		for _, candID := range allGeminiAuthIDs {
			if _, bad := ineligibleAuthIDs[candID]; bad {
				blockedAuthIDs = append(blockedAuthIDs, candID)
				continue
			}
			if accID, ok := accountByAuthID[candID]; ok {
				if _, blocked := cls.Blocked[accID]; blocked {
					blockedAuthIDs = append(blockedAuthIDs, candID)
				}
			}
		}
		eligibleCount := 0
		for _, candID := range allGeminiAuthIDs {
			if _, bad := ineligibleAuthIDs[candID]; bad {
				continue
			}
			if accID, ok := accountByAuthID[candID]; ok {
				if _, blocked := cls.Blocked[accID]; !blocked {
					eligibleCount++
				}
			}
		}
		if len(cls.Eligible) > 0 || (eligibleCount > 0 && cls.EarliestCooldown.IsZero()) {
			return pluginapi.SchedulerPickResponse{
				Handled:           false,
				ExcludeCandidates: blockedAuthIDs,
			}, nil
		}
		retryAt := rt.Pool.RetryAfter(baseCtx, cleanModel)
		if retryAt.IsZero() {
			retryAt = cls.EarliestCooldown
		}
		if !retryAt.IsZero() && now.Before(retryAt) {
			if hasOtherProvider {
				return pluginapi.SchedulerPickResponse{
					Handled:           false,
					ExcludeCandidates: allGeminiAuthIDs,
				}, nil
			}
			retryAfterSec := max(1, int(math.Ceil(time.Until(retryAt).Seconds())))
			return pluginapi.SchedulerPickResponse{
				Handled:                 true,
				Reject:                  true,
				RejectCode:              "rate_limit_exceeded",
				RejectHTTPStatus:        http.StatusTooManyRequests,
				RejectRetryAfterSeconds: retryAfterSec,
				RejectReason:            fmt.Sprintf("all Gemini Web accounts for model %s are cooling down until %s", cleanModel, retryAt.Format(time.RFC3339)),
			}, nil
		}
		if len(blockedAuthIDs) > 0 && len(blockedAuthIDs) < len(allGeminiAuthIDs) {
			return pluginapi.SchedulerPickResponse{
				Handled:           false,
				ExcludeCandidates: blockedAuthIDs,
			}, nil
		}
		if hasOtherProvider {
			return pluginapi.SchedulerPickResponse{
				Handled:           false,
				ExcludeCandidates: allGeminiAuthIDs,
			}, nil
		}
	}

	sessionAffinityKey := extractSchedulerSessionKey(req.Options)
	pickedAccountID, earliestCooldown := rt.Pool.PickCandidateForSession(baseCtx, sessionAffinityKey, cleanModel, candidateIDs)
	bestAuthID := ""
	if pickedAccountID != "" {
		bestAuthID = candidateByAccount[strings.ToLower(strings.TrimSpace(pickedAccountID))]
	}

	if bestAuthID != "" {
		return pluginapi.SchedulerPickResponse{
			Handled: true,
			AuthID:  bestAuthID,
		}, nil
	}

	if poolFallbackCandidateID != "" {
		return pluginapi.SchedulerPickResponse{
			Handled: true,
			AuthID:  poolFallbackCandidateID,
		}, nil
	}

	// Check if all accounts for this model are cooling down.
	retryAt := rt.Pool.RetryAfter(baseCtx, cleanModel)
	if retryAt.IsZero() {
		retryAt = earliestCooldown
	}
	if !retryAt.IsZero() && now.Before(retryAt) {
		if hasOtherProvider {
			return pluginapi.SchedulerPickResponse{
				Handled:           false,
				ExcludeCandidates: allGeminiAuthIDs,
			}, nil
		}
		retryAfterSec := max(1, int(math.Ceil(time.Until(retryAt).Seconds())))
		return pluginapi.SchedulerPickResponse{
			Handled:                 true,
			Reject:                  true,
			RejectCode:              "rate_limit_exceeded",
			RejectHTTPStatus:        http.StatusTooManyRequests,
			RejectRetryAfterSeconds: retryAfterSec,
			RejectReason:            fmt.Sprintf("all Gemini Web accounts for model %s are cooling down until %s", cleanModel, retryAt.Format(time.RFC3339)),
		}, nil
	}

	return pluginapi.SchedulerPickResponse{
		Handled:         true,
		DelegateBuiltin: pluginapi.SchedulerBuiltinRoundRobin,
	}, nil
}

// extractSchedulerSessionKey extracts a session affinity key from scheduler.pick headers or metadata
// so non-host-dispatched requests can reuse the same account.
func extractSchedulerSessionKey(opts pluginapi.SchedulerOptions) string {
	for _, key := range []string{"session_id", "prompt_cache_key", "conversation_id"} {
		if opts.Metadata != nil {
			if raw, ok := opts.Metadata[key].(string); ok {
				if trimmed := strings.TrimSpace(raw); trimmed != "" {
					return "sched_" + trimmed
				}
			}
		}
	}
	for _, headerName := range []string{"Session_id", "session_id", "X-Session-Id", "X-Conversation-ID"} {
		for k, vals := range opts.Headers {
			if strings.EqualFold(k, headerName) {
				for _, v := range vals {
					if trimmed := strings.TrimSpace(v); trimmed != "" {
						return "sched_" + trimmed
					}
				}
			}
		}
	}
	return ""
}

func isGeminiWebCandidate(cand pluginapi.SchedulerAuthCandidate) bool {
	if cand.Attributes != nil && isGeminiWebProvider(cand.Attributes["provider"]) {
		return true
	}
	if cand.Metadata != nil {
		if p, ok := cand.Metadata["provider"].(string); ok && isGeminiWebProvider(p) {
			return true
		}
		if t, ok := cand.Metadata["type"].(string); ok && isGeminiWebProvider(t) {
			return true
		}
	}
	idLower := strings.ToLower(strings.TrimSpace(cand.ID))
	return strings.HasPrefix(idLower, "gemini-web2api") || strings.HasPrefix(idLower, "gemini-web-plus-") || strings.HasPrefix(idLower, "gemini-web-")
}

func (p *Plugin) handleRequestComplete(raw []byte) (any, error) {
	var req rpcRequestCompletion
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

func (p *Plugin) handleQuotaIdentifier() (any, error) {
	return rpcIdentifierResponse{
		Identifier:          ProviderID,
		Identifiers:         []string{"gemini-web2api-plus", "gemini-web-plus", "geminiweb2api-plus"},
		CredentialProviders: []string{"gemini-web2api-plus", "gemini-web-plus", "geminiweb2api-plus"},
	}, nil
}

func (p *Plugin) handleQuotaDescribe() (any, error) {
	return pluginapi.QuotaDescribeResponse{
		SupportedProviders: []string{"gemini-web2api-plus", "gemini-web-plus", "geminiweb2api-plus"},
		DisplayName:        "Google Gemini Web Plus",
		SupportsReset:      true,
	}, nil
}

func (p *Plugin) handleQuotaFetch(raw []byte) (any, error) {
	var req rpcQuotaFetchRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	rt, err := p.Runtime()
	if err != nil {
		return nil, err
	}

	accID := extractAccountIDFromAuth(req.StorageJSON, req.Metadata, req.Attributes)
	poolStatus := rt.Pool.Status()
	var matched *balancer.AccountStatus
	for i := range poolStatus.Accounts {
		if accID != "" && strings.EqualFold(poolStatus.Accounts[i].AccountID, accID) {
			matched = &poolStatus.Accounts[i]
			break
		}
	}
	if matched != nil && matched.State == balancer.StateInitializing {
		rt.Accounts.WaitFirstInit(p.baseContext(), matched.AccountID)
		poolStatus = rt.Pool.Status()
		for i := range poolStatus.Accounts {
			if strings.EqualFold(poolStatus.Accounts[i].AccountID, matched.AccountID) {
				matched = &poolStatus.Accounts[i]
				break
			}
		}
	}
	if matched == nil && accID == "" && len(poolStatus.Accounts) > 0 {
		matched = &poolStatus.Accounts[0]
	}

	tierName := "Free"
	if req.Attributes != nil && strings.TrimSpace(req.Attributes["tier"]) != "" {
		tierName = formatTierDisplay(req.Attributes["tier"])
	} else if req.Metadata != nil {
		if t, ok := req.Metadata["tier"].(string); ok && strings.TrimSpace(t) != "" {
			tierName = formatTierDisplay(t)
		}
	}
	remaining := 1.0
	resetTime := ""
	desc := "Ready"
	if matched == nil && accID != "" {
		desc = fmt.Sprintf("Account %s not loaded", accID)
	}
	modelsCount := 0.0
	buckets := make([]pluginapi.QuotaBucket, 0, 2)

	if matched != nil {
		if matched.Tier != "" {
			tierName = formatTierDisplay(matched.Tier)
		}
		modelsCount = float64(len(matched.Models))
		desc = fmt.Sprintf("State: %s", matched.State)
		if matched.Usage != nil {
			if matched.Usage.Current != nil {
				rem := 1.0 - matched.Usage.Current.UsedRatio
				if rem < 0 {
					rem = 0
				}
				var rTime string
				if !matched.Usage.Current.ResetAt.IsZero() {
					rTime = matched.Usage.Current.ResetAt.Format(time.RFC3339)
				}
				buckets = append(buckets, pluginapi.QuotaBucket{
					Window:            "current",
					RemainingFraction: rem,
					ResetTime:         rTime,
					Description:       fmt.Sprintf("Current window used %.1f%%", matched.Usage.Current.UsedRatio*100),
				})
			}
			if matched.Usage.Weekly != nil {
				rem := 1.0 - matched.Usage.Weekly.UsedRatio
				if rem < 0 {
					rem = 0
				}
				var rTime string
				if !matched.Usage.Weekly.ResetAt.IsZero() {
					rTime = matched.Usage.Weekly.ResetAt.Format(time.RFC3339)
				}
				buckets = append(buckets, pluginapi.QuotaBucket{
					Window:            "weekly",
					RemainingFraction: rem,
					ResetTime:         rTime,
					Description:       fmt.Sprintf("Weekly window used %.1f%%", matched.Usage.Weekly.UsedRatio*100),
				})
			}
		}
		if matched.State == balancer.StateCooldown || len(matched.ModelCooldowns) > 0 {
			remaining = 0.0
			if matched.CooldownUntil != nil && !matched.CooldownUntil.IsZero() {
				resetTime = matched.CooldownUntil.Format(time.RFC3339)
			}
			if matched.CooldownReason != "" {
				desc = matched.CooldownReason
			}
		} else if matched.State == balancer.StateAuthRequired || !matched.Enabled {
			remaining = 0.0
			if matched.LastError != "" {
				desc = matched.LastError
			}
		}
	}

	if len(buckets) == 0 {
		buckets = append(buckets, pluginapi.QuotaBucket{
			Window:            "current",
			RemainingFraction: remaining,
			ResetTime:         resetTime,
			Description:       desc,
		})
	}

	return pluginapi.QuotaFetchResponse{
		Subscription: &pluginapi.QuotaSubscription{
			Plan:     "Google Gemini Web",
			TierName: tierName,
			TierID:   strings.ToLower(tierName),
		},
		Summary: []pluginapi.QuotaMetric{
			{Key: "accounts", Label: "Total Accounts", Value: float64(poolStatus.Total), Format: "number"},
			{Key: "models", Label: "Available Models", Value: modelsCount, Format: "number"},
		},
		Groups: []pluginapi.QuotaGroup{
			{
				DisplayName: "Gemini Web Quota",
				Buckets:     buckets,
			},
		},
	}, nil
}

func (p *Plugin) handleQuotaReset(raw []byte) (any, error) {
	var req rpcQuotaResetRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	rt, err := p.Runtime()
	if err != nil {
		return nil, err
	}

	accID := extractAccountIDFromAuth(req.StorageJSON, req.Metadata, req.Attributes)
	if accID != "" {
		if err := rt.Pool.ClearCooldown(accID, ""); err != nil {
			return pluginapi.QuotaResetResponse{
				Success: false,
				Message: err.Error(),
			}, nil
		}
		if st := findPoolAccountStatus(rt, accID); st != nil {
			for _, mc := range st.ModelCooldowns {
				_ = rt.Pool.ClearCooldown(accID, mc.Model)
			}
		}
		p.notifyHostCooldownReset(req.HostCallbackID, req.AuthID, accID, "")
		return pluginapi.QuotaResetResponse{
			Success: true,
			Message: "Cleared Gemini Web cooldowns for account " + accID,
		}, nil
	}

	for _, st := range rt.Pool.Status().Accounts {
		_ = rt.Pool.ClearCooldown(st.AccountID, "")
		for _, mc := range st.ModelCooldowns {
			_ = rt.Pool.ClearCooldown(st.AccountID, mc.Model)
		}
		p.notifyHostCooldownReset(req.HostCallbackID, "", st.AccountID, "")
	}
	return pluginapi.QuotaResetResponse{
		Success: true,
		Message: "Cleared Gemini Web cooldowns for all accounts",
	}, nil
}

func (p *Plugin) notifyHostCooldownReset(callbackID, authID, accountID, model string) {
	cleanAcc := strings.ToLower(strings.TrimSpace(accountID))
	if authID == "" && cleanAcc != "" {
		authID = fmt.Sprintf("gemini-web2api-plus-%s.json", sanitizeFileComponent(cleanAcc))
	}
	req := map[string]any{
		"host_callback_id": strings.TrimSpace(callbackID),
		"provider":         ProviderID,
		"auth_id":          authID,
		"account_id":       cleanAcc,
	}
	if m := strings.TrimSpace(model); m != "" && m != "*" {
		req["model"] = m
	}
	_, _ = p.callHost(pluginabi.MethodHostRoutingResetCooldown, req)
}
