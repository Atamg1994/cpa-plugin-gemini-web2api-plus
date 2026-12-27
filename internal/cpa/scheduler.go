package cpa

import (
	"encoding/json"
	"fmt"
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

type eligibleCandidate struct {
	idx     int
	acc     balancer.AccountStatus
	authID  string
	avoided bool
}

const schedulerLeastUsedBand = 0.05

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
	for _, cand := range req.Candidates {
		if isGeminiWebProvider(cand.Provider) || isGeminiWebCandidate(cand) {
			geminiWebCandidates = append(geminiWebCandidates, cand)
		}
	}
	if len(geminiWebCandidates) == 0 {
		return pluginapi.SchedulerPickResponse{Handled: false}, nil
	}
	if p.serviceStopped.Load() {
		if len(geminiWebCandidates) < len(req.Candidates) {
			return pluginapi.SchedulerPickResponse{Handled: false}, nil
		}
		return pluginapi.SchedulerPickResponse{
			Handled:      true,
			Reject:       true,
			RejectCode:   "service_stopped",
			RejectReason: "gemini-web2api-plus service is stopped",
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
	cleanModel = gemini.CanonicalModelID(config.MapModel(cleanModel))

	candidateByAccount := make(map[string]string, len(geminiWebCandidates))
	var poolFallbackCandidateID string
	for _, cand := range geminiWebCandidates {
		if strings.EqualFold(cand.Status, "disabled") || strings.EqualFold(cand.Status, "unavailable") {
			continue
		}
		accID := extractAccountIDFromAuth(nil, cand.Metadata, cand.Attributes)
		if accID == "" && strings.Contains(cand.ID, "@") {
			accID = strings.ToLower(strings.TrimSpace(cand.ID))
		}
		if accID != "" {
			candidateByAccount[accID] = cand.ID
		} else if poolFallbackCandidateID == "" {
			poolFallbackCandidateID = cand.ID
		}
	}

	poolStatus := rt.Pool.Status()
	now := time.Now()
	baseCtx := p.baseContext()
	appCfg := p.AppConfig()
	routingStrategy := strings.ToLower(strings.TrimSpace(appCfg.RoutingStrategy))
	concurrency := max(appCfg.PerAccountConcurrency, 1)

	// Prefer ready, allowed, non-cooling accounts supporting cleanModel with highest context window and open concurrency slots.
	accounts := poolStatus.Accounts
	eligible := make([]eligibleCandidate, 0, len(accounts))
	maxContextWindow := -1
	hasPreferredAtMaxWindow := false
	var earliestCooldown time.Time
	recordCooldown := func(until time.Time) {
		if now.Before(until) && (earliestCooldown.IsZero() || until.Before(earliestCooldown)) {
			earliestCooldown = until
		}
	}

	for idx, acc := range accounts {
		if !acc.Enabled {
			continue
		}
		authID, ok := candidateByAccount[strings.ToLower(strings.TrimSpace(acc.AccountID))]
		if !ok || authID == "" {
			continue
		}
		if !rt.Pool.AllowsAccountForModel(baseCtx, acc.AccountID, cleanModel) {
			continue
		}
		if cleanModel != "" {
			if client := rt.Pool.Client(acc.AccountID); client != nil && len(client.Models()) > 0 {
				if resolved, resolveErr := client.ResolveModel(cleanModel); resolveErr != nil || config.IsModelHidden(resolved.ID, resolved.PredefinedGem) {
					continue
				}
			}
		}
		if acc.CooldownUntil != nil && now.Before(*acc.CooldownUntil) {
			recordCooldown(*acc.CooldownUntil)
			continue
		}
		if acc.State != balancer.StateReady {
			continue
		}
		var modelCooldownUntil time.Time
		for _, mc := range acc.ModelCooldowns {
			if (strings.EqualFold(mc.Model, cleanModel) || gemini.CanonicalModelID(mc.Model) == cleanModel) && now.Before(mc.Until) {
				if mc.Until.After(modelCooldownUntil) {
					modelCooldownUntil = mc.Until
				}
			}
		}
		if !modelCooldownUntil.IsZero() {
			recordCooldown(modelCooldownUntil)
			continue
		}
		avoided := false
		if cleanModel != "" {
			for _, am := range acc.AvoidedModels {
				if strings.EqualFold(am, cleanModel) || gemini.CanonicalModelID(am) == cleanModel {
					avoided = true
					break
				}
			}
		}
		eligible = append(eligible, eligibleCandidate{idx: idx, acc: acc, authID: authID, avoided: avoided})
		if acc.ContextWindow > maxContextWindow {
			maxContextWindow = acc.ContextWindow
			hasPreferredAtMaxWindow = !avoided
		} else if acc.ContextWindow == maxContextWindow && !avoided {
			hasPreferredAtMaxWindow = true
		}
	}

	var bestAuthID string
	start := 0
	if len(accounts) > 1 && routingStrategy != balancer.FillFirst {
		start = int((p.rrCursor.Add(1) - 1) % uint64(len(accounts)))
	}

	if len(eligible) > 0 {
		windowCandidates := make([]eligibleCandidate, 0, len(eligible))
		hasSlotCandidate := false
		minPending := int(^uint(0) >> 1)
		for _, cand := range eligible {
			if cand.acc.ContextWindow != maxContextWindow {
				continue
			}
			if hasPreferredAtMaxWindow && cand.avoided {
				continue
			}
			windowCandidates = append(windowCandidates, cand)
			if cand.acc.Pending < concurrency {
				hasSlotCandidate = true
			}
			if cand.acc.Pending < minPending {
				minPending = cand.acc.Pending
			}
		}
		filtered := make([]eligibleCandidate, 0, len(windowCandidates))
		for _, cand := range windowCandidates {
			if hasSlotCandidate {
				if cand.acc.Pending >= concurrency {
					continue
				}
				if routingStrategy != balancer.FillFirst && cand.acc.Pending > minPending {
					continue
				}
			} else if cand.acc.Pending > minPending {
				continue
			}
			filtered = append(filtered, cand)
		}
		if routingStrategy == balancer.LeastUsed && len(filtered) > 1 {
			bestAuthID = pickLeastUsedAuthID(filtered, len(accounts), start, now)
		} else if routingStrategy == balancer.FillFirst {
			for _, cand := range filtered {
				bestAuthID = cand.authID
				break
			}
		} else {
			byIdx := make(map[int]string, len(filtered))
			for _, cand := range filtered {
				byIdx[cand.idx] = cand.authID
			}
			for offset := 0; offset < len(accounts); offset++ {
				if authID, ok := byIdx[(start+offset)%len(accounts)]; ok {
					bestAuthID = authID
					break
				}
			}
		}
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

	// Check if all accounts for this model are cooling down
	retryAt := rt.Pool.RetryAfter(baseCtx, cleanModel)
	if retryAt.IsZero() {
		retryAt = earliestCooldown
	}
	if !retryAt.IsZero() && now.Before(retryAt) {
		return pluginapi.SchedulerPickResponse{
			Handled:      true,
			Reject:       true,
			RejectCode:   "rate_limit_exceeded",
			RejectReason: fmt.Sprintf("all Gemini Web accounts for model %s are cooling down until %s", cleanModel, retryAt.Format(time.RFC3339)),
		}, nil
	}

	return pluginapi.SchedulerPickResponse{
		Handled:         true,
		DelegateBuiltin: pluginapi.SchedulerBuiltinRoundRobin,
	}, nil
}

func pickLeastUsedAuthID(candidates []eligibleCandidate, total int, start int, now time.Time) string {
	type scored struct {
		cand     eligibleCandidate
		cur      float64
		hasCur   bool
		week     float64
		hasWeek  bool
		effCur   float64
		baseWeek float64
	}
	items := make([]scored, len(candidates))
	var curSum, weekSum float64
	var curCount, weekCount int
	for i, cand := range candidates {
		item := scored{cand: cand}
		if cand.acc.Usage != nil {
			item.cur, item.hasCur = schedulerWindowRatio(cand.acc.Usage.Current, now)
			item.week, item.hasWeek = schedulerWindowRatio(cand.acc.Usage.Weekly, now)
			if item.hasCur {
				curSum += item.cur
				curCount++
			}
			if item.hasWeek {
				weekSum += item.week
				weekCount++
			}
		}
		items[i] = item
	}
	avgCur, avgWeek := 0.0, 0.0
	if curCount > 0 {
		avgCur = curSum / float64(curCount)
	}
	if weekCount > 0 {
		avgWeek = weekSum / float64(weekCount)
	}
	minEffCur := 0.0
	for i := range items {
		items[i].effCur = avgCur
		if items[i].hasCur {
			items[i].effCur = items[i].cur
		}
		items[i].baseWeek = avgWeek
		if items[i].hasWeek {
			items[i].baseWeek = items[i].week
		}
		if i == 0 || items[i].effCur < minEffCur {
			minEffCur = items[i].effCur
		}
	}
	inCurBand := make([]bool, len(items))
	minWeek := 0.0
	firstWeek := true
	for i := range items {
		if items[i].effCur <= minEffCur+schedulerLeastUsedBand {
			inCurBand[i] = true
			if firstWeek || items[i].baseWeek < minWeek {
				minWeek = items[i].baseWeek
				firstWeek = false
			}
		}
	}
	finalists := make(map[int]string, len(items))
	for i := range items {
		if inCurBand[i] && items[i].baseWeek <= minWeek+schedulerLeastUsedBand {
			finalists[items[i].cand.idx] = items[i].cand.authID
		}
	}
	for offset := 0; offset < total; offset++ {
		if authID, ok := finalists[(start+offset)%total]; ok {
			return authID
		}
	}
	return candidates[0].authID
}

func schedulerWindowRatio(window *gemini.UsageWindow, now time.Time) (float64, bool) {
	if window == nil {
		return 0, false
	}
	if !window.ResetAt.IsZero() && !window.ResetAt.After(now) {
		return 0, true
	}
	return max(window.UsedRatio, 0), true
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
	return strings.HasPrefix(idLower, "gemini-web2api-plus") || strings.HasPrefix(idLower, "gemini-web-plus-")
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
	if matched == nil && len(poolStatus.Accounts) > 0 {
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
