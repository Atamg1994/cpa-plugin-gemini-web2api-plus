package cpa

import (
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/adapter"
	"github.com/Mag1cFall/Gemini-Web2API/internal/app"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginapi"
)

const modelCatalogCacheTTL = 5 * time.Second

type modelCatalogCache struct {
	rt         *app.PluginRuntime
	poolVer    uint64
	prefix     string
	models     []pluginapi.ModelInfo
	knownIDs   map[string]struct{}
	knownCanon map[string]struct{}
	expiresAt  time.Time
}

type rpcAuthModelRequest struct {
	pluginapi.AuthModelRequest
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

type rpcModelRouteRequest struct {
	pluginapi.ModelRouteRequest
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

func (p *Plugin) Config() PluginConfig {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.pluginCfg
}

func (p *Plugin) invalidateCatalogCache() {
	p.catalogCacheMu.Lock()
	p.catalogCache = nil
	p.catalogCacheMu.Unlock()
}

func (p *Plugin) handleModelStatic(raw []byte) (any, error) {
	var req pluginapi.StaticModelRequest
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &req)
		p.setHostModelAliases(req.Host.OAuthModelAlias)
	}
	models := p.collectCatalogModelsForAccount("")
	return pluginapi.ModelResponse{
		Provider: ProviderID,
		Models:   models,
	}, nil
}

func (p *Plugin) handleModelForAuth(raw []byte) (any, error) {
	var req rpcAuthModelRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	if len(req.Host.OAuthModelAlias) > 0 {
		p.setHostModelAliases(req.Host.OAuthModelAlias)
	}

	if !isGeminiWebProvider(req.AuthProvider) {
		var payload AuthFilePayload
		if len(req.StorageJSON) > 0 {
			_ = json.Unmarshal(req.StorageJSON, &payload)
		}
		if !isGeminiWebProvider(payload.Type) && !isGeminiWebProvider(payload.Provider) {
			return pluginapi.ModelResponse{}, nil
		}
	}

	var payload AuthFilePayload
	if len(req.StorageJSON) > 0 {
		_ = json.Unmarshal(req.StorageJSON, &payload)
	}
	accID := extractAccountIDFromAuth(req.StorageJSON, req.Metadata, req.Attributes)
	var authUpdate pluginapi.AuthData
	if state, ok := extractStorageStateFromPayload(req.StorageJSON, payload); ok {
		if rt, err := p.Runtime(); err == nil {
			if importedID, err := p.upsertAccountInRuntime(rt, accID, payload, state); err == nil && importedID != "" {
				accID = importedID
				if updated, err := p.buildAuthDataForAccountID(rt, importedID); err == nil {
					if req.AuthID != "" {
						updated.ID = req.AuthID
					}
					authUpdate = updated
				}
			}
		}
	}

	models := p.collectCatalogModelsForAccount(accID)
	return pluginapi.ModelResponse{
		Provider:   ProviderID,
		Models:     models,
		AuthUpdate: authUpdate,
	}, nil
}

func matchedGeminiWebProvider(providers []string) string {
	for _, prov := range providers {
		trimmed := strings.TrimSpace(prov)
		if isGeminiWebProvider(trimmed) {
			return trimmed
		}
	}
	return ""
}

func (p *Plugin) setHostModelAliases(hostAliases map[string][]pluginapi.ModelAlias) {
	p.hostAliasesMu.Lock()
	if len(hostAliases) == 0 {
		p.hostAliases = nil
		p.hostAliasesMu.Unlock()
		return
	}
	cloned := make(map[string][]pluginapi.ModelAlias, len(hostAliases))
	for k, v := range hostAliases {
		cloned[strings.ToLower(strings.TrimSpace(k))] = append([]pluginapi.ModelAlias(nil), v...)
	}
	p.hostAliases = cloned
	p.hostAliasesMu.Unlock()
}

func stripOptionalThinkingSuffix(model string) string {
	model = strings.TrimSpace(model)
	if idx := strings.LastIndex(model, "("); idx > 0 && strings.HasSuffix(model, ")") {
		return strings.TrimSpace(model[:idx])
	}
	return model
}

func (p *Plugin) hasHostModelAlias(requestedModel string) bool {
	requestedModel = strings.TrimSpace(requestedModel)
	if requestedModel == "" {
		return false
	}
	baseRequested := stripOptionalThinkingSuffix(requestedModel)
	p.hostAliasesMu.RLock()
	defer p.hostAliasesMu.RUnlock()
	for _, key := range []string{ProviderID, "gemini-web", "geminiweb2api", "geminiweb"} {
		for _, entry := range p.hostAliases[key] {
			alias := strings.TrimSpace(entry.Alias)
			if alias != "" && (strings.EqualFold(alias, requestedModel) || strings.EqualFold(alias, baseRequested)) {
				return true
			}
		}
	}
	return false
}

func (p *Plugin) hasExactCatalogModel(modelID string) bool {
	key := strings.ToLower(strings.TrimSpace(modelID))
	if key == "" {
		return false
	}
	_, ok := p.cachedPoolCatalog().knownIDs[key]
	return ok
}

func (p *Plugin) handleModelRoute(raw []byte) (any, error) {
	var req rpcModelRouteRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	model := strings.TrimSpace(req.RequestedModel)
	if model == "" || p.serviceStopped.Load() {
		return pluginapi.ModelRouteResponse{Handled: false}, nil
	}

	// CPA v8 rejects TargetKind=self/executor when an AuthProvider is also registered.
	// Route via TargetKind=provider when the host AuthManager already has provider credentials registered.
	targetKind := pluginapi.ModelRouteTargetSelf
	target := PluginID
	if prov := matchedGeminiWebProvider(req.AvailableProviders); prov != "" {
		if p.hasHostModelAlias(model) {
			return pluginapi.ModelRouteResponse{Handled: false}, nil
		}
		targetKind = pluginapi.ModelRouteTargetProvider
		target = prov
	}

	prefix := p.effectiveModelPrefix()

	lowerModel := strings.ToLower(model)
	for _, pfx := range []string{strings.ToLower(prefix), "gemini-web-plus/", "gemini-web2api-plus/", "web/", "gemini-web/", "gemini-web2api/"} {
		if pfx != "" && strings.HasPrefix(lowerModel, pfx) {
			clean := strings.TrimSpace(model[len(pfx):])
			if clean == "" {
				continue
			}
			targetModel := clean
			if targetKind == pluginapi.ModelRouteTargetProvider && prefix != "" {
				targetModel = prefix + clean
			}
			return pluginapi.ModelRouteResponse{
				Handled:     true,
				TargetKind:  targetKind,
				Target:      target,
				TargetModel: targetModel,
				Reason:      "routed prefixed Gemini Web model to gemini-web2api-plus",
			}, nil
		}
	}

	if boolOrDefault(p.Config().RouteUnprefixedModels, true) && p.hasReadyAccount() && p.isKnownModel(model) {
		hasBuiltinGemini := false
		for _, prov := range req.AvailableProviders {
			pLower := strings.ToLower(strings.TrimSpace(prov))
			if pLower == "gemini" || pLower == "aistudio" || pLower == "aistudio2api" || pLower == "vertex" {
				hasBuiltinGemini = true
				break
			}
		}
		clean := gemini.NormalizeModelID(StripModelPrefix(model, prefix))
		if !hasBuiltinGemini || isExplicitMappedAlias(clean) || isGeminiWebExclusiveModel(clean) {
			targetModel := model
			if targetKind == pluginapi.ModelRouteTargetProvider && clean != "" {
				prefixedClean := applyModelPrefix(clean, prefix)
				if p.hasExactCatalogModel(prefixedClean) {
					targetModel = prefixedClean
				} else if !strings.EqualFold(clean, model) && !p.hasExactCatalogModel(model) && p.hasExactCatalogModel(clean) {
					targetModel = clean
				}
			}
			return pluginapi.ModelRouteResponse{
				Handled:     true,
				TargetKind:  targetKind,
				Target:      target,
				TargetModel: targetModel,
				Reason:      "routed Gemini Web model to gemini-web2api-plus",
			}, nil
		}
	}

	return pluginapi.ModelRouteResponse{Handled: false}, nil
}

func (p *Plugin) hasReadyAccount() bool {
	if p.serviceStopped.Load() {
		return false
	}
	rt, err := p.Runtime()
	if err != nil {
		return false
	}
	return rt.Pool.Status().Ready()
}

func isExplicitMappedAlias(normalizedModel string) bool {
	if normalizedModel == "" {
		return false
	}
	mapped := config.MapModel(normalizedModel)
	return mapped != "" && !strings.EqualFold(mapped, normalizedModel)
}

func isGeminiWebExclusiveModel(normalizedModel string) bool {
	lower := strings.ToLower(strings.TrimSpace(normalizedModel))
	if lower == "" {
		return false
	}
	return strings.HasPrefix(lower, "gemini-deep-research") ||
		strings.HasPrefix(lower, "deep-research") ||
		strings.HasPrefix(lower, "nano-banana") ||
		strings.HasPrefix(lower, "gemini-gif") ||
		strings.HasPrefix(lower, "gemini-video-gif") ||
		strings.HasPrefix(lower, "gemini-canvas") ||
		strings.HasPrefix(lower, "gemini-guided-learning") ||
		strings.HasSuffix(lower, "-task") ||
		strings.HasSuffix(lower, "-local")
}

func (p *Plugin) cachedPoolCatalog() *modelCatalogCache {
	rt, err := p.Runtime()
	var poolVer uint64
	if err == nil && rt != nil && rt.Pool != nil {
		poolVer = rt.Pool.CatalogVersion()
	}
	prefix := p.Config().ModelPrefix
	now := time.Now()

	p.catalogCacheMu.RLock()
	cached := p.catalogCache
	p.catalogCacheMu.RUnlock()
	if cached != nil && cached.rt == rt && cached.poolVer == poolVer && cached.prefix == prefix && now.Before(cached.expiresAt) {
		return cached
	}

	models := p.buildCatalogModelsForAccount("")
	knownIDs := make(map[string]struct{}, len(models))
	knownCanon := make(map[string]struct{}, len(models))
	for _, m := range models {
		rawID := strings.ToLower(strings.TrimSpace(m.ID))
		if rawID != "" {
			knownIDs[rawID] = struct{}{}
		}
		id := strings.ToLower(gemini.NormalizeModelID(StripModelPrefix(m.ID, prefix)))
		if id == "" {
			continue
		}
		knownIDs[id] = struct{}{}
		knownCanon[strings.ToLower(gemini.CanonicalModelID(id))] = struct{}{}
	}
	next := &modelCatalogCache{
		rt:         rt,
		poolVer:    poolVer,
		prefix:     prefix,
		models:     models,
		knownIDs:   knownIDs,
		knownCanon: knownCanon,
		expiresAt:  now.Add(modelCatalogCacheTTL),
	}
	p.catalogCacheMu.Lock()
	p.catalogCache = next
	p.catalogCacheMu.Unlock()
	return next
}

func (p *Plugin) isKnownModel(modelID string) bool {
	clean := StripModelPrefix(modelID, p.Config().ModelPrefix)
	clean = strings.ToLower(gemini.NormalizeModelID(clean))
	if clean == "" {
		return false
	}
	mapped := strings.ToLower(gemini.CanonicalModelID(config.MapModel(clean)))
	cached := p.cachedPoolCatalog()
	if _, ok := cached.knownIDs[clean]; ok {
		return true
	}
	if _, ok := cached.knownIDs[mapped]; ok {
		return true
	}
	_, ok := cached.knownCanon[mapped]
	return ok
}

func (p *Plugin) effectiveModelPrefix() string {
	prefix := strings.TrimSpace(p.Config().ModelPrefix)
	if prefix == "" {
		return DefaultModelPrefix
	}
	return prefix
}

func applyModelPrefix(id string, prefix string) string {
	trimmed := strings.TrimSpace(id)
	prefix = strings.TrimSpace(prefix)
	if trimmed == "" || prefix == "" {
		return trimmed
	}
	if strings.HasPrefix(strings.ToLower(trimmed), strings.ToLower(prefix)) {
		return trimmed
	}
	return prefix + trimmed
}

func StripModelPrefix(model string, configuredPrefix string) string {
	trimmed := strings.TrimSpace(model)
	lower := strings.ToLower(trimmed)
	for _, pfx := range []string{strings.ToLower(strings.TrimSpace(configuredPrefix)), "gemini-web-plus/", "gemini-web2api-plus/", "web/", "gemini-web/", "gemini-web2api/"} {
		if pfx != "" && strings.HasPrefix(lower, pfx) {
			return strings.TrimSpace(trimmed[len(pfx):])
		}
	}
	return trimmed
}

func (p *Plugin) collectCatalogModelsForAccount(accountID string) []pluginapi.ModelInfo {
	if strings.TrimSpace(accountID) == "" {
		return slices.Clone(p.cachedPoolCatalog().models)
	}
	return p.buildCatalogModelsForAccount(accountID)
}

func (p *Plugin) buildCatalogModelsForAccount(accountID string) []pluginapi.ModelInfo {
	var rawModels []adapter.CatalogModel
	if rt, err := p.Runtime(); err == nil {
		if accountID != "" && accountID != gemini.GuestID {
			if st := findPoolAccountStatus(rt, accountID); st != nil && st.State == "initializing" {
				rt.Accounts.WaitFirstInit(p.baseContext(), st.AccountID)
			}
			if client := rt.Pool.Client(accountID); client != nil {
				byID := make(map[string]adapter.CatalogModel)
				for _, m := range client.Models() {
					if config.IsModelHidden(m.ID, m.PredefinedGem) {
						continue
					}
					cm := adapter.CatalogModel{
						Model:              m,
						MinInputTokenLimit: client.ContextWindow(),
						MaxInputTokenLimit: client.ContextWindow(),
						AccountCount:       1,
						Accounts:           []string{accountID},
					}
					rawModels = append(rawModels, cm)
					byID[m.ID] = cm
				}
				if len(rawModels) > 0 {
					if _, exists := byID[gemini.DefaultModelID]; !exists && !config.IsModelHidden(gemini.DefaultModelID, false) {
						if def, err := client.ResolveModel(gemini.DefaultModelID); err == nil && !config.IsModelHidden(def.ID, def.PredefinedGem) {
							rawModels = append(rawModels, adapter.CatalogModel{
								Model: gemini.Model{
									ID:             gemini.DefaultModelID,
									DisplayName:    "Default",
									Description:    "Each account's official default model",
									Capabilities:   []string{"generateContent", "streamGenerateContent"},
									ThinkingLevels: def.ThinkingLevels,
								},
								MinInputTokenLimit: client.ContextWindow(),
								MaxInputTokenLimit: client.ContextWindow(),
								AccountCount:       1,
								Accounts:           []string{accountID},
							})
						}
					}
					aliases := config.ModelAliases()
					names := make([]string, 0, len(aliases))
					for alias := range aliases {
						names = append(names, alias)
					}
					sort.Strings(names)
					for _, alias := range names {
						if _, exists := byID[alias]; exists || alias == gemini.DefaultModelID || config.IsModelHidden(alias, false) {
							continue
						}
						resolved, err := client.ResolveModel(aliases[alias])
						if err != nil || config.IsModelHidden(resolved.ID, resolved.PredefinedGem) {
							continue
						}
						target := adapter.CatalogModel{
							Model:              resolved,
							MinInputTokenLimit: client.ContextWindow(),
							MaxInputTokenLimit: client.ContextWindow(),
							AccountCount:       1,
							Accounts:           []string{accountID},
							AliasOf:            resolved.ID,
						}
						target.ID, target.Default = alias, false
						rawModels = append(rawModels, target)
					}
					renames := gemini.ModelRenames()
					olds := make([]string, 0, len(renames))
					for old := range renames {
						olds = append(olds, old)
					}
					sort.Strings(olds)
					for _, old := range olds {
						rename := renames[old]
						target, ok := byID[rename.Current]
						if _, exists := byID[old]; !ok || exists || !slices.Contains(gemini.SameModelIDs(rename.Current), old) || config.IsModelHidden(old, false) {
							continue
						}
						target.ID, target.AliasOf, target.Default = old, rename.Current, false
						rawModels = append(rawModels, target)
					}
				}
			}
		}
		if len(rawModels) == 0 {
			rawModels = adapter.Catalog(rt.Pool)
		}
	}
	if len(rawModels) == 0 {
		rawModels = defaultFallbackModels()
	}
	out := make([]pluginapi.ModelInfo, 0, len(rawModels))
	seen := make(map[string]struct{}, len(rawModels))
	addModel := func(info pluginapi.ModelInfo) {
		key := strings.ToLower(strings.TrimSpace(info.ID))
		if key == "" {
			return
		}
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		out = append(out, info)
	}

	prefix := p.effectiveModelPrefix()
	for _, cm := range rawModels {
		if cm.Hidden || config.IsModelHidden(cm.ID, cm.PredefinedGem) {
			continue
		}
		info := convertCatalogModel(cm, prefix)
		if info.ID != "" {
			addModel(info)
		}
	}
	return out
}

func convertCatalogModel(cm adapter.CatalogModel, prefix string) pluginapi.ModelInfo {
	id := strings.TrimPrefix(strings.TrimSpace(cm.ID), "models/")
	if id == "" {
		return pluginapi.ModelInfo{}
	}
	prefixedID := applyModelPrefix(id, prefix)
	displayName := strings.TrimSpace(cm.DisplayName)
	if displayName == "" {
		displayName = id
	}
	inLimit := cm.MaxInputTokenLimit
	if inLimit <= 0 {
		inLimit = 1048576
	}
	outLimit := 65536

	methods := []string{"generateContent", "streamGenerateContent", "countTokens"}
	inputModalities := []string{"text", "image", "audio", "video", "pdf"}
	outputModalities := []string{"text"}

	switch cm.Feature {
	case gemini.FeatureImage:
		outputModalities = append(outputModalities, "image")
		methods = append(methods, "predict")
	case gemini.FeatureVideo:
		outputModalities = []string{"video"}
		methods = append(methods, "predictLongRunning")
	case gemini.FeatureMusic:
		outputModalities = append(outputModalities, "audio")
	}

	var thinking *pluginapi.ThinkingSupport
	if len(cm.ThinkingLevels) > 0 {
		levels := make([]string, 0, len(cm.ThinkingLevels))
		for _, lvl := range cm.ThinkingLevels {
			levels = append(levels, lvl.String())
		}
		thinking = &pluginapi.ThinkingSupport{
			DynamicAllowed: true,
			Levels:         levels,
			Min:            128,
			Max:            32768,
			ZeroAllowed:    len(levels) > 1,
		}
	}

	return pluginapi.ModelInfo{
		ID:                         prefixedID,
		Object:                     "model",
		OwnedBy:                    ProviderID,
		Type:                       ProviderID,
		DisplayName:                displayName,
		Name:                       "models/" + prefixedID,
		Description:                cm.Description,
		InputTokenLimit:            int64(inLimit),
		OutputTokenLimit:           int64(outLimit),
		ContextLength:              int64(inLimit),
		MaxCompletionTokens:        int64(outLimit),
		SupportedGenerationMethods: methods,
		SupportedInputModalities:   inputModalities,
		SupportedOutputModalities:  outputModalities,
		Thinking:                   thinking,
		UserDefined:                true,
	}
}

func defaultFallbackModels() []adapter.CatalogModel {
	return []adapter.CatalogModel{
		{
			Model: gemini.Model{
				ID:             "gemini-3.8-flash",
				DisplayName:    "3.8 Flash",
				Description:    "Google Gemini Web 3.8 Flash fast everyday model",
				Capabilities:   []string{"generateContent", "streamGenerateContent"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingMedium, gemini.ThinkingHigh},
				Default:        true,
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:             "gemini-3.5-flash-lite",
				DisplayName:    "3.5 Flash Lite",
				Description:    "Google Gemini Web 3.5 Flash Lite lightweight model",
				Capabilities:   []string{"generateContent", "streamGenerateContent"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingMedium, gemini.ThinkingHigh},
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:             "gemini-4-carbon",
				DisplayName:    "4 Carbon",
				Description:    "Google Gemini Web 4 Carbon balanced reasoning model",
				Capabilities:   []string{"generateContent", "streamGenerateContent"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingMedium, gemini.ThinkingHigh},
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:             "gemini-4-argon",
				DisplayName:    "4 Argon",
				Description:    "Google Gemini Web 4 Argon deep reasoning model",
				Capabilities:   []string{"generateContent", "streamGenerateContent"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingHigh},
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:           "gemini-3.1-flash-image",
				DisplayName:  "Nano Banana 2",
				Description:  "Gemini Web image generation and editing",
				Capabilities: []string{"image"},
				Feature:      gemini.FeatureImage,
			},
			MinInputTokenLimit: 32768,
			MaxInputTokenLimit: 32768,
		},
		{
			Model: gemini.Model{
				ID:           gemini.GIFModelID,
				DisplayName:  "GIF",
				Description:  "Gemini Web animated GIF generation",
				Capabilities: []string{"image"},
				Feature:      gemini.FeatureImage,
				FormatOption: 64,
			},
			MinInputTokenLimit: 32768,
			MaxInputTokenLimit: 32768,
		},
		{
			Model: gemini.Model{
				ID:           "gemini-video",
				DisplayName:  "Veo",
				Description:  "Gemini Web video generation",
				Capabilities: []string{"video"},
				Feature:      gemini.FeatureVideo,
			},
			MinInputTokenLimit: 32768,
			MaxInputTokenLimit: 32768,
		},
		{
			Model: gemini.Model{
				ID:           gemini.VideoGIFModelID,
				DisplayName:  "Video GIF",
				Description:  "Gemini Web video-to-GIF generation",
				Capabilities: []string{"video"},
				Feature:      gemini.FeatureVideo,
				FormatOption: 66,
			},
			MinInputTokenLimit: 32768,
			MaxInputTokenLimit: 32768,
		},
		{
			Model: gemini.Model{
				ID:           "gemini-music",
				DisplayName:  "Lyria",
				Description:  "Gemini Web music generation",
				Capabilities: []string{"music"},
				Feature:      gemini.FeatureMusic,
			},
			MinInputTokenLimit: 32768,
			MaxInputTokenLimit: 32768,
		},
		{
			Model: gemini.Model{
				ID:             "gemini-deep-research",
				DisplayName:    "Deep Research",
				Description:    "Gemini Web Deep Research agent",
				Capabilities:   []string{"deep_research", "thinking"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingHigh},
				Feature:        gemini.FeatureDeepResearch,
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:             "gemini-canvas",
				DisplayName:    "Canvas",
				Description:    "Gemini Web Canvas interactive document and code creation",
				Capabilities:   []string{"canvas", "thinking"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingMedium, gemini.ThinkingHigh},
				Feature:        gemini.FeatureCanvas,
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:             "gemini-guided-learning",
				DisplayName:    "Guided Learning",
				Description:    "Gemini Web Guided Learning",
				Capabilities:   []string{"guided_learning", "thinking"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingMedium, gemini.ThinkingHigh},
				Feature:        gemini.FeatureLearning,
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
		{
			Model: gemini.Model{
				ID:             gemini.DefaultModelID,
				DisplayName:    "Default",
				Description:    "Each account's official default model",
				Capabilities:   []string{"generateContent", "streamGenerateContent"},
				ThinkingLevels: []gemini.ThinkingLevel{gemini.ThinkingLow, gemini.ThinkingMedium, gemini.ThinkingHigh},
			},
			MinInputTokenLimit: 1048576,
			MaxInputTokenLimit: 1048576,
		},
	}
}
