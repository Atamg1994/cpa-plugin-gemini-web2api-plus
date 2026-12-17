package config

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// MinLogTotalMB is the minimum log directory size cap, enough to hold the active file plus one rotated file.
const MinLogTotalMB = 20

// PredefinedGemsSelector represents all Google predefined Gems (type 3 in official CNgdBe) in HIDDEN_MODELS.
const PredefinedGemsSelector = "predefined-gems"

// Defaults holds reference default configuration values.
var Defaults = map[string]string{
	"ACCOUNT_COOLDOWN": "2m", "SESSION_TTL": "30m", "INIT_TIMEOUT": "20s", "MODEL_MAPPING": "", "HIDDEN_MODELS": "gemini-canvas,gemini-guided-learning," + PredefinedGemsSelector,
	"GEMINI_SAVE_HISTORY": "false", "GEMINI_CONTINUE_SESSION": "false",
	"LOG_LEVEL": "info", "LOG_FORMAT": "text", "REQUEST_BODY_LOG": "false", "LOG_FILE": "true", "LOG_MAX_TOTAL_MB": "500",
	"PER_ACCOUNT_CONCURRENCY": "1", "ROUTING_STRATEGY": "round-robin",
	"FIRST_EVENT_HEDGE": "auto", "FIRST_EVENT_HEDGE_MODELS": "gemini-4-carbon",
	"NONSTREAM_KEEPALIVE": "true", "FAKE_STREAM": "false",
	"ACCOUNT_ORDER": "", "MODEL_ACCOUNTS": "",
}

// Config holds all configuration required by the plugin at runtime.
type Config struct {
	AuthStatePaths  []string
	ProxyURL        string
	AccountCooldown time.Duration
	SessionTTL      time.Duration
	InitTimeout     time.Duration
	ModelMapping    map[string]string
	// HiddenModels lists model IDs or predefined-gems disabled in the public API.
	HiddenModels []string
	SaveHistory  bool
	// ContinueSession continues an existing registered web session when true, or starts a new web session per request when false.
	ContinueSession bool
	// NonstreamKeepalive writes a newline every 10 seconds while waiting for a non-streaming response when true.
	NonstreamKeepalive bool
	// FakeStream collects the full response before streaming it out when true.
	FakeStream            bool
	LogLevel              string
	LogFormat             string
	RequestBodyLog        bool
	LogFile               bool
	LogMaxTotalMB         int
	PerAccountConcurrency int
	RoutingStrategy       string
	AccountOrder          []string
	ModelAccounts         map[string][]string
	FirstEventHedge       string
	FirstEventHedgeModels []string
}

var (
	modelMapping = map[string]string{}
	mappingMu    sync.RWMutex

	hiddenMu        sync.RWMutex
	hiddenModelList []string
	hiddenModelSet  map[string]bool
	hidePredefined  bool
)

func init() {
	SetHiddenModels(NormalizeHiddenModels(Defaults["HIDDEN_MODELS"]))
}

// NormalizeHiddenModels parses a comma-separated hidden model list into a lowercase, prefix-stripped, deduplicated, and sorted slice.
func NormalizeHiddenModels(value string) []string {
	items := SplitList(value)
	result := make([]string, 0, len(items))
	for _, item := range items {
		normalized := normalizeHiddenEntry(item)
		if normalized != "" {
			result = append(result, normalized)
		}
	}
	slices.Sort(result)
	return slices.Compact(result)
}

// FormatHiddenModels returns a canonical comma-separated string of hidden models for configuration storage.
func FormatHiddenModels(models []string) string {
	return strings.Join(NormalizeHiddenModels(strings.Join(models, ",")), ",")
}

// SetHiddenModels replaces the active hidden model list.
func SetHiddenModels(models []string) {
	normalized := NormalizeHiddenModels(strings.Join(models, ","))
	set := make(map[string]bool, len(normalized))
	predefined := false
	for _, item := range normalized {
		if item == PredefinedGemsSelector {
			predefined = true
			continue
		}
		set[item] = true
	}
	hiddenMu.Lock()
	hiddenModelList = normalized
	hiddenModelSet = set
	hidePredefined = predefined
	hiddenMu.Unlock()
}

// HiddenModels returns a copy of the active hidden model list.
func HiddenModels() []string {
	hiddenMu.RLock()
	defer hiddenMu.RUnlock()
	return slices.Clone(hiddenModelList)
}

// IsModelHidden reports whether a model ID or Google predefined Gem is disabled in settings.
func IsModelHidden(id string, predefinedGem bool) bool {
	key := normalizeHiddenEntry(id)
	hiddenMu.RLock()
	defer hiddenMu.RUnlock()
	if predefinedGem && hidePredefined {
		return true
	}
	return key != "" && hiddenModelSet[key]
}

// normalizeHiddenEntry trims whitespace, strips models/ or google/ prefixes and [1m] suffix, and lowercases.
func normalizeHiddenEntry(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.TrimSuffix(value, "[1m]")
	value = strings.TrimPrefix(value, "models/")
	return strings.TrimPrefix(value, "google/")
}

// SetModelMapping replaces the active model alias mapping.
func SetModelMapping(mapping map[string]string) {
	mappingMu.Lock()
	defer mappingMu.Unlock()

	modelMapping = maps.Clone(mapping)
}

// ModelAliases returns a copy of the active model alias mapping.
func ModelAliases() map[string]string {
	mappingMu.RLock()
	defer mappingMu.RUnlock()
	return maps.Clone(modelMapping)
}

// MapModel trims whitespace, strips models/ and google/ prefixes and the Claude Code 1M context [1m] suffix, and resolves any alias to its target model ID.
func MapModel(model string) string {
	model = strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(model), "models/"), "google/"), "[1m]")
	mappingMu.RLock()
	defer mappingMu.RUnlock()

	if mapped, ok := modelMapping[model]; ok {
		return mapped
	}
	return model
}

// SplitList splits a comma-separated list setting, trimming whitespace and omitting empty items.
func SplitList(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

// ValidateFirstEventHedge checks that the first-event hedge setting is "off", "auto", or a positive integer number of seconds.
func ValidateFirstEventHedge(value string) error {
	if value == "off" || value == "auto" {
		return nil
	}
	if seconds, err := strconv.Atoi(value); err != nil || seconds < 1 {
		return fmt.Errorf("must be off, auto, or a positive integer number of seconds")
	}
	return nil
}

// ParseModelAccounts parses comma-separated "model_id:account|account" bindings, skipping invalid or duplicate model entries and returning an error while still returning valid bindings.
func ParseModelAccounts(value string) (map[string][]string, error) {
	accounts := make(map[string][]string)
	var problem error
	for _, item := range SplitList(value) {
		model, ids, ok := accountBinding(item)
		if !ok {
			problem = fmt.Errorf("each entry must be formatted as model_id:account|account")
			continue
		}
		if _, exists := accounts[model]; exists {
			problem = fmt.Errorf("duplicate model entry")
			continue
		}
		accounts[model] = ids
	}
	return accounts, problem
}

// accountBinding splits "name:account|account" at the last colon; ok is false if name or accounts are empty.
func accountBinding(item string) (name string, ids []string, ok bool) {
	index := strings.LastIndexByte(item, ':')
	if index < 0 {
		return "", nil, false
	}
	for id := range strings.SplitSeq(item[index+1:], "|") {
		if id = strings.TrimSpace(id); id != "" {
			ids = append(ids, id)
		}
	}
	name = strings.TrimSpace(item[:index])
	return name, ids, name != "" && len(ids) > 0
}

// ParseModelMapping parses comma-separated "alias:model_id" mappings.
func ParseModelMapping(value string) (map[string]string, error) {
	mapping := make(map[string]string)
	for _, pair := range SplitList(value) {
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("MODEL_MAPPING entry %q is missing a colon", pair)
		}

		source := strings.TrimSpace(parts[0])
		target := strings.TrimSpace(parts[1])
		if source == "" || target == "" {
			return nil, fmt.Errorf("MODEL_MAPPING entry %q cannot have empty model names", pair)
		}
		mapping[source] = target
	}
	return mapping, nil
}
