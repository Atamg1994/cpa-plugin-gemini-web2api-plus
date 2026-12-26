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

// MinLogTotalMB is the minimum total log directory size limit, holding the active file plus one rotated archive.
const MinLogTotalMB = 20

// PredefinedGemsSelector represents all Google predefined Gems (CNgdBe type 3) in HIDDEN_MODELS.
const PredefinedGemsSelector = "predefined-gems"

// Defaults holds default reference values for configuration options.
var Defaults = map[string]string{
	"ACCOUNT_COOLDOWN": "2m", "SESSION_TTL": "30m", "INIT_TIMEOUT": "20s", "MODEL_MAPPING": "", "HIDDEN_MODELS": "gemini-canvas,gemini-guided-learning," + PredefinedGemsSelector,
	"GEMINI_SAVE_HISTORY": "false", "GEMINI_CONTINUE_SESSION": "false", "TASK_THINKING": "false",
	"LOG_LEVEL": "info", "LOG_FORMAT": "text", "REQUEST_BODY_LOG": "false", "LOG_FILE": "true", "LOG_MAX_TOTAL_MB": "500",
	"PER_ACCOUNT_CONCURRENCY": "1", "ROUTING_STRATEGY": "round-robin",
	"REPLAY_INLINE_LIMIT": "250000", "ARCHIVE_MODE": "history",
	"FIRST_EVENT_HEDGE": "auto", "FIRST_EVENT_HEDGE_MODELS": "gemini-4-carbon", "FIRST_EVENT_TIMEOUT": "off",
	"NONSTREAM_KEEPALIVE": "true", "FAKE_STREAM": "false",
	"ACCOUNT_ORDER": "", "MODEL_ACCOUNTS": "", "MAX_ACCOUNT_SWITCHES": "", "MAX_QUOTA_SWITCHES": "off", "ACCOUNT_SWITCH_INTERVAL": "off",
}

// Config holds runtime configuration for the plugin.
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
	// ContinueSession resumes persisted web chats on follow-up requests when true, or starts a fresh chat per request when false.
	ContinueSession bool
	// TaskThinking allows -task models to expose and accept chat thinking levels from the same underlying model.
	TaskThinking bool
	// AdaptiveResponseBudget enables incremental response budget hints and per-session escalation on canned upstream failure replies.
	AdaptiveResponseBudget bool
	// NonstreamKeepalive writes a periodic newline while non-streaming requests wait for upstream completion.
	NonstreamKeepalive bool
	// FakeStream buffers a streaming request until completion and emits SSE chunks afterward.
	FakeStream            bool
	LogLevel              string
	LogFormat             string
	RequestBodyLog        bool
	LogFile               bool
	LogMaxTotalMB         int
	PerAccountConcurrency int
	// RoutingStrategy selects round-robin, fill-first, or least-used.
	RoutingStrategy string
	// AccountOrder defines priority order in fill-first mode.
	AccountOrder []string
	// ModelAccounts restricts specific models to designated account IDs.
	ModelAccounts map[string][]string
	// FirstEventHedge configures hedging: off, auto, or wait seconds.
	FirstEventHedge string
	// FirstEventHedgeModels lists model IDs eligible for first-event hedging.
	FirstEventHedgeModels []string
	// FirstEventTimeout caps waiting for the first upstream event per attempt: off or positive integer seconds.
	FirstEventTimeout string
	// MaxAccountSwitches limits non-quota failover switches per request; -1 tries every available account once.
	MaxAccountSwitches int
	// MaxQuotaSwitches limits quota-exhaustion failover switches per request: off, 0, or positive integer.
	MaxQuotaSwitches string
	// AccountSwitchInterval sets minimum wait between switches in the same request: off or positive integer seconds.
	AccountSwitchInterval string
	// ReplayInlineLimit caps inline prompt runes before history is archived to message.txt.
	ReplayInlineLimit int
	// ArchiveMode selects "history" (archive older turns only) or "full" (archive entire transcript into message.txt).
	ArchiveMode string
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

// NormalizeHiddenModels parses a comma-separated list of hidden models into a lowercase, prefix-stripped, deduplicated, and sorted slice.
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

// FormatHiddenModels returns a canonical comma-separated hidden model list string for config persistence.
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

// IsModelHidden reports whether the given model ID or predefined Google Gem is disabled in settings.
func IsModelHidden(id string, predefinedGem bool) bool {
	key := normalizeHiddenEntry(id)
	hiddenMu.RLock()
	defer hiddenMu.RUnlock()
	if predefinedGem && hidePredefined {
		return true
	}
	return key != "" && hiddenModelSet[key]
}

// normalizeHiddenEntry trims whitespace, strips models/ or google/ prefixes and [1m] suffix, and lowercases the entry.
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

// MapModel trims whitespace, strips models/, google/, and Claude Code 1M context [1m] suffix, and resolves any configured alias to the target model ID.
func MapModel(model string) string {
	model = strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(model), "models/"), "google/"), "[1m]")
	mappingMu.RLock()
	defer mappingMu.RUnlock()

	if mapped, ok := modelMapping[model]; ok {
		return mapped
	}
	return model
}

// ParseOptionalSeconds parses "off", positive integer seconds (e.g. "45"), or a positive Go duration (e.g. "45s", "1m") into a duration (0 when off/empty/invalid).
func ParseOptionalSeconds(value string) time.Duration {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || strings.EqualFold(trimmed, "off") {
		return 0
	}
	if seconds, err := strconv.Atoi(trimmed); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if d, err := time.ParseDuration(trimmed); err == nil && d > 0 {
		return d
	}
	return 0
}

// ParseQuotaSwitches parses MAX_QUOTA_SWITCHES into a count (-1 when off/empty).
func ParseQuotaSwitches(value string) int {
	if value == "" || strings.EqualFold(strings.TrimSpace(value), "off") {
		return -1
	}
	number, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || number < 0 {
		return -1
	}
	return number
}

// ParseAccountSwitches parses MAX_ACCOUNT_SWITCHES into a count (-1 when empty).
func ParseAccountSwitches(value string) int {
	if value == "" {
		return -1
	}
	number, _ := strconv.Atoi(value)
	return number
}

// FormatAccountSwitches formats a switch limit as MAX_ACCOUNT_SWITCHES (-1 becomes empty).
func FormatAccountSwitches(limit int) string {
	if limit < 0 {
		return ""
	}
	return strconv.Itoa(limit)
}

// FormatModelMapping formats sorted alias:model pairs for MODEL_MAPPING.
func FormatModelMapping(mapping map[string]string) string {
	pairs := make([]string, 0, len(mapping))
	for _, alias := range slices.Sorted(maps.Keys(mapping)) {
		pairs = append(pairs, alias+":"+mapping[alias])
	}
	return strings.Join(pairs, ",")
}

// SplitList splits a comma-separated configuration string, trimming whitespace and dropping empty items.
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
		return fmt.Errorf("must be off, auto, or positive integer seconds")
	}
	return nil
}

// ParseModelAccounts parses comma-separated "model_id:account|account" bindings, skipping invalid or duplicate model entries and returning an error alongside valid bindings.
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
			problem = fmt.Errorf("duplicate model binding")
			continue
		}
		accounts[model] = ids
	}
	return accounts, problem
}

// accountBinding splits "name:account|account" on the last colon; ok is false if name or accounts are empty.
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
			return nil, fmt.Errorf("MODEL_MAPPING entry %q cannot have an empty model name", pair)
		}
		mapping[source] = target
	}
	return mapping, nil
}
