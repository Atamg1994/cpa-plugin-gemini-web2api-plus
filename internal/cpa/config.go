package cpa

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/app"
	"github.com/Mag1cFall/Gemini-Web2API/internal/chromeauth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/resident"
	"gopkg.in/yaml.v3"
)

// ModelMappingValue accepts both YAML/JSON maps (e.g. {"alias": "target"}) and
// comma-separated "alias:target" strings for backwards compatibility.
type ModelMappingValue map[string]string

func (m *ModelMappingValue) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Tag == "!!null" {
		*m = nil
		return nil
	}
	if value.Kind == yaml.ScalarNode {
		trimmed := strings.TrimSpace(value.Value)
		if trimmed == "" {
			*m = nil
			return nil
		}
		parsed, err := config.ParseModelMapping(trimmed)
		if err != nil {
			return err
		}
		*m = parsed
		return nil
	}
	var dict map[string]string
	if err := value.Decode(&dict); err != nil {
		return err
	}
	*m = dict
	return nil
}

func (m *ModelMappingValue) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		*m = nil
		return nil
	}
	if strings.HasPrefix(trimmed, "\"") {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		if strings.TrimSpace(s) == "" {
			*m = nil
			return nil
		}
		parsed, err := config.ParseModelMapping(s)
		if err != nil {
			return err
		}
		*m = parsed
		return nil
	}
	var dict map[string]string
	if err := json.Unmarshal(data, &dict); err != nil {
		return err
	}
	*m = dict
	return nil
}

const (
	PluginID           = "gemini-web2api-plus"
	ProviderID         = "gemini-web2api-plus"
	DefaultModelPrefix = "gemini-web2api-plus/"
)

var PluginVersion = app.Version()

// PluginConfig defines the YAML/JSON configuration under plugins.configs.gemini-web2api-plus in CLIProxyAPI's config.yaml.
type PluginConfig struct {
	DataDir               string            `json:"data_dir" yaml:"data_dir"`
	AccountsDir           string            `json:"accounts_dir" yaml:"accounts_dir"`
	Proxy                 string            `json:"proxy" yaml:"proxy"`
	SaveHistory           *bool             `json:"save_history" yaml:"save_history"`
	ContinueSession       *bool             `json:"continue_session" yaml:"continue_session"`
	GuestEnabled          *bool             `json:"guest_enabled" yaml:"guest_enabled"`
	ModelMapping          ModelMappingValue `json:"model_mapping" yaml:"model_mapping"`
	ModelAliases          map[string]string `json:"model_aliases" yaml:"model_aliases"`
	HiddenModels          *string           `json:"hidden_models" yaml:"hidden_models"`
	AccountCooldown       string            `json:"account_cooldown" yaml:"account_cooldown"`
	SessionTTL            string            `json:"session_ttl" yaml:"session_ttl"`
	InitTimeout           string            `json:"init_timeout" yaml:"init_timeout"`
	FirstEventHedge       string            `json:"first_event_hedge" yaml:"first_event_hedge"`
	FirstEventHedgeModels string            `json:"first_event_hedge_models" yaml:"first_event_hedge_models"`
	FirstEventTimeout     string            `json:"first_event_timeout" yaml:"first_event_timeout"`
	MaxAccountSwitches    *int              `json:"max_account_switches" yaml:"max_account_switches"`
	MaxQuotaSwitches      string            `json:"max_quota_switches" yaml:"max_quota_switches"`
	AccountSwitchInterval string            `json:"account_switch_interval" yaml:"account_switch_interval"`
	ReplayInlineLimit      *int              `json:"replay_inline_limit" yaml:"replay_inline_limit"`
	ArchiveMode            string            `json:"archive_mode" yaml:"archive_mode"`
	PerAccountConcurrency  *int              `json:"per_account_concurrency" yaml:"per_account_concurrency"`
	RoutingStrategy        string            `json:"routing_strategy" yaml:"routing_strategy"`
	ClientProfile          string            `json:"client_profile" yaml:"client_profile"`
	ResidentWorker         string            `json:"resident_worker" yaml:"resident_worker"`
	WarmWorkers            *int              `json:"warm_workers" yaml:"warm_workers"`
	MaxActiveWorkers       *int              `json:"max_active_workers" yaml:"max_active_workers"`
	WarmStartupConcurrency *int              `json:"warm_startup_concurrency" yaml:"warm_startup_concurrency"`
	WAAShards              *int              `json:"waa_shards" yaml:"waa_shards"`
	ResidentBrowser        *bool             `json:"resident_browser" yaml:"resident_browser"`
	AccountOrder           string            `json:"account_order" yaml:"account_order"`
	ModelAccounts         string            `json:"model_accounts" yaml:"model_accounts"`
	RequestBodyLog        *bool             `json:"request_body_log" yaml:"request_body_log"`
	LogFile               *bool             `json:"log_file" yaml:"log_file"`
	LogMaxTotalMB         *int              `json:"log_max_total_mb" yaml:"log_max_total_mb"`
	LogLevel              string            `json:"log_level" yaml:"log_level"`
	AutoStart             *bool             `json:"auto_start" yaml:"auto_start"`
	RouteUnprefixedModels *bool             `json:"route_unprefixed_models" yaml:"route_unprefixed_models"`
	SyncAuthFiles         *bool             `json:"sync_auth_files" yaml:"sync_auth_files"`
	FakeStream            *bool             `json:"fake_stream" yaml:"fake_stream"`
	ModelPrefix           string            `json:"model_prefix" yaml:"model_prefix"`
	MCPListen             string            `json:"mcp_listen" yaml:"mcp_listen"`
	MCPToken              string            `json:"mcp_token" yaml:"mcp_token"`
	TaskThinking          *bool             `json:"task_thinking" yaml:"task_thinking"`
	AdaptiveBudget        *bool             `json:"adaptive_response_budget" yaml:"adaptive_response_budget"`
	LoginBrowser          string            `json:"login_browser" yaml:"login_browser"`
	CamoufoxPath          string            `json:"camoufox_path" yaml:"camoufox_path"`
	ChromePath            string            `json:"chrome_path" yaml:"chrome_path"`
	Options               *PluginConfig     `json:"options,omitempty" yaml:"options,omitempty"`
}

func defaultPluginDataDir() string {
	if envDir := strings.TrimSpace(os.Getenv("GEMINI_WEB2API_PLUS_DATA_DIR")); envDir != "" {
		return envDir
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".gemini-web2api-plus")
	}
	return filepath.Join(os.TempDir(), "cpa-gemini-web2api-plus")
}

// ParsePluginConfig decodes the plugin YAML or JSON config and builds an internal config.Config.
func ParsePluginConfig(raw []byte) (PluginConfig, config.Config, string, error) {
	var pcfg PluginConfig
	trimmed := strings.TrimSpace(string(raw))
	if trimmed != "" && trimmed != "null" && trimmed != "{}" {
		if yamlErr := yaml.Unmarshal(raw, &pcfg); yamlErr != nil {
			if jsonErr := json.Unmarshal(raw, &pcfg); jsonErr != nil {
				return PluginConfig{}, config.Config{}, "", fmt.Errorf("parse plugin config: %w", yamlErr)
			}
		}
		if pcfg.Options != nil {
			opt := *pcfg.Options
			if pcfg.DataDir == "" {
				pcfg.DataDir = opt.DataDir
			}
			if pcfg.AccountsDir == "" {
				pcfg.AccountsDir = opt.AccountsDir
			}
			if pcfg.Proxy == "" {
				pcfg.Proxy = opt.Proxy
			}
			if pcfg.SaveHistory == nil {
				pcfg.SaveHistory = opt.SaveHistory
			}
			if pcfg.ContinueSession == nil {
				pcfg.ContinueSession = opt.ContinueSession
			}
			if pcfg.GuestEnabled == nil {
				pcfg.GuestEnabled = opt.GuestEnabled
			}
			if len(pcfg.ModelMapping) == 0 {
				pcfg.ModelMapping = opt.ModelMapping
			}
			if len(pcfg.ModelAliases) == 0 {
				pcfg.ModelAliases = opt.ModelAliases
			}
			if pcfg.HiddenModels == nil {
				pcfg.HiddenModels = opt.HiddenModels
			}
			if pcfg.AccountCooldown == "" {
				pcfg.AccountCooldown = opt.AccountCooldown
			}
			if pcfg.SessionTTL == "" {
				pcfg.SessionTTL = opt.SessionTTL
			}
			if pcfg.InitTimeout == "" {
				pcfg.InitTimeout = opt.InitTimeout
			}
			if pcfg.FirstEventHedge == "" {
				pcfg.FirstEventHedge = opt.FirstEventHedge
			}
			if pcfg.FirstEventHedgeModels == "" {
				pcfg.FirstEventHedgeModels = opt.FirstEventHedgeModels
			}
			if pcfg.FirstEventTimeout == "" {
				pcfg.FirstEventTimeout = opt.FirstEventTimeout
			}
			if pcfg.MaxAccountSwitches == nil {
				pcfg.MaxAccountSwitches = opt.MaxAccountSwitches
			}
			if pcfg.MaxQuotaSwitches == "" {
				pcfg.MaxQuotaSwitches = opt.MaxQuotaSwitches
			}
			if pcfg.AccountSwitchInterval == "" {
				pcfg.AccountSwitchInterval = opt.AccountSwitchInterval
			}
			if pcfg.ReplayInlineLimit == nil {
				pcfg.ReplayInlineLimit = opt.ReplayInlineLimit
			}
			if pcfg.ArchiveMode == "" {
				pcfg.ArchiveMode = opt.ArchiveMode
			}
			if pcfg.PerAccountConcurrency == nil {
				pcfg.PerAccountConcurrency = opt.PerAccountConcurrency
			}
			if pcfg.RoutingStrategy == "" {
				pcfg.RoutingStrategy = opt.RoutingStrategy
			}
			if pcfg.ClientProfile == "" {
				pcfg.ClientProfile = opt.ClientProfile
			}
			if pcfg.ResidentWorker == "" {
				pcfg.ResidentWorker = opt.ResidentWorker
			}
			if pcfg.WarmWorkers == nil {
				pcfg.WarmWorkers = opt.WarmWorkers
			}
			if pcfg.MaxActiveWorkers == nil {
				pcfg.MaxActiveWorkers = opt.MaxActiveWorkers
			}
			if pcfg.WarmStartupConcurrency == nil {
				pcfg.WarmStartupConcurrency = opt.WarmStartupConcurrency
			}
			if pcfg.WAAShards == nil {
				pcfg.WAAShards = opt.WAAShards
			}
			if pcfg.ResidentBrowser == nil {
				pcfg.ResidentBrowser = opt.ResidentBrowser
			}
			if pcfg.AccountOrder == "" {
				pcfg.AccountOrder = opt.AccountOrder
			}
			if pcfg.ModelAccounts == "" {
				pcfg.ModelAccounts = opt.ModelAccounts
			}
			if pcfg.RequestBodyLog == nil {
				pcfg.RequestBodyLog = opt.RequestBodyLog
			}
			if pcfg.LogFile == nil {
				pcfg.LogFile = opt.LogFile
			}
			if pcfg.LogMaxTotalMB == nil {
				pcfg.LogMaxTotalMB = opt.LogMaxTotalMB
			}
			if pcfg.LogLevel == "" {
				pcfg.LogLevel = opt.LogLevel
			}
			if pcfg.AutoStart == nil {
				pcfg.AutoStart = opt.AutoStart
			}
			if pcfg.RouteUnprefixedModels == nil {
				pcfg.RouteUnprefixedModels = opt.RouteUnprefixedModels
			}
			if pcfg.SyncAuthFiles == nil {
				pcfg.SyncAuthFiles = opt.SyncAuthFiles
			}
			if pcfg.FakeStream == nil {
				pcfg.FakeStream = opt.FakeStream
			}
			if pcfg.ModelPrefix == "" {
				pcfg.ModelPrefix = opt.ModelPrefix
			}
			if pcfg.MCPListen == "" {
				pcfg.MCPListen = opt.MCPListen
			}
			if pcfg.MCPToken == "" {
				pcfg.MCPToken = opt.MCPToken
			}
			if pcfg.TaskThinking == nil {
				pcfg.TaskThinking = opt.TaskThinking
			}
			if pcfg.AdaptiveBudget == nil {
				pcfg.AdaptiveBudget = opt.AdaptiveBudget
			}
			if pcfg.LoginBrowser == "" {
				pcfg.LoginBrowser = opt.LoginBrowser
			}
			if pcfg.CamoufoxPath == "" {
				pcfg.CamoufoxPath = opt.CamoufoxPath
			}
			if pcfg.ChromePath == "" {
				pcfg.ChromePath = opt.ChromePath
			}
		}
	}

	dataDir := strings.TrimSpace(pcfg.DataDir)
	if dataDir == "" {
		dataDir = defaultPluginDataDir()
	}
	if strings.HasPrefix(dataDir, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dataDir = filepath.Join(home, dataDir[2:])
		}
	}
	if abs, err := filepath.Abs(dataDir); err == nil {
		dataDir = abs
	}

	accountsDir := strings.TrimSpace(pcfg.AccountsDir)
	if accountsDir == "" {
		accountsDir = filepath.Join(dataDir, "accounts")
	} else if strings.HasPrefix(accountsDir, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			accountsDir = filepath.Join(home, accountsDir[2:])
		}
	}
	if abs, err := filepath.Abs(accountsDir); err == nil {
		accountsDir = abs
	}

	proxyURL := strings.TrimSpace(pcfg.Proxy)
	if proxyURL == "" {
		proxyURL = strings.TrimSpace(os.Getenv("GEMINI_WEB2API_PLUS_PROXY"))
	}
	if proxyURL == "" {
		proxyURL = strings.TrimSpace(os.Getenv("GEMINI_WEB2API_PROXY"))
	}

	accountCooldown := 2 * time.Minute
	if s := strings.TrimSpace(pcfg.AccountCooldown); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			accountCooldown = d
		}
	}

	sessionTTL := 30 * time.Minute
	if s := strings.TrimSpace(pcfg.SessionTTL); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			sessionTTL = d
		}
	}

	initTimeout := 20 * time.Second
	if s := strings.TrimSpace(pcfg.InitTimeout); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			initTimeout = d
		}
	}

	firstEventHedge := strings.ToLower(strings.TrimSpace(pcfg.FirstEventHedge))
	if firstEventHedge == "" {
		firstEventHedge = config.Defaults["FIRST_EVENT_HEDGE"]
	}
	firstEventHedgeModels := config.SplitList(config.Defaults["FIRST_EVENT_HEDGE_MODELS"])
	if s := strings.TrimSpace(pcfg.FirstEventHedgeModels); s != "" {
		firstEventHedgeModels = config.SplitList(s)
	}
	concurrency := 2
	if pcfg.PerAccountConcurrency != nil && *pcfg.PerAccountConcurrency > 0 {
		concurrency = *pcfg.PerAccountConcurrency
	}

	routingStrategy := strings.ToLower(strings.TrimSpace(pcfg.RoutingStrategy))
	if routingStrategy != "fill-first" && routingStrategy != "least-used" {
		routingStrategy = "round-robin"
	}

	rawProfile := strings.TrimSpace(pcfg.ClientProfile)
	if rawProfile == "" {
		rawProfile = config.Defaults["CLIENT_PROFILE"]
	}
	clientProfile := gemini.NormalizeClientProfile(rawProfile)

	legacyResidentBrowser := boolOrDefault(pcfg.ResidentBrowser, envBoolOrDefault("GEMINI_RESIDENT_BROWSER", false))
	rawResidentWorker := strings.TrimSpace(pcfg.ResidentWorker)
	if rawResidentWorker == "" {
		rawResidentWorker = strings.TrimSpace(os.Getenv("GEMINI_RESIDENT_WORKER"))
	}
	residentWorker := resident.NormalizeWorkerMode(rawResidentWorker, legacyResidentBrowser, config.Defaults["RESIDENT_WORKER"])

	warmWorkers := intOrDefault(pcfg.WarmWorkers, resident.DefaultWarmWorkers)
	if warmWorkers < -1 {
		warmWorkers = -1
	}
	maxActiveWorkers := intOrDefault(pcfg.MaxActiveWorkers, 0)
	if maxActiveWorkers < 0 {
		maxActiveWorkers = 0
	}
	warmStartupConcurrency := intOrDefault(pcfg.WarmStartupConcurrency, resident.DefaultWarmStartupConcurrency)
	if warmStartupConcurrency <= 0 {
		warmStartupConcurrency = resident.DefaultWarmStartupConcurrency
	}
	waaShards := intOrDefault(pcfg.WAAShards, 0)
	if waaShards < 0 {
		waaShards = 0
	}

	logMaxMB := 100
	if pcfg.LogMaxTotalMB != nil && *pcfg.LogMaxTotalMB >= config.MinLogTotalMB {
		logMaxMB = *pcfg.LogMaxTotalMB
	}

	logLevel := strings.ToLower(strings.TrimSpace(pcfg.LogLevel))
	switch logLevel {
	case "debug", "info", "warn", "error":
	default:
		logLevel = "info"
	}

	modelMapping := make(map[string]string)
	for k, v := range pcfg.ModelMapping {
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			modelMapping[k] = v
		}
	}
	for k, v := range pcfg.ModelAliases {
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			modelMapping[k] = v
		}
	}

	accountOrder := config.SplitList(pcfg.AccountOrder)
	var modelAccounts map[string][]string
	if s := strings.TrimSpace(pcfg.ModelAccounts); s != "" {
		if parsed, err := config.ParseModelAccounts(s); err == nil {
			modelAccounts = parsed
		} else {
			logging.Warn(logging.SourceService, "model_accounts contains invalid entries; kept valid bindings", "error", err)
			if len(parsed) > 0 {
				modelAccounts = parsed
			}
		}
	}
	hiddenRaw := config.Defaults["HIDDEN_MODELS"]
	if pcfg.HiddenModels != nil {
		hiddenRaw = *pcfg.HiddenModels
	}
	hiddenModels := config.NormalizeHiddenModels(hiddenRaw)

	firstEventTimeout := strings.ToLower(strings.TrimSpace(pcfg.FirstEventTimeout))
	if firstEventTimeout == "" {
		firstEventTimeout = "off"
	}
	maxAccountSwitches := -1
	if pcfg.MaxAccountSwitches != nil && *pcfg.MaxAccountSwitches >= 0 {
		maxAccountSwitches = *pcfg.MaxAccountSwitches
	}
	maxQuotaSwitches := strings.ToLower(strings.TrimSpace(pcfg.MaxQuotaSwitches))
	if maxQuotaSwitches == "" {
		maxQuotaSwitches = "off"
	}
	accountSwitchInterval := strings.ToLower(strings.TrimSpace(pcfg.AccountSwitchInterval))
	if accountSwitchInterval == "" {
		accountSwitchInterval = "off"
	}
	replayInlineLimit := 250_000
	if pcfg.ReplayInlineLimit != nil && *pcfg.ReplayInlineLimit >= 0 {
		replayInlineLimit = *pcfg.ReplayInlineLimit
	}
	archiveMode := strings.ToLower(strings.TrimSpace(pcfg.ArchiveMode))
	if archiveMode != "full" {
		archiveMode = "history"
	}

	cfg := config.Config{
		AuthStatePaths:        []string{accountsDir},
		ProxyURL:              proxyURL,
		AccountCooldown:       accountCooldown,
		SessionTTL:            sessionTTL,
		InitTimeout:           initTimeout,
		FirstEventHedge:       firstEventHedge,
		FirstEventHedgeModels: firstEventHedgeModels,
		FirstEventTimeout:     firstEventTimeout,
		MaxAccountSwitches:    maxAccountSwitches,
		MaxQuotaSwitches:      maxQuotaSwitches,
		AccountSwitchInterval: accountSwitchInterval,
		ReplayInlineLimit:     replayInlineLimit,
		ArchiveMode:           archiveMode,
		AccountOrder:          accountOrder,
		ModelAccounts:         modelAccounts,
		ModelMapping:          modelMapping,
		HiddenModels:          hiddenModels,
		SaveHistory:           boolOrDefault(pcfg.SaveHistory, false),
		ContinueSession:       boolOrDefault(pcfg.ContinueSession, false),
		TaskThinking:           boolOrDefault(pcfg.TaskThinking, false),
		AdaptiveResponseBudget: boolOrDefault(pcfg.AdaptiveBudget, true),
		NonstreamKeepalive:     false, // In-process httptest.NewRecorder buffers responses; keepalive newlines lock status 200 after 10s
		FakeStream:            boolOrDefault(pcfg.FakeStream, false),
		LogLevel:              logLevel,
		RequestBodyLog:        boolOrDefault(pcfg.RequestBodyLog, false),
		LogFile:               boolOrDefault(pcfg.LogFile, false),
		LogMaxTotalMB:         logMaxMB,
		PerAccountConcurrency:  concurrency,
		RoutingStrategy:        routingStrategy,
		ClientProfile:          clientProfile,
		ResidentWorker:         residentWorker,
		WarmWorkers:            warmWorkers,
		MaxActiveWorkers:       maxActiveWorkers,
		WarmStartupConcurrency: warmStartupConcurrency,
		WAAShards:              waaShards,
		ResidentBrowser:        residentWorker == resident.WorkerModeBrowser,
		ChromePath:             strings.TrimSpace(pcfg.ChromePath),
	}

	pcfg.DataDir = dataDir
	pcfg.AccountsDir = accountsDir
	pcfg.ClientProfile = clientProfile
	pcfg.ResidentWorker = residentWorker
	pcfg.ModelPrefix = strings.TrimSpace(pcfg.ModelPrefix)
	if pcfg.ModelPrefix == "" {
		pcfg.ModelPrefix = DefaultModelPrefix
	}
	pcfg.MCPListen = strings.TrimSpace(pcfg.MCPListen)
	pcfg.MCPToken = strings.TrimSpace(pcfg.MCPToken)
	pcfg.LoginBrowser = chromeauth.NormalizeBrowserPreference(pcfg.LoginBrowser)
	pcfg.CamoufoxPath = strings.TrimSpace(pcfg.CamoufoxPath)
	pcfg.ChromePath = strings.TrimSpace(pcfg.ChromePath)
	return pcfg, cfg, dataDir, nil
}

func intOrDefault(ptr *int, def int) int {
	if ptr == nil {
		return def
	}
	return *ptr
}

func boolOrDefault(ptr *bool, def bool) bool {
	if ptr == nil {
		return def
	}
	return *ptr
}

func envBoolOrDefault(key string, def bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	switch raw {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return def
	}
}
