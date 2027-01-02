package adapter

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/Mag1cFall/Gemini-Web2API/internal/claude"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

// reasoningOptions holds OpenAI reasoning configuration
type reasoningOptions struct {
	Effort  string `json:"effort"`
	Summary string `json:"summary"`
}

// geminiThinkingConfig holds native Gemini thinking configuration
type geminiThinkingConfig struct {
	ThinkingBudget  *protoInt `json:"thinkingBudget,omitempty"`
	ThinkingLevel   string    `json:"thinkingLevel,omitempty"`
	IncludeThoughts bool      `json:"includeThoughts,omitempty"`
}

// protoInt is a proto3 JSON integer field accepting both numbers and decimal strings
type protoInt int

// UnmarshalJSON decodes a JSON number or decimal string
func (value *protoInt) UnmarshalJSON(raw []byte) error {
	parsed, err := strconv.Atoi(strings.Trim(string(raw), `"`))
	*value = protoInt(parsed)
	return err
}

// reasoningEffortLevel maps external reasoning effort to the three web model thinking levels
func reasoningEffortLevel(effort string) (gemini.ThinkingLevel, error) {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "", "none", "minimal", "low", "auto", "thinking_level_unspecified":
		return gemini.ThinkingLow, nil
	case "medium":
		return gemini.ThinkingMedium, nil
	case "high", "xhigh", "max":
		return gemini.ThinkingHigh, nil
	default:
		return gemini.ThinkingLow, fmt.Errorf("unsupported reasoning effort %q", effort)
	}
}

// reasoningRawOptions parses OpenAI reasoning configuration
func reasoningRawOptions(raw json.RawMessage) (reasoningOptions, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return reasoningOptions{}, nil
	}
	var options reasoningOptions
	if err := json.Unmarshal(raw, &options); err == nil {
		return options, nil
	}
	var effort string
	if err := json.Unmarshal(raw, &effort); err != nil {
		return reasoningOptions{}, fmt.Errorf("invalid reasoning configuration format")
	}
	return reasoningOptions{Effort: effort}, nil
}

// openAIChatThinkingSettings extracts thinking level, thought-summary settings, and whether thinking level was explicitly specified for Chat Completions
func openAIChatThinkingSettings(request ChatRequest) (gemini.ThinkingLevel, bool, bool, error) {
	options, err := reasoningRawOptions(request.Reasoning)
	if err != nil {
		return gemini.ThinkingLow, false, false, err
	}
	effort := request.ReasoningEffort
	if strings.TrimSpace(effort) == "" {
		effort = options.Effort
	}
	mode, err := reasoningEffortLevel(effort)
	if err != nil {
		return gemini.ThinkingLow, false, false, err
	}
	includeThoughts := !strings.EqualFold(strings.TrimSpace(effort), "none")
	specified, requested := strings.TrimSpace(effort) != "", false
	if request.IncludeReasoning != nil {
		includeThoughts, requested = *request.IncludeReasoning, *request.IncludeReasoning
	}
	switch strings.ToLower(strings.TrimSpace(options.Summary)) {
	case "":
	case "none":
		includeThoughts = false
	case "auto", "concise", "detailed":
	default:
		return gemini.ThinkingLow, false, false, fmt.Errorf("unsupported reasoning.summary %q", options.Summary)
	}
	if thinking := request.ExtraBody.Google.ThinkingConfig; thinking != nil {
		if thinking.ThinkingLevel != "" && thinking.ThinkingBudget != nil {
			return gemini.ThinkingLow, false, false, fmt.Errorf("thinking_level and thinking_budget cannot be used together")
		}
		if thinking.ThinkingLevel != "" {
			if mode, err = reasoningEffortLevel(thinking.ThinkingLevel); err != nil {
				return gemini.ThinkingLow, false, false, err
			}
			if strings.TrimSpace(thinking.ThinkingLevel) != "" {
				specified = true
			}
		}
		if thinking.IncludeThoughts != nil {
			includeThoughts, requested = *thinking.IncludeThoughts, *thinking.IncludeThoughts
		}
		if budget := thinking.ThinkingBudget; budget != nil {
			mode, includeThoughts, specified = thinkingBudgetLevel(*budget), includeThoughts && *budget != 0, true
		}
	}
	if !specified {
		mode = unspecifiedThinkingLevel(requested)
	}
	return mode, includeThoughts, specified, nil
}

// thinkingBudgetLevel maps a thinking budget to a web thinking level: <= 1024 -> Low, <= 8192 -> Medium, higher -> High; 0 and -1 -> Low
func thinkingBudgetLevel(budget int) gemini.ThinkingLevel {
	switch {
	case budget <= 1024:
		return gemini.ThinkingLow
	case budget <= 8192:
		return gemini.ThinkingMedium
	default:
		return gemini.ThinkingHigh
	}
}

// responsesThinkingSettings extracts thinking level, thought-summary settings, and whether thinking level was explicitly specified for Responses API
func responsesThinkingSettings(request ResponsesRequest) (gemini.ThinkingLevel, bool, bool, error) {
	options, err := reasoningRawOptions(request.Reasoning)
	if err != nil {
		return gemini.ThinkingLow, false, false, err
	}
	options.Effort = cmp.Or(configuredEffort(request.Input), options.Effort)
	mode, err := reasoningEffortLevel(options.Effort)
	if err != nil {
		return gemini.ThinkingLow, false, false, err
	}
	explicit := strings.TrimSpace(options.Effort) != ""
	switch strings.ToLower(strings.TrimSpace(options.Summary)) {
	case "":
		includeThoughts := !strings.EqualFold(strings.TrimSpace(options.Effort), "none")
		return mode, includeThoughts, explicit, nil
	case "none":
		return mode, false, explicit, nil
	case "auto", "concise", "detailed":
		if !explicit {
			mode = unspecifiedThinkingLevel(true)
		}
		return mode, true, explicit, nil
	default:
		return gemini.ThinkingLow, false, false, fmt.Errorf("unsupported reasoning.summary %q", options.Summary)
	}
}

// configuredEffort returns the reasoning effort from the last configuration_update item in input
func configuredEffort(input json.RawMessage) string {
	var items []struct {
		Type      string `json:"type"`
		Reasoning struct {
			Effort string `json:"effort"`
		} `json:"reasoning"`
	}
	_ = json.Unmarshal(input, &items)
	effort := ""
	for _, item := range items {
		if item.Type == "configuration_update" && item.Reasoning.Effort != "" {
			effort = item.Reasoning.Effort
		}
	}
	return effort
}

// claudeThinkingSettings extracts thinking level, thought-summary settings, and whether thinking level was explicitly specified for Claude Messages; toggling thinking.type alone is not treated as an explicit level
func claudeThinkingSettings(request claude.ClaudeRequest) (gemini.ThinkingLevel, bool, bool, error) {
	if request.Thinking == nil {
		if request.OutputConfig == nil {
			return gemini.ThinkingLow, false, false, nil
		}
		mode, err := reasoningEffortLevel(request.OutputConfig.Effort)
		return mode, false, strings.TrimSpace(request.OutputConfig.Effort) != "" && err == nil, err
	}
	switch strings.ToLower(strings.TrimSpace(request.Thinking.Type)) {
	case "disabled":
		return gemini.ThinkingLow, false, false, nil
	case "enabled", "adaptive", "between_tools":
		includeThoughts := request.Thinking.Display != "omitted"
		if request.OutputConfig == nil || strings.TrimSpace(request.OutputConfig.Effort) == "" {
			if request.Thinking.BudgetTokens != nil {
				return thinkingBudgetLevel(*request.Thinking.BudgetTokens), includeThoughts, true, nil
			}
			return gemini.ThinkingHigh, includeThoughts, false, nil
		}
		mode, err := reasoningEffortLevel(request.OutputConfig.Effort)
		return mode, includeThoughts && err == nil, err == nil, err
	default:
		return gemini.ThinkingLow, false, false, fmt.Errorf("unsupported thinking.type %q", request.Thinking.Type)
	}
}

// geminiRequestThinkingSettings extracts thinking level, thought-summary settings, and whether thinking level was explicitly specified from Gemini generationConfig
func geminiRequestThinkingSettings(request GeminiGenerateContentRequest) (gemini.ThinkingLevel, bool, bool, error) {
	if len(request.GenerationConfig) == 0 || string(request.GenerationConfig) == "null" {
		return gemini.ThinkingLow, false, false, nil
	}
	var config struct {
		ThinkingConfig *geminiThinkingConfig `json:"thinkingConfig,omitempty"`
	}
	if err := json.Unmarshal(request.GenerationConfig, &config); err != nil {
		return gemini.ThinkingLow, false, false, err
	}
	if config.ThinkingConfig == nil {
		return gemini.ThinkingLow, false, false, nil
	}
	if config.ThinkingConfig.ThinkingLevel != "" && config.ThinkingConfig.ThinkingBudget != nil {
		return gemini.ThinkingLow, false, false, fmt.Errorf("thinkingLevel and thinkingBudget cannot be used together")
	}
	if config.ThinkingConfig.ThinkingLevel != "" {
		mode, err := reasoningEffortLevel(config.ThinkingConfig.ThinkingLevel)
		return mode, config.ThinkingConfig.IncludeThoughts && err == nil, strings.TrimSpace(config.ThinkingConfig.ThinkingLevel) != "" && err == nil, err
	}
	if budget := config.ThinkingConfig.ThinkingBudget; budget != nil {
		return thinkingBudgetLevel(int(*budget)), config.ThinkingConfig.IncludeThoughts && *budget != 0, true, nil
	}
	return unspecifiedThinkingLevel(config.ThinkingConfig.IncludeThoughts), config.ThinkingConfig.IncludeThoughts, false, nil
}

// unspecifiedThinkingLevel returns the web thinking level when unspecified in the request: High if thought summaries are requested, otherwise the upstream default Low
func unspecifiedThinkingLevel(includeThoughts bool) gemini.ThinkingLevel {
	if includeThoughts {
		return gemini.ThinkingHigh
	}
	return gemini.ThinkingLow
}

// modelSuffix represents thinking overrides from a trailing (value) or @think=value suffix on the model name; level 0 means no suffix
type modelSuffix struct {
	level      gemini.ThinkingLevel
	noThoughts bool
}

// StripModelSuffix strips a trailing thinking suffix from model and returns the base model ID.
func StripModelSuffix(model string) (string, error) {
	if _, err := takeModelSuffix(&model); err != nil {
		return "", err
	}
	return model, nil
}

// takeModelSuffix strips a trailing (value) or @think=value thinking suffix from model and returns its settings
func takeModelSuffix(model *string) (modelSuffix, error) {
	var value string
	if base, think, ok := strings.Cut(*model, "@think="); ok {
		*model, value = strings.TrimSpace(base), think
	} else {
		open := strings.LastIndex(*model, "(")
		if open < 0 || !strings.HasSuffix(*model, ")") {
			return modelSuffix{}, nil
		}
		*model, value = strings.TrimSpace((*model)[:open]), (*model)[open+1:len(*model)-1]
	}
	value = strings.ToLower(strings.TrimSpace(value))
	if budget, err := strconv.Atoi(value); err == nil && budget >= -1 {
		return modelSuffix{level: thinkingBudgetLevel(budget), noThoughts: budget == 0}, nil
	}
	level, err := reasoningEffortLevel(value)
	if err != nil || value == "" || value == "thinking_level_unspecified" {
		return modelSuffix{}, fmt.Errorf("model thinking suffix %q must be none, auto, minimal, low, medium, high, xhigh, max, -1, or a non-negative integer thinking budget", value)
	}
	return modelSuffix{level: level, noThoughts: value == "none"}, nil
}

// apply overrides the request-body thinking level and thought-summary setting with suffix settings
func (s modelSuffix) apply(level gemini.ThinkingLevel, includeThoughts bool) (gemini.ThinkingLevel, bool) {
	if s.level == 0 {
		return level, includeThoughts
	}
	return s.level, includeThoughts && !s.noThoughts
}
