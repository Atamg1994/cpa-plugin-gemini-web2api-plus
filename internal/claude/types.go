package claude

import (
	"encoding/json"
	"strings"
)

type ClaudeRequest struct {
	Model              string          `json:"model"`
	Messages           []Message       `json:"messages"`
	System             json.RawMessage `json:"system,omitempty"`
	Tools              []Tool          `json:"tools,omitempty"`
	ToolChoice         json.RawMessage `json:"tool_choice,omitempty"`
	Stream             bool            `json:"stream"`
	MaxTokens          *int            `json:"max_tokens,omitempty"`
	StopSequences      []string        `json:"stop_sequences,omitempty"`
	Temperature        *float64        `json:"temperature,omitempty"`
	TopP               *float64        `json:"top_p,omitempty"`
	TopK               *int            `json:"top_k,omitempty"`
	Thinking           *ThinkingConfig `json:"thinking,omitempty"`
	OutputConfig       *OutputConfig   `json:"output_config,omitempty"`
	OutputFormat       *OutputFormat   `json:"output_format,omitempty"`
	ConversationID     string          `json:"conversation_id,omitempty"`
	PreviousResponseID string          `json:"previous_response_id,omitempty"`
	// ContextManagement is the context editing policy executed locally by this service.
	ContextManagement *ContextManagement `json:"context_management,omitempty"`
}

// ContextManagement holds context editing strategies for context_management.
type ContextManagement struct {
	Edits []ContextEdit `json:"edits"`
}

// ContextEdit represents a single context edit strategy, with fields used according to type.
type ContextEdit struct {
	Type                 string          `json:"type"`
	Trigger              *EditAmount     `json:"trigger"`
	Keep                 json.RawMessage `json:"keep"`
	ClearAtLeast         *EditAmount     `json:"clear_at_least"`
	ExcludeTools         []string        `json:"exclude_tools"`
	ClearToolInputs      json.RawMessage `json:"clear_tool_inputs"`
	PauseAfterCompaction bool            `json:"pause_after_compaction"`
	Instructions         string          `json:"instructions"`
}

// EditAmount specifies the type and value for trigger, keep, and clear_at_least thresholds.
type EditAmount struct {
	Type  string `json:"type"`
	Value int    `json:"value"`
}

type ThinkingConfig struct {
	Type         string `json:"type"`
	BudgetTokens *int   `json:"budget_tokens,omitempty"`
	Display      string `json:"display,omitempty"`
}

// OutputConfig holds Claude effort and structured output configuration.
type OutputConfig struct {
	Effort string        `json:"effort,omitempty"`
	Format *OutputFormat `json:"format,omitempty"`
}

// OutputFormat specifies the structured output schema for output_config.format and beta output_format.
type OutputFormat struct {
	Type   string          `json:"type"`
	Schema json.RawMessage `json:"schema"`
}

type Message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type ContentBlock struct {
	Type      string                  `json:"type"`
	Text      string                  `json:"text,omitempty"`
	Thinking  string                  `json:"thinking,omitempty"`
	Signature string                  `json:"signature,omitempty"`
	ID        string                  `json:"id,omitempty"`
	Name      string                  `json:"name,omitempty"`
	Input     *map[string]interface{} `json:"input,omitempty"`
	ToolUseID string                  `json:"tool_use_id,omitempty"`
	Content   json.RawMessage         `json:"content,omitempty"`
	IsError   *bool                   `json:"is_error,omitempty"`
	Citations []map[string]any        `json:"citations,omitempty"`
	// EncryptedContent holds encrypted content for compaction blocks, written as null by this service.
	EncryptedContent json.RawMessage `json:"encrypted_content,omitempty"`
}

type Tool struct {
	Type        *string         `json:"type,omitempty"`
	Name        *string         `json:"name,omitempty"`
	Description *string         `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema,omitempty"`
	// DisplayWidthPx, DisplayHeightPx, and EnableZoom configure screen dimensions and zoom for the computer tool.
	DisplayWidthPx  int  `json:"display_width_px,omitempty"`
	DisplayHeightPx int  `json:"display_height_px,omitempty"`
	EnableZoom      bool `json:"enable_zoom,omitempty"`
	// MaxUses caps how many times a server tool can be invoked in a single request.
	MaxUses int `json:"max_uses,omitempty"`
	// AllowedDomains and BlockedDomains filter domains for web_search and web_fetch tools.
	AllowedDomains []string `json:"allowed_domains,omitempty"`
	BlockedDomains []string `json:"blocked_domains,omitempty"`
	// UserLocation sets the user location used by the web_search tool.
	UserLocation json.RawMessage `json:"user_location,omitempty"`
}

func (t Tool) IsWebSearch() bool {
	if t.Type != nil && strings.HasPrefix(*t.Type, "web_search") {
		return true
	}
	if t.Name != nil && (*t.Name == "web_search" || *t.Name == "google_search") && len(t.InputSchema) == 0 {
		return true
	}
	return false
}

type ClaudeResponse struct {
	ID           string         `json:"id"`
	Type         string         `json:"type"`
	Role         string         `json:"role"`
	Content      []ContentBlock `json:"content"`
	Model        string         `json:"model"`
	StopReason   string         `json:"stop_reason"`
	StopSequence *string        `json:"stop_sequence"`
	Usage        *Usage         `json:"usage,omitempty"`
	// ContextManagement holds edits applied when the request includes context_management.
	ContextManagement map[string]any `json:"context_management,omitempty"`
	ConversationID    string         `json:"conversation_id,omitempty"`
	// ProviderModel is the actual upstream model ID that answered.
	ProviderModel string `json:"provider_model,omitempty"`
}

type Usage struct {
	InputTokens              int            `json:"input_tokens"`
	CacheCreationInputTokens *int           `json:"cache_creation_input_tokens,omitempty"`
	CacheReadInputTokens     *int           `json:"cache_read_input_tokens,omitempty"`
	OutputTokens             int            `json:"output_tokens"`
	ServerToolUse            *ServerToolUse `json:"server_tool_use,omitempty"`
	// Iterations tracks per-sample usage for compaction and response when the request includes compact_20260112.
	Iterations []map[string]any `json:"iterations,omitempty"`
}

// ServerToolUse counts invocations of server-side tools.
type ServerToolUse struct {
	WebSearchRequests int `json:"web_search_requests"`
	WebFetchRequests  int `json:"web_fetch_requests"`
}

func ParseMessageContent(raw json.RawMessage) ([]ContentBlock, string, error) {
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return nil, str, nil
	}

	var blocks []ContentBlock
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return nil, "", err
	}
	return blocks, "", nil
}

func ParseSystemPrompt(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}

	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return str, nil
	}

	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &blocks); err != nil {
		return "", err
	}

	var result string
	for _, b := range blocks {
		if b.Type == "text" {
			result += b.Text + "\n"
		}
	}
	return result, nil
}
