package adapter

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/claude"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/gin-gonic/gin"
)

// historyKeyPrefix is the session key prefix used to continue web conversations by conversation history
const historyKeyPrefix = "hist_"

// historyTurn is a message participating in a history session key: role, trimmed text, and tool calls; thinking, call IDs, and cache markers are excluded
type historyTurn struct {
	Role  string        `json:"r"`
	Text  string        `json:"t,omitempty"`
	Calls []historyCall `json:"c,omitempty"`
}

// historyCall is a tool call in history with canonicalized JSON arguments
type historyCall struct {
	Name      string          `json:"n"`
	Arguments json.RawMessage `json:"a,omitempty"`
}

// isHistoryKey reports whether a session key was derived from conversation history
func isHistoryKey(key string) bool {
	return strings.HasPrefix(key, historyKeyPrefix)
}

// historyKeys returns session keys for system instruction, prompt tool definitions, and turns appended with each reply; tool definitions are omitted when tool_choice is none, and turns are encoded once
func historyKeys(system string, bridge ToolBridge, turns []historyTurn, replies ...historyTurn) []string {
	tools := bridge.Definitions
	if bridge.disallowsHostedTools() {
		tools = nil
	}
	if turns == nil {
		turns = []historyTurn{}
	}
	data, _ := json.Marshal(struct {
		System string           `json:"s"`
		Tools  []ToolDefinition `json:"d,omitempty"`
		Schema json.RawMessage  `json:"j,omitempty"`
		Turns  []historyTurn    `json:"m"`
	}{strings.TrimSpace(system), tools, canonicalJSON(bridge.JSONSchema), turns})
	prefix := data[:len(data)-len("]}")]
	keys := make([]string, 0, len(replies))
	for _, reply := range replies {
		encoded, _ := json.Marshal(reply)
		hash := sha256.New()
		hash.Write(prefix)
		if len(turns) > 0 {
			hash.Write([]byte(","))
		}
		hash.Write(encoded)
		hash.Write([]byte("]}"))
		keys = append(keys, historyKeyPrefix+hex.EncodeToString(hash.Sum(nil)[:16]))
	}
	return keys
}

// continuedHistoryKey returns the session key up to the last assistant turn if registered to a web conversation for incremental continuation, or empty otherwise or when continuation is disabled
func continuedHistoryKey(system string, bridge ToolBridge, turns []historyTurn) string {
	if !continueSession.Load() {
		return ""
	}
	for index := len(turns) - 2; index > 0; index-- {
		if turns[index].Role != "assistant" {
			continue
		}
		key := historyKeys(system, bridge, turns[:index], turns[index])[0]
		if _, _, _, ok := conversations.get(key); ok {
			return key
		}
		return ""
	}
	return ""
}

// rememberHistory registers session keys combining the request history and this turn's reply to the web conversation so clients without session IDs can continue on the next turn; registers all client-rendered forms (projection for streaming, nil for non-streaming), and skips when turns is empty or continuation is disabled
func rememberHistory(pool *balancer.AccountPool, result generationResult, system string, bridge ToolBridge, turns []historyTurn, projection *streamProjection) {
	if len(turns) == 0 || !continueSession.Load() {
		return
	}
	state, accountID, contextTokens, ok := conversations.get(result.ResponseID)
	if !ok {
		return
	}
	primary := result.Accumulator.Primary()
	content, calls, err := bridge.truncated(result.Truncated).Parse(primary.Text)
	if err != nil {
		return
	}
	reply := historyTurn{Role: "assistant"}
	for _, call := range calls {
		reply.Calls = append(reply.Calls, historyCall{Name: call.Name, Arguments: canonicalJSON(call.Arguments)})
	}
	rendered := renderCandidateMarkdown(content, primary, 0)
	seen := make(map[string]struct{}, 6)
	var replies []historyTurn
	addReply := func(text string) {
		trimmed := strings.TrimSpace(text)
		if _, exists := seen[trimmed]; exists {
			return
		}
		seen[trimmed] = struct{}{}
		item := reply
		item.Text = trimmed
		replies = append(replies, item)
	}
	for _, text := range []string{content, rendered, renderCitationMarkdown(rendered, primary.Citations)} {
		addReply(text)
	}
	for _, text := range structuredHistoryTexts(content, primary, projection) {
		addReply(text)
	}
	keys := historyKeys(system, bridge, turns, replies...)
	conversations.put(state, accountID, contextTokens, keys...)
	for _, key := range keys {
		pool.BindSession(key, accountID)
	}
}

// structuredHistoryTexts returns historical text forms corresponding to replies with media or code: Gemini structured parts (inlineData, code execution), Responses image_generation_call, and streaming Markdown/Gemini parts when text was emitted before media or code arrived
func structuredHistoryTexts(content string, primary CandidateOutput, projection *streamProjection) []string {
	if len(primary.Media) == 0 && len(primary.Codes) == 0 {
		return nil
	}
	parts := geminiStructuredParts(content, primary)
	texts := []string{geminiHistoryTurns([]GeminiContent{{Role: "model", Parts: parts}})[0].Text}
	if projection != nil && projection.textRunes > 0 {
		sent := projection.sentText.String()
		texts = append(texts, sent+renderCandidateMarkdown(content, primary, projection.textRunes))
		output := make([]gin.H, 0, len(parts))
		for _, part := range parts {
			output = append(output, geminiOutputPart(part))
		}
		tail := projectGeminiStreamTail(gin.H{"candidates": []gin.H{{"content": gin.H{"parts": output}}}}, projection)
		encoded, _ := json.Marshal(append([]gin.H{{"text": sent}}, geminiResponseParts(tail)...))
		var received []GeminiPart
		_ = json.Unmarshal(encoded, &received)
		texts = append(texts, geminiHistoryTurns([]GeminiContent{{Role: "model", Parts: received}})[0].Text)
	}
	if hasGeneratedImage(primary) {
		var messages []ChatMessage
		for _, media := range primary.Media {
			if media.Type != gemini.MediaGeneratedImage {
				continue
			}
			_, data, ok := splitDataURL(media.URL)
			if !ok {
				continue
			}
			raw, err := responseImageContent(data)
			if err != nil {
				continue
			}
			messages = append(messages, ChatMessage{Role: "assistant", Content: raw})
		}
		if text := renderCandidateMarkdown(content, responsesMarkdownOutput(primary), 0); strings.TrimSpace(text) != "" {
			encoded, _ := json.Marshal(text)
			messages = append(messages, ChatMessage{Role: "assistant", Content: encoded})
		}
		if turns := chatHistoryTurns(messages); len(turns) > 0 {
			texts = append(texts, turns[0].Text)
		}
	}
	return texts
}

// chatHistoryTurns converts Chat and Responses messages into a sequence of history session-key turns
func chatHistoryTurns(messages []ChatMessage) []historyTurn {
	turns := make([]historyTurn, 0, len(messages))
	for _, message := range messages {
		turn := historyTurn{Role: transcriptRole(message.Role), Text: historyText(message.Content)}
		if turn.Role != "tool" {
			turn.Text = speakerText(message.Name, turn.Text)
		}
		for _, call := range message.ToolCalls {
			turn.Calls = append(turn.Calls, historyCall{Name: call.Function.Name, Arguments: canonicalJSON(json.RawMessage(call.Function.Arguments))})
		}
		turns = appendHistoryTurn(turns, turn)
	}
	return turns
}

// responsesHistoryTurns converts Responses input into a sequence of history session-key turns, returning nil on conversion failure
func responsesHistoryTurns(raw json.RawMessage) []historyTurn {
	input, err := expandCompaction(raw)
	if err != nil {
		return nil
	}
	messages, err := responsesMessages(input, nil)
	if err != nil {
		return nil
	}
	return chatHistoryTurns(messages)
}

// claudeHistoryTurns converts Anthropic messages into a sequence of history session-key turns
func claudeHistoryTurns(messages []claude.Message) []historyTurn {
	turns := make([]historyTurn, 0, len(messages))
	for _, message := range messages {
		turn := historyTurn{Role: transcriptRole(message.Role)}
		turn.Text, turn.Calls = historyContent(message.Content)
		turns = appendHistoryTurn(turns, turn)
	}
	return turns
}

// geminiHistoryTurns converts Gemini contents into history session-key turns: skips thoughts/signatures, records functionCall names and canonical args, JSON-encodes other non-text parts, and merges consecutive model contents into one turn to match google-genai SDK chat chunk recording
func geminiHistoryTurns(contents []GeminiContent) []historyTurn {
	turns := make([]historyTurn, 0, len(contents))
	for _, content := range contents {
		role := transcriptRole(content.Role)
		if role != "assistant" || len(turns) == 0 || turns[len(turns)-1].Role != "assistant" {
			turns = append(turns, historyTurn{Role: role})
		}
		turn := &turns[len(turns)-1]
		for _, part := range content.Parts {
			if part.Thought {
				continue
			}
			turn.Text += part.Text
			if part.FunctionCall != nil {
				arguments, _ := json.Marshal(part.FunctionCall.Args)
				turn.Calls = append(turn.Calls, historyCall{Name: part.FunctionCall.Name, Arguments: canonicalJSON(arguments)})
			}
			rest := part
			rest.Text, rest.ThoughtSignature, rest.FunctionCall = "", "", nil
			if rest.InlineData != nil {
				mimeType, data := normalizeInlineData(rest.InlineData.MimeType, rest.InlineData.Data)
				rest.InlineData = &GeminiInlineData{MimeType: mimeType, Data: data}
			}
			if encoded, _ := json.Marshal(rest); string(encoded) != "{}" {
				turn.Text += string(encoded)
			}
		}
	}
	for index := range turns {
		turns[index].Text = strings.TrimSpace(turns[index].Text)
	}
	return turns
}

// geminiSystemText returns the text from systemInstruction
func geminiSystemText(instruction *GeminiContent) string {
	if instruction == nil {
		return ""
	}
	var text strings.Builder
	for _, part := range instruction.Parts {
		text.WriteString(part.Text)
	}
	return text.String()
}

// appendHistoryTurn appends a turn, merging consecutive assistant messages into one turn to match Responses splitting thinking, text, and each function call into separate items
func appendHistoryTurn(turns []historyTurn, turn historyTurn) []historyTurn {
	if len(turns) == 0 || turn.Role != "assistant" || turns[len(turns)-1].Role != "assistant" {
		return append(turns, turn)
	}
	last := &turns[len(turns)-1]
	if last.Text != "" && turn.Text != "" {
		last.Text += "\n"
	}
	last.Text += turn.Text
	last.Calls = append(last.Calls, turn.Calls...)
	return turns
}

// historyText returns the text content of a message, appending any tool calls found in a content array
func historyText(raw json.RawMessage) string {
	text, calls := historyContent(raw)
	for _, call := range calls {
		text += call.Name + string(call.Arguments)
	}
	return text
}

// historyContent returns message text and tool calls: strings verbatim; content arrays concatenate text and tool results, extract tool_use name and canonical input, skip thinking and server tool blocks, and canonicalize other items without cache_control
func historyContent(raw json.RawMessage) (string, []historyCall) {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return strings.TrimSpace(text), nil
	}
	var parts []map[string]json.RawMessage
	if json.Unmarshal(raw, &parts) != nil {
		return strings.TrimSpace(string(canonicalJSON(raw))), nil
	}
	var builder strings.Builder
	var calls []historyCall
	for _, part := range parts {
		var partType string
		_ = json.Unmarshal(part["type"], &partType)
		switch partType {
		case "thinking", "redacted_thinking", "server_tool_use", "web_search_tool_result":
		case "text", "input_text", "output_text":
			var value string
			_ = json.Unmarshal(part["text"], &value)
			builder.WriteString(value)
		case "tool_use":
			var name string
			_ = json.Unmarshal(part["name"], &name)
			calls = append(calls, historyCall{Name: name, Arguments: canonicalJSON(part["input"])})
		case "tool_result":
			builder.WriteString(historyText(part["content"]))
		default:
			delete(part, "cache_control")
			encoded, _ := json.Marshal(part)
			builder.Write(encoded)
		}
	}
	return strings.TrimSpace(builder.String()), calls
}

// normalizeInlineData lowercases inline data MIME types and normalizes data URLs, URL-safe base64, or unpadded base64 into standard base64
func normalizeInlineData(mimeType, data string) (string, string) {
	if dataMime, payload, ok := splitDataURL(data); ok {
		if strings.TrimSpace(mimeType) == "" {
			mimeType = dataMime
		}
		data = payload
	}
	mimeType = strings.ToLower(strings.TrimSpace(mimeType))
	return mimeType, canonicalBase64(data)
}

// canonicalBase64 converts URL-safe, unpadded, or whitespace-padded base64 into standard base64, returning standard base64 unchanged
func canonicalBase64(value string) string {
	if value == "" {
		return ""
	}
	if len(value)%4 == 0 && !strings.ContainsAny(value, "-_ \t\r\n") {
		return value
	}
	decoded, err := decodeBase64(value)
	if err != nil {
		return strings.TrimSpace(value)
	}
	return base64.StdEncoding.EncodeToString(decoded)
}

// canonicalJSON returns JSON with keys sorted lexicographically, or nil for invalid or null values
func canonicalJSON(raw json.RawMessage) json.RawMessage {
	var value interface{}
	if len(raw) == 0 || json.Unmarshal(raw, &value) != nil || value == nil {
		return nil
	}
	encoded, _ := json.Marshal(value)
	return encoded
}
