package adapter

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/claude"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// historyKeyPrefix is the session key prefix for continuing web chats by conversation history
const historyKeyPrefix = "hist_"

// redeclareToolsThreshold is the cumulative context watermark (in tokens) at which a continued session re-attaches full tool definitions;
// Gemini Web Task mode triggers server-side auto-compaction around ~250K-280K tokens and drops the initial tool definitions, so redeclaring early prevents tool loss after compaction.
const redeclareToolsThreshold = 200_000

type clientSessionKey struct{}

// A client session isolates implicit history matching per client session without pinning new conversations to one account.
func bindClientSession(c *gin.Context, userID string) {
	if !continueSession.Load() {
		return
	}
	id := c.GetHeader("X-Claude-Code-Session-Id")
	if id == "" && len(userID) <= 1024 {
		if strings.HasPrefix(userID, "{") {
			var metadata struct {
				SessionID string `json:"session_id"`
			}
			if json.Unmarshal([]byte(userID), &metadata) == nil {
				id = metadata.SessionID
			}
		} else if strings.HasPrefix(userID, "user_") {
			if at := strings.LastIndex(userID, "_session_"); at >= 0 {
				id = userID[at+len("_session_"):]
			}
		}
	}
	session, err := uuid.Parse(id)
	if err != nil || session == uuid.Nil {
		return
	}
	ctx := c.Request.Context()
	sum := sha256.Sum256([]byte(balancer.HistoryPrincipal(ctx) + "\x00" + session.String()))
	c.Request = c.Request.WithContext(context.WithValue(ctx, clientSessionKey{}, "client_"+hex.EncodeToString(sum[:])))
}

func historyPrincipal(ctx context.Context) string {
	if clientSession, _ := ctx.Value(clientSessionKey{}).(string); clientSession != "" {
		return clientSession
	}
	return balancer.HistoryPrincipal(ctx)
}

// historyTurn represents a message participating in a history session key: role, trimmed text, and tool calls; thoughts, call IDs, and cache markers are excluded
type historyTurn struct {
	Role      string            `json:"r"`
	Text      string            `json:"t,omitempty"`
	Calls     []historyCall     `json:"c,omitempty"`
	ResultFor string            `json:"result_for,omitempty"`
	Parts     []json.RawMessage `json:"parts,omitempty"`
}

// historyCall represents a historical tool call with canonicalized JSON arguments
type historyCall struct {
	Name      string          `json:"n"`
	Arguments json.RawMessage `json:"a,omitempty"`
}

// isHistoryKey reports whether a session key was derived from conversation history
func isHistoryKey(key string) bool {
	return strings.HasPrefix(key, historyKeyPrefix)
}

func (bridge ToolBridge) historyTools() []ToolDefinition {
	if bridge.disallowsHostedTools() {
		return nil
	}
	return bridge.Definitions
}

// historyKeys returns session keys for system instruction, prompt-emitted tool definitions, and turns appended with each reply; when tool_choice is none, tool definitions are omitted; turns is encoded once
func historyKeys(principal, system string, bridge ToolBridge, turns []historyTurn, replies ...historyTurn) []string {
	tools := bridge.historyTools()
	return historyKeysWithVersion(2, principal, system, tools, tools, bridge.JSONSchema, turns, replies...)
}

// historyNormalizedKeys ignores only ephemeral tags while still distinguishing the actual tool definitions sent.
func historyNormalizedKeys(principal, system string, bridge ToolBridge, turns []historyTurn, replies ...historyTurn) []string {
	tools := bridge.historyTools()
	return historyKeysWithVersion(4, principal, stripHistoryTags(system), tools, tools, bridge.JSONSchema,
		flexibleHistoryTurns(turns), flexibleHistoryTurns(replies)...)
}

// historyFlexibleKeys returns session keys ignoring differences in tool definition lists (Version 3), allowing web chat continuation when tools are dynamically added/removed (e.g. ToolSearch) while redeclaring tools on the current turn
func historyFlexibleKeys(principal, system string, bridge ToolBridge, turns []historyTurn, replies ...historyTurn) []string {
	return historyKeysWithVersion(3, principal, stripHistoryTags(system), nil, bridge.historyTools(), bridge.JSONSchema,
		flexibleHistoryTurns(turns), flexibleHistoryTurns(replies)...)
}

var ephemeralHistoryTags = regexp.MustCompile(`(?s)<total_tokens>.*?</total_tokens>|<system-reminder>.*?</system-reminder>`)

func stripHistoryTags(text string) string {
	return strings.TrimSpace(ephemeralHistoryTags.ReplaceAllString(text, ""))
}

func flexibleHistoryTurns(turns []historyTurn) []historyTurn {
	clean := slices.Clone(turns)
	for i := range clean {
		clean[i].Text = stripHistoryTags(clean[i].Text)
		if len(clean[i].Parts) == 0 {
			continue
		}
		parts := make([]json.RawMessage, 0, len(clean[i].Parts))
		for _, raw := range clean[i].Parts {
			var part map[string]json.RawMessage
			if json.Unmarshal(raw, &part) != nil || !normalizeHistoryBlock(part, true) {
				continue
			}
			encoded, _ := json.Marshal(part)
			parts = append(parts, encoded)
		}
		clean[i].Parts = parts
	}
	return clean
}

// normalizeHistoryBlock descends through tool-result blocks, not into tool inputs.
func normalizeHistoryBlock(part map[string]json.RawMessage, stripTags bool) bool {
	delete(part, "cache_control")
	var kind string
	_ = json.Unmarshal(part["type"], &kind)
	switch kind {
	case "text", "input_text", "output_text":
		if stripTags {
			var text string
			if json.Unmarshal(part["text"], &text) == nil {
				clean := stripHistoryTags(text)
				if clean != strings.TrimSpace(text) {
					if clean == "" {
						return false
					}
					part["text"], _ = json.Marshal(clean)
				}
			}
		}
	case "tool_result":
		var content []map[string]json.RawMessage
		if json.Unmarshal(part["content"], &content) == nil && content != nil {
			content = slices.DeleteFunc(content, func(child map[string]json.RawMessage) bool {
				return !normalizeHistoryBlock(child, stripTags)
			})
			part["content"], _ = json.Marshal(content)
		} else if stripTags {
			var text string
			if json.Unmarshal(part["content"], &text) == nil {
				if clean := stripHistoryTags(text); clean != strings.TrimSpace(text) {
					part["content"], _ = json.Marshal(clean)
				}
			}
		}
	}
	return true
}

func historyKeysWithVersion(version int, principal, system string, hashedTools, defaultsTools []ToolDefinition, schema json.RawMessage, turns []historyTurn, replies ...historyTurn) []string {
	defaults := toolSchemaDefaults(defaultsTools)
	if len(defaults) > 0 {
		turns = normalizeHistoryTurns(turns, defaults)
	}
	if turns == nil {
		turns = []historyTurn{}
	}
	data, _ := json.Marshal(struct {
		Version   int              `json:"v"` // Old persisted keys did not distinguish tool result bindings.
		Principal string           `json:"p"` // Opaque authenticated namespace; never store the API key.
		System    string           `json:"s"`
		Tools     []ToolDefinition `json:"d,omitempty"`
		Schema    json.RawMessage  `json:"j,omitempty"`
		Turns     []historyTurn    `json:"m"`
	}{version, principal, strings.TrimSpace(system), hashedTools, canonicalJSON(schema), turns})
	prefix := data[:len(data)-len("]}")]
	keys := make([]string, 0, len(replies))
	for _, reply := range replies {
		if len(defaults) > 0 {
			reply = normalizeHistoryTurn(reply, defaults)
		}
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

// toolSchemaDefaults extracts top-level parameter schema properties declaring a default and their canonical JSON values, so client-echoed default values do not break history matching
func toolSchemaDefaults(tools []ToolDefinition) map[string]map[string][]byte {
	var result map[string]map[string][]byte
	for _, tool := range tools {
		if len(tool.Parameters) == 0 {
			continue
		}
		var schema struct {
			Properties map[string]map[string]json.RawMessage `json:"properties"`
		}
		if json.Unmarshal(tool.Parameters, &schema) != nil || len(schema.Properties) == 0 {
			continue
		}
		for prop, spec := range schema.Properties {
			rawDefault, ok := spec["default"]
			if !ok {
				continue
			}
			canon := canonicalDefaultJSON(rawDefault)
			if len(canon) == 0 {
				continue
			}
			if result == nil {
				result = make(map[string]map[string][]byte)
			}
			if result[tool.Name] == nil {
				result[tool.Name] = make(map[string][]byte)
			}
			result[tool.Name][prop] = canon
		}
	}
	return result
}

func canonicalDefaultJSON(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, []byte("null")) {
		return []byte("null")
	}
	return canonicalJSON(raw)
}

func normalizeHistoryTurns(turns []historyTurn, defaults map[string]map[string][]byte) []historyTurn {
	var copied []historyTurn
	for i, turn := range turns {
		normalized := normalizeHistoryTurn(turn, defaults)
		if copied != nil {
			copied[i] = normalized
			continue
		}
		if len(turn.Calls) > 0 && !historyCallsEqual(turn.Calls, normalized.Calls) {
			copied = make([]historyTurn, len(turns))
			copy(copied, turns)
			copied[i] = normalized
		}
	}
	if copied != nil {
		return copied
	}
	return turns
}

func normalizeHistoryTurn(turn historyTurn, defaults map[string]map[string][]byte) historyTurn {
	if len(turn.Calls) == 0 {
		return turn
	}
	var copied []historyCall
	for i, call := range turn.Calls {
		toolDefs := defaults[call.Name]
		if len(toolDefs) == 0 || len(call.Arguments) == 0 {
			if copied != nil {
				copied[i] = call
			}
			continue
		}
		stripped, changed := stripSchemaDefaults(call.Arguments, toolDefs)
		if !changed {
			if copied != nil {
				copied[i] = call
			}
			continue
		}
		if copied == nil {
			copied = make([]historyCall, len(turn.Calls))
			copy(copied, turn.Calls)
		}
		call.Arguments = stripped
		copied[i] = call
	}
	if copied != nil {
		turn.Calls = copied
	}
	return turn
}

func historyCallsEqual(a, b []historyCall) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !bytes.Equal(a[i].Arguments, b[i].Arguments) {
			return false
		}
	}
	return true
}

func stripSchemaDefaults(raw json.RawMessage, defaults map[string][]byte) (json.RawMessage, bool) {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) == 0 {
		return raw, false
	}
	changed := false
	for k, v := range obj {
		def, ok := defaults[k]
		if !ok {
			continue
		}
		if bytes.Equal(canonicalDefaultJSON(v), def) {
			delete(obj, k)
			changed = true
		}
	}
	if !changed {
		return raw, false
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return raw, false
	}
	return canonicalJSON(encoded), true
}

// continuedHistoryKey returns the session key for the request history up to the last assistant turn when registered to a web chat for incremental continuation, or empty otherwise or when continuation is disabled
func continuedHistoryKey(ctx context.Context, system string, bridge ToolBridge, turns []historyTurn) string {
	key, _ := continuedHistoryMatch(ctx, system, bridge, turns)
	return key
}

// continuedHistoryMatch extends continuedHistoryKey by distinguishing exact matches from matches where only tool definitions changed (toolsChanged=true)
func continuedHistoryMatch(ctx context.Context, system string, bridge ToolBridge, turns []historyTurn) (string, bool) {
	if !continueSession.Load() {
		return "", false
	}
	principal := historyPrincipal(ctx)
	for index := len(turns) - 1; index > 0; index-- {
		if turns[index].Role != "assistant" {
			continue
		}
		key := historyKeys(principal, system, bridge, turns[:index], turns[index])[0]
		if _, ok := conversations.lookup(key, false); ok {
			return key, false
		}
		normalized := historyNormalizedKeys(principal, system, bridge, turns[:index], turns[index])[0]
		if _, ok := conversations.lookup(normalized, false); ok {
			return normalized, false
		}
		// Tool-less compaction requests must not take over a web chat still using tools via the tool-ignoring v3 key.
		flexKey := historyFlexibleKeys(principal, system, bridge, turns[:index], turns[index])[0]
		if _, ok := conversations.lookup(flexKey, len(bridge.historyTools()) == 0); ok {
			return flexKey, true
		}
		if index == len(turns)-1 {
			continue
		}
		return "", false
	}
	return "", false
}

// historyToolsDeclared reports whether a continued turn can omit JSON tool definitions and refer to earlier ones;
// full tool definitions must be redeclared whenever tool definitions changed or cumulative context reaches the server-side compaction threshold.
func historyToolsDeclared(continuation bool, sessionKey string, toolsChanged bool) bool {
	if !continuation || !isHistoryKey(sessionKey) || toolsChanged {
		return false
	}
	if _, _, contextTokens, ok := conversations.get(sessionKey); ok && contextTokens >= redeclareToolsThreshold {
		return false
	}
	return true
}

// rememberHistory registers session keys for request history plus the current reply to the web chat so stateless clients can continue on the next turn; registers variants for each rendering the client might echo back (projection is nil for non-streaming); no-op when turns is empty or continuation is disabled
func rememberHistory(ctx context.Context, pool *balancer.AccountPool, result generationResult, system string, bridge ToolBridge, turns []historyTurn, projection *streamProjection) {
	if len(turns) == 0 || !continueSession.Load() {
		return
	}
	entry, ok := conversations.lookup(result.ResponseID, false)
	if !ok {
		return
	}
	state, accountID, contextTokens, toolTokens := gemini.NewConversationStateFrom(entry.snapshot), entry.accountID, entry.contextTokens, entry.toolTokens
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
	principal := historyPrincipal(ctx)
	keys := historyKeys(principal, system, bridge, turns, replies...)
	keys = append(keys, historyNormalizedKeys(principal, system, bridge, turns, replies...)...)
	allKeys := append(keys, historyFlexibleKeys(principal, system, bridge, turns, replies...)...)
	conversations.putEntry(conversationEntry{
		snapshot: state.Snapshot(), accountID: accountID, contextTokens: contextTokens, toolTokens: toolTokens, hasTools: len(bridge.historyTools()) > 0,
	}, nil, allKeys...)
	for _, key := range allKeys {
		pool.BindSession(key, accountID)
	}
}

// structuredHistoryTexts returns the history text representations for replies with media or code: Gemini structured parts (inlineData, code execution), Responses image_generation_call, and for streams where text was emitted before media/code arrived, the client-visible Markdown text and Gemini parts (emitted text plus tail)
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

// Call IDs are transient: bind each result to its call's position in the entire
// visible history. Human-readable tool labels repeat in different turns.
type historyBindings struct {
	next int
	byID map[string]int
}

func (b *historyBindings) add(id string) {
	b.next++
	if id != "" {
		if b.byID == nil {
			b.byID = make(map[string]int)
		}
		b.byID[id] = b.next
	}
}

func (b *historyBindings) target(id, name string) string {
	if n, ok := b.byID[id]; ok {
		return "call:" + strconv.Itoa(n)
	}
	return "unresolved:" + cmp.Or(id, name)
}

// chatHistoryTurns converts Chat and Responses messages into history session key turns
func chatHistoryTurns(messages []ChatMessage) []historyTurn {
	turns := make([]historyTurn, 0, len(messages))
	var bindings historyBindings
	for _, message := range messages {
		turn := historyTurn{Role: transcriptRole(message.Role)}
		turn.Text, turn.Calls, turn.Parts = historyContent(message.Content, &bindings)
		if turn.Role == "tool" {
			turn.ResultFor = bindings.target(message.ToolCallID, message.Name)
		} else {
			turn.Text = speakerText(message.Name, cmp.Or(turn.Text, message.Refusal))
		}
		for _, item := range message.TranscriptItems {
			turn.Parts = append(turn.Parts, canonicalJSON(item))
		}
		for _, call := range message.ToolCalls {
			bindings.add(call.ID)
			turn.Calls = append(turn.Calls, historyCall{Name: call.Function.Name, Arguments: canonicalJSON(json.RawMessage(call.Function.Arguments))})
		}
		turns = appendHistoryTurn(turns, turn)
	}
	return turns
}

// responsesHistoryTurns converts a Responses input payload into history session key turns, returning nil if conversion fails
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

// claudeHistoryTurns converts Anthropic messages into history session key turns
func claudeHistoryTurns(messages []claude.Message) []historyTurn {
	turns := make([]historyTurn, 0, len(messages))
	var bindings historyBindings
	for _, message := range messages {
		turn := historyTurn{Role: transcriptRole(message.Role)}
		turn.Text, turn.Calls, turn.Parts = historyContent(message.Content, &bindings)
		turns = appendHistoryTurn(turns, turn)
	}
	return turns
}

// geminiHistoryTurns converts Gemini contents into history session key turns: thoughts and signatures are skipped, function calls use name and canonical arguments, other non-text parts use JSON, and consecutive model contents are merged into one turn matching google-genai SDK chat chunk recording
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

// geminiSystemText returns the text content of systemInstruction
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

// appendHistoryTurn appends a turn, merging consecutive assistant turns into one to match Responses splitting thoughts, text, and function calls into separate items
func appendHistoryTurn(turns []historyTurn, turn historyTurn) []historyTurn {
	if len(turns) == 0 || turn.Role != "assistant" || turns[len(turns)-1].Role != "assistant" || len(turn.Parts) != 0 || len(turns[len(turns)-1].Parts) != 0 {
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

// historyContent normalizes text and calls; result-bearing messages retain ordered typed blocks.
func historyContent(raw json.RawMessage, bindings *historyBindings) (string, []historyCall, []json.RawMessage) {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return strings.TrimSpace(text), nil, nil
	}
	var parts []map[string]json.RawMessage
	if json.Unmarshal(raw, &parts) != nil {
		return strings.TrimSpace(string(canonicalJSON(raw))), nil, nil
	}
	var builder strings.Builder
	var calls []historyCall
	hasResults := false
	for _, part := range parts {
		var partType string
		_ = json.Unmarshal(part["type"], &partType)
		switch partType {
		case "thinking", "redacted_thinking", "server_tool_use", "web_search_tool_result":
		case "text", "input_text", "output_text":
			var value string
			_ = json.Unmarshal(part["text"], &value)
			writeTextSegment(&builder, value)
		case "tool_use":
			var id, name string
			_ = json.Unmarshal(part["id"], &id)
			bindings.add(id)
			_ = json.Unmarshal(part["name"], &name)
			calls = append(calls, historyCall{Name: name, Arguments: canonicalJSON(part["input"])})
		case "tool_result":
			hasResults = true
			var id string
			_ = json.Unmarshal(part["tool_use_id"], &id)
			part["tool_use_id"], _ = json.Marshal(bindings.target(id, ""))
		default:
			delete(part, "cache_control")
			encoded, _ := json.Marshal(part)
			builder.Write(encoded)
		}
	}
	if hasResults {
		// A result is neither user text nor the concatenation of neighboring results.
		// Keep order, content, failure state and the resolved call (not a transient ID).
		var blocks []json.RawMessage
		for _, part := range parts {
			var typ string
			_ = json.Unmarshal(part["type"], &typ)
			if typ == "thinking" || typ == "redacted_thinking" {
				continue
			}
			normalizeHistoryBlock(part, false)
			if typ == "tool_use" {
				delete(part, "id")
			}
			encoded, _ := json.Marshal(part)
			blocks = append(blocks, canonicalJSON(encoded))
		}
		return "", nil, blocks
	}
	return strings.TrimSpace(builder.String()), calls, nil
}

// normalizeInlineData lowercases inline data MIME types and normalizes data URLs and URL-safe or unpadded Base64 into standard Base64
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

// canonicalBase64 converts URL-safe, unpadded, or whitespace-containing Base64 to standard Base64, returning standard Base64 unchanged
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

// canonicalJSON returns JSON with keys sorted lexicographically, or nil for invalid or null JSON
func canonicalJSON(raw json.RawMessage) json.RawMessage {
	var value interface{}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber() // float64 would alias adjacent integer IDs above 2^53.
	if !json.Valid(raw) || decoder.Decode(&value) != nil || value == nil {
		return nil
	}
	encoded, _ := json.Marshal(value)
	return encoded
}
