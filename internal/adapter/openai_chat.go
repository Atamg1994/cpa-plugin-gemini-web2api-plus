package adapter

import (
	"cmp"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/fieldorder"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/streamio"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
	"github.com/gin-gonic/gin"
)

// ChatMessage represents an OpenAI Chat message
type ChatMessage struct {
	Role            string            `json:"role"`
	Content         json.RawMessage   `json:"content"`
	Name            string            `json:"name,omitempty"`
	ToolCallID      string            `json:"tool_call_id,omitempty"`
	ToolCalls       []OpenAIToolCall  `json:"tool_calls,omitempty"`
	FunctionCall    *OpenAIFunction   `json:"function_call,omitempty"`
	Refusal         string            `json:"refusal,omitempty"`
	TranscriptItems []json.RawMessage `json:"-"`
}

// OpenAIToolCall represents an OpenAI function tool call
type OpenAIToolCall struct {
	ID       string            `json:"id"`
	Type     string            `json:"type"`
	Function OpenAIFunction    `json:"function"`
	Custom   *OpenAICustomCall `json:"custom,omitempty"`
}

// OpenAICustomCall holds the name and raw input of a custom tool call
type OpenAICustomCall struct {
	Name  string `json:"name"`
	Input string `json:"input"`
}

// OpenAIFunction holds the name and arguments of a function call, also used for legacy function_call
type OpenAIFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// OpenAITool represents an OpenAI tool definition
type OpenAITool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
	Custom struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		Format      json.RawMessage `json:"format,omitempty"`
	} `json:"custom"`
}

// ChatRequest represents an OpenAI Chat Completions request
type ChatRequest struct {
	Messages            []ChatMessage      `json:"messages"`
	Stream              bool               `json:"stream"`
	StreamOptions       *ChatStreamOptions `json:"stream_options,omitempty"`
	Model               string             `json:"model"`
	Tools               []OpenAITool       `json:"tools,omitempty"`
	ToolChoice          json.RawMessage    `json:"tool_choice,omitempty"`
	Functions           json.RawMessage    `json:"functions,omitempty"`
	FunctionCall        json.RawMessage    `json:"function_call,omitempty"`
	ParallelToolCalls   *bool              `json:"parallel_tool_calls,omitempty"`
	ResponseFormat      json.RawMessage    `json:"response_format,omitempty"`
	ReasoningEffort     string             `json:"reasoning_effort,omitempty"`
	Reasoning           json.RawMessage    `json:"reasoning,omitempty"`
	IncludeReasoning    *bool              `json:"include_reasoning,omitempty"`
	ConversationID      string             `json:"conversation_id,omitempty"`
	PreviousResponseID  string             `json:"previous_response_id,omitempty"`
	MaxTokens           *int               `json:"max_tokens,omitempty"`
	MaxCompletionTokens *int               `json:"max_completion_tokens,omitempty"`
	Temperature         *float64           `json:"temperature,omitempty"`
	TopP                *float64           `json:"top_p,omitempty"`
	Stop                json.RawMessage    `json:"stop,omitempty"`
	PresencePenalty     *float64           `json:"presence_penalty,omitempty"`
	FrequencyPenalty    *float64           `json:"frequency_penalty,omitempty"`
	Seed                *int               `json:"seed,omitempty"`
	N                   *int               `json:"n,omitempty"`
	WebSearchOptions    json.RawMessage    `json:"web_search_options,omitempty"`
	Audio               *ChatAudioOptions  `json:"audio,omitempty"`
	ExtraBody           ChatExtraBody      `json:"extra_body,omitempty"`
	legacyFunctions     bool
	// TruncateTo, when > 0, drops oldest turns whenever prompt tokens exceed this limit
	TruncateTo int `json:"-"`
}

// ChatExtraBody holds extra_body extensions for the Gemini OpenAI compatibility layer
type ChatExtraBody struct {
	Google struct {
		ThinkingConfig *ChatThinkingConfig `json:"thinking_config"`
	} `json:"google"`
}

// ChatThinkingConfig represents extra_body.google.thinking_config
type ChatThinkingConfig struct {
	ThinkingLevel   string `json:"thinking_level"`
	ThinkingBudget  *int   `json:"thinking_budget"`
	IncludeThoughts *bool  `json:"include_thoughts"`
}

// ChatAudioOptions holds audio output options for OpenAI Chat
type ChatAudioOptions struct {
	Format string `json:"format"`
	Voice  string `json:"voice"`
}

// ChatStreamOptions holds stream options for OpenAI Chat
type ChatStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// ChatCompletionHandler handles OpenAI Chat Completions
func ChatCompletionHandler(pool *balancer.AccountPool) gin.HandlerFunc {
	return func(c *gin.Context) {
		var request ChatRequest
		err := decodeRequest(c, &request)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		suffix, err := takeModelSuffix(&request.Model)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if err := request.mergeLegacyFunctions(); err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		request.customCallsAsFunctions()
		logging.FromContext(c.Request.Context()).Begin("chat", request.Model, request.Stream, len(request.Messages), len(request.Tools))
		bindScope(c, pool, request.Model)
		if request.Model == "" || len(request.Messages) == 0 {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "model and messages are required")
			return
		}
		n, ok := choiceCount(c, request.N)
		if !ok {
			return
		}
		if err := continuationInputError("previous_response_id", request.PreviousResponseID, "conversation_id", request.ConversationID, "X-Conversation-ID", c.GetHeader("X-Conversation-ID")); err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		sessionKey := conversationKey(request.PreviousResponseID, request.ConversationID, c.GetHeader("X-Conversation-ID"))
		if n > 1 && sessionKey != "" {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "n > 1 cannot be used with explicit session continuation; set n=1 or omit continuation IDs and send full history")
			return
		}
		if n == 1 && sessionKey == "" {
			bindClientSession(c, "")
		}
		if err := awaitModel(c, pool, request.Model); err != nil {
			writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
			return
		}
		thinkingLevel, includeThoughts, thinkingExplicit, err := openAIChatThinkingSettings(request)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		thinkingLevel, includeThoughts = suffix.apply(thinkingLevel, includeThoughts)
		thinkingExplicit = thinkingExplicit || suffix.level != 0

		unsupported := unsupportedChatParameters(request)
		setUnsupportedParameters(c, unsupported)
		bridge, err := openAIToolBridge(request)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}

		var turns []historyTurn
		var toolsChanged bool
		if sessionKey == "" {
			turns = chatHistoryTurns(request.Messages)
			sessionKey, toolsChanged = continuedHistoryMatch(c.Request.Context(), "", bridge, turns)
		}
		policy := previousResponsePolicy(request.PreviousResponseID)
		responseID := "chatcmpl_" + rand.Text()
		created := time.Now().Unix()

		generate := func(choice int, onEvent func(gemini.Event) error, projection *streamProjection) (generationResult, error) {
			key, keyPolicy := sessionKey, policy
			if choice > 0 {
				key, keyPolicy = "", sessionCreate
			}
			result, accountID, err := runGeneration(
				c.Request.Context(), pool, key, keyPolicy, request.Model, choiceSessionResponseID(responseID, choice), generationMedia{thinkingExplicit: thinkingExplicit}, thinkingLevel, bridge,
				func(client *gemini.Client, continuation bool) (string, []gemini.FileData, error) {
					return buildOpenAIChatPrompt(c, client, request, continuation, bridge.declared(historyToolsDeclared(continuation, key, toolsChanged)))
				},
				onEvent, projection,
			)
			c.Set("account_id", accountID)
			return result, err
		}
		var usage *gemini.Usage

		if request.Stream {
			setSSEHeaders(c)
			stream, stop := holdStream(c, openAIKeepalive)
			defer stop()
			streamModel := publicModelID(pool, request.Model)
			for choice := range n {
				roleSent := false
				writeRole := func() error {
					if roleSent {
						return nil
					}
					roleSent = true
					return writeOpenAIRole(c.Writer, responseID, created, streamModel, choice)
				}
				if err := writeRole(); err != nil {
					return
				}
				projection := newStreamProjection(bridge, includeThoughts)
				result, err := generate(choice,
					func(event gemini.Event) error {
						return projection.project(event, func(event gemini.Event) error {
							stream.release()
							if err := writeRole(); err != nil {
								return err
							}
							delta := gin.H{"content": event.Delta}
							if event.Kind == gemini.EventThought {
								delta = gin.H{"reasoning_content": event.Delta}
							}
							return writeOpenAIDelta(c.Writer, responseID, created, streamModel, choice, delta)
						})
					},
					projection,
				)
				if err != nil {
					if stream.reject() {
						writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
					} else {
						_ = writeOpenAIStreamError(c.Writer, upstreamStatus(err), openAIUpstreamCode(err), streamFailure(c, err))
					}
					return
				}
				streamModel = result.Model
				if err := inlineResultMedia(c.Request.Context(), &result); err != nil {
					if stream.reject() {
						writeOpenAIError(c, http.StatusBadGateway, "media_download_error", err.Error())
					} else {
						_ = writeOpenAIStreamError(c.Writer, http.StatusBadGateway, "media_download_error", streamFailure(c, err))
					}
					return
				}
				if err := writeRole(); err != nil {
					return
				}
				if err := writeProjectedOpenAI(c.Writer, responseID, created, streamModel, choice, result.Accumulator, bridge.truncated(result.Truncated), projection, request.Audio, stream); err != nil {
					if stream.reject() {
						writeOpenAIError(c, http.StatusBadGateway, "output_validation_error", err.Error())
					} else {
						_ = writeOpenAIStreamError(c.Writer, http.StatusBadGateway, "output_validation_error", streamFailure(c, err))
					}
					return
				}
				stream.release()
				if choice == 0 {
					rememberHistory(c.Request.Context(), pool, result, "", bridge, turns, projection)
				}
				if err := writeOpenAIFinish(c.Writer, responseID, created, streamModel, choice, result, bridge); err != nil {
					return
				}
				usage = addUsage(usage, result.Accumulator.Usage)
			}
			recordChoiceUsage(c, n, usage)
			if request.StreamOptions != nil && request.StreamOptions.IncludeUsage && usage != nil {
				if err := writeOpenAIUsageChunk(c.Writer, responseID, created, streamModel, usage); err != nil {
					return
				}
			}
			_ = writeSSEDone(c.Writer)
			return
		}

		defer startNonstreamKeepalive(c)()
		var response gin.H
		for choice := range n {
			result, err := generate(choice, nil, nil)
			if err != nil {
				writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
				return
			}
			if err := inlineResultMedia(c.Request.Context(), &result); err != nil {
				writeOpenAIError(c, http.StatusBadGateway, "media_download_error", err.Error())
				return
			}
			built, err := buildOpenAIResponse(responseID, created, result, bridge, includeThoughts, request.Audio)
			if err != nil {
				writeOpenAIError(c, http.StatusBadGateway, "output_validation_error", err.Error())
				return
			}
			if choice == 0 {
				rememberHistory(c.Request.Context(), pool, result, "", bridge, turns, nil)
				c.Header("X-Conversation-ID", result.ConversationID)
				c.Header("X-Provider-Model", result.ProviderModel)
			}
			usage = addUsage(usage, result.Accumulator.Usage)
			if response == nil {
				response = built
				continue
			}
			next := built["choices"].([]gin.H)[0]
			next["index"] = choice
			response["choices"] = append(response["choices"].([]gin.H), next)
		}
		recordChoiceUsage(c, n, usage)
		if usage != nil {
			response["usage"] = openAIUsage(usage)
		}
		c.JSON(http.StatusOK, fieldorder.Official("chat", response))
	}
}

// All choices share one public response ID, but only choice zero can own its continuation.
func choiceSessionResponseID(publicID string, choice int) string {
	if choice == 0 {
		return publicID
	}
	return fmt.Sprintf("%s_choice_%d", publicID, choice)
}

// choiceCount returns requested n (defaulting to 1); returns 400 and false when n < 1, matching OpenAI behavior.
func choiceCount(c *gin.Context, n *int) (int, bool) {
	if n == nil {
		return 1, true
	}
	if *n < 1 {
		writeOpenAIError(c, http.StatusBadRequest, "integer_below_min_value", fmt.Sprintf("Invalid 'n': integer below minimum value. Expected a value >= 1, but got %d instead.", *n))
		return 0, false
	}
	return *n, true
}

// addUsage sums two usage structs, returning the non-nil one when the other is nil
func addUsage(total *gemini.Usage, usage *gemini.Usage) *gemini.Usage {
	if total == nil {
		return usage
	}
	if usage == nil {
		return total
	}
	return &gemini.Usage{
		PromptTokens: total.PromptTokens + usage.PromptTokens, CompletionTokens: total.CompletionTokens + usage.CompletionTokens,
		ThoughtTokens: total.ThoughtTokens + usage.ThoughtTokens, TotalTokens: total.TotalTokens + usage.TotalTokens,
	}
}

// recordChoiceUsage records total token usage in the request trace after generating multiple choices sequentially
func recordChoiceUsage(c *gin.Context, n int, usage *gemini.Usage) {
	if n > 1 && usage != nil {
		logging.FromContext(c.Request.Context()).SetUsage(usage.PromptTokens, usage.ThoughtTokens, usage.CompletionTokens)
	}
}

// chatToolNames returns a map from call ID to result label, treating consecutive tool-call messages as a single turn
func chatToolNames(messages []ChatMessage) map[string]string {
	names := map[string]string{}
	var turn []toolCallRef
	for _, message := range messages {
		if len(message.ToolCalls) == 0 {
			labelToolCalls(names, turn)
			turn = nil
		}
		for _, call := range message.ToolCalls {
			turn = append(turn, toolCallRef{ID: call.ID, Name: call.Function.Name})
		}
	}
	labelToolCalls(names, turn)
	return names
}

func buildOpenAIChatPrompt(c *gin.Context, client *gemini.Client, request ChatRequest, continuation bool, bridge ToolBridge) (string, []gemini.FileData, error) {
	toolNames := chatToolNames(request.Messages)
	messages := request.Messages
	if continuation {
		messages = continuationMessages(messages)
	}
	turns := make([]transcriptTurn, 0, len(messages))
	turnFiles := make([][]gemini.FileData, 0, len(messages))
	for _, message := range messages {
		content, attachments, err := decodeMessageContent(c.Request.Context(), message.Content, client, nil)
		if err != nil {
			return "", nil, err
		}
		turnFiles = append(turnFiles, attachments)
		role := transcriptRole(message.Role)
		var builder strings.Builder
		if role == "tool" {
			writeResultBlock(&builder, cmp.Or(toolNames[message.ToolCallID], message.Name, message.ToolCallID), content)
		} else {
			builder.WriteString(speakerText(message.Name, cmp.Or(content, message.Refusal)))
		}
		for _, item := range message.TranscriptItems {
			appendTranscriptObject(&builder, item)
		}
		for _, call := range message.ToolCalls {
			writeCallBlock(&builder, call.Function.Name, json.RawMessage(call.Function.Arguments))
		}
		turns = append(turns, transcriptTurn{Role: role, Text: builder.String()})
	}
	if len(turns) == 0 {
		turns, turnFiles = append(turns, transcriptTurn{Role: "user", Text: "Hello"}), append(turnFiles, nil)
	}
	suffix, err := bridge.PromptSuffix()
	if err != nil {
		return "", nil, err
	}
	if request.TruncateTo > 0 {
		turns, turnFiles = truncateTurns(turns, turnFiles, suffix, request.TruncateTo)
	}
	if !continuation {
		prompt, files := chatReplayPrompt(turns, turnFiles, suffix)
		return prompt, files, nil
	}
	prompt, files := transcriptPrompt(turns, suffix, slices.Concat(turnFiles...))
	return prompt, files, nil
}

// The web request carries one flat array of attachments, even when Chat is
// replaying hundreds of turns. Bind their ordinal positions back to their
// originating messages, not to the last user/tool message by implication.
func chatReplayPrompt(turns []transcriptTurn, turnFiles [][]gemini.FileData, suffix string) (string, []gemini.FileData) {
	lastUser := -1
	for i := range turns {
		if turns[i].Role == "user" {
			lastUser = i
		}
	}
	files := slices.Concat(turnFiles...)
	first := 1
	historicalMedia := false
	for i, group := range turnFiles {
		if i == lastUser && historicalMedia {
			turns[i].Text = "[Current user request]\n" + turns[i].Text
		}
		if len(group) == 0 {
			continue
		}
		if i < lastUser {
			historicalMedia = true
		}
		if i < lastUser || historicalMedia {
			ref := fmt.Sprintf("Attachment %d belongs", first)
			if len(group) > 1 {
				ref = fmt.Sprintf("Attachments %d–%d belong", first, first+len(group)-1)
			}
			owner := turns[i].Role
			if i < lastUser {
				owner = "historical " + owner
			}
			turns[i].Text = fmt.Sprintf("[%s to this %s message]\n%s", ref, owner, turns[i].Text)
		}
		first += len(group)
	}
	prompt := renderTranscript(turns, suffix)
	if utf8.RuneCountInString(prompt) <= archiveInlineLimit() {
		return prompt, files
	}
	archive := func(body string) []gemini.FileData {
		return append(files, gemini.FileData{Data: []byte(body), FileName: "message.txt", MimeType: "text/plain"})
	}
	if archiveAllMode() && strings.TrimSpace(suffix) != "" {
		return gemini.LongPromptInstruction + suffix, archive(renderTranscript(turns, ""))
	}
	systemEnd := 0
	for systemEnd < len(turns) && turns[systemEnd].Role == "system" {
		systemEnd++
	}
	// Keep the entire active task, its intervening calls/results and the
	// protocol in-band if possible. Never split or truncate a tool result.
	if lastUser > systemEnd {
		note := fmt.Sprintf("Earlier conversation history is in attachment %d (message.txt). Continue with the following messages.\n\n", len(files)+1)
		if systemEnd > 0 {
			inlineTurns := make([]transcriptTurn, 0, systemEnd+len(turns)-lastUser)
			inlineTurns = append(inlineTurns, turns[:systemEnd]...)
			inlineTurns = append(inlineTurns, turns[lastUser:]...)
			inlineTurns[systemEnd].Text = note + inlineTurns[systemEnd].Text
			inline := renderTranscript(inlineTurns, suffix)
			if utf8.RuneCountInString(inline) <= gemini.MaxPromptLength {
				return inline, archive(renderTranscript(turns[systemEnd:lastUser], ""))
			}
		}
		inline := note + renderTranscript(turns[lastUser:], suffix)
		if utf8.RuneCountInString(inline) <= gemini.MaxPromptLength {
			return inline, archive(renderTranscript(turns[:lastUser], ""))
		}
	}
	if utf8.RuneCountInString(prompt) <= gemini.MaxPromptLength {
		return prompt, files
	}
	inline := fmt.Sprintf("The complete input is in attachment %d (message.txt). Follow the latest request in that transcript.", len(files)+1)
	if suffix != "" && utf8.RuneCountInString(inline+suffix) <= gemini.MaxPromptLength {
		return inline + suffix, archive(renderTranscript(turns, ""))
	}
	return inline, archive(prompt)
}

// truncateTurns drops whole oldest turns when the prompt exceeds limit tokens, keeping system turns and the final user turn's round.
func truncateTurns(turns []transcriptTurn, turnFiles [][]gemini.FileData, suffix string, limit int) ([]transcriptTurn, [][]gemini.FileData) {
	tokens := tokencount.Content(renderTranscript(turns, suffix)) + mediaTokens(slices.Concat(turnFiles...))
	start := 0
	for start < len(turns) && turns[start].Role == "system" {
		start++
	}
	for tokens > limit {
		end := start + 1
		for end < len(turns) && turns[end].Role != "user" {
			end++
		}
		if end >= len(turns) {
			break
		}
		for _, turn := range clientTurns(turns[start:end]) {
			tokens -= tokencount.Text(transcriptBlock(turn))
		}
		tokens -= mediaTokens(slices.Concat(turnFiles[start:end]...))
		turns, turnFiles = slices.Delete(turns, start, end), slices.Delete(turnFiles, start, end)
	}
	return turns, turnFiles
}

// speakerText prepends the speaker name to message text when name is set
func speakerText(name string, text string) string {
	if name == "" || text == "" {
		return text
	}
	return name + ": " + text
}

func buildOpenAIResponse(responseID string, created int64, result generationResult, bridge ToolBridge, includeThoughts bool, audioOptions *ChatAudioOptions) (gin.H, error) {
	primary := result.Accumulator.Primary()
	content, calls, err := bridge.truncated(result.Truncated).Parse(primary.Text)
	if err != nil {
		return nil, err
	}
	calls = assignToolCallIDs(calls, responseID)
	audio, markdownOutput, err := openAIAudioOutput(responseID, primary, content, audioOptions)
	if err != nil {
		return nil, err
	}
	content = renderCandidateMarkdown(content, markdownOutput, 0)
	message := gin.H{"role": "assistant", "content": content}
	if audio != nil {
		message["audio"] = audio
	}
	finishReason := "stop"
	if result.Truncated {
		finishReason = "length"
	}
	if includeThoughts && primary.Thought != "" {
		message["reasoning_content"] = primary.Thought
	}
	if annotations := openAICitationAnnotations(content, primary.Citations); len(annotations) > 0 {
		message["annotations"] = annotations
	}
	if len(calls) > 0 {
		if content == "" {
			message["content"] = nil
		}
		message["tool_calls"] = openAIToolCallResponses(calls, bridge)
		finishReason = "tool_calls"
		if bridge.LegacyFunctions {
			delete(message, "tool_calls")
			message["function_call"] = gin.H{"name": calls[0].Name, "arguments": string(calls[0].Arguments)}
			finishReason = "function_call"
		}
	}
	response := gin.H{
		"id": responseID, "object": "chat.completion", "created": created, "model": result.Model,
		"provider_model": result.ProviderModel, "response_id": responseID,
		"choices": []gin.H{{"index": 0, "message": message, "finish_reason": finishReason}},
	}
	if result.ConversationID != "" {
		response["conversation_id"] = result.ConversationID
	}
	if len(result.MCPCalls) > 0 {
		response["mcp_calls"] = result.MCPCalls
	}
	if result.Accumulator.Usage != nil {
		response["usage"] = openAIUsage(result.Accumulator.Usage)
	}
	return response, nil
}

func writeProjectedOpenAI(w io.Writer, id string, created int64, model string, choice int, accumulator *EventAccumulator, bridge ToolBridge, projection *streamProjection, audioOptions *ChatAudioOptions, stream *keepaliveWriter) error {
	primary := accumulator.Primary()
	parsed, calls, parseErr := bridge.Parse(primary.Text)
	if projection.bufferText && parseErr != nil {
		return parseErr
	}
	audio, markdownOutput, err := openAIAudioOutput(id, primary, parsed, audioOptions)
	if err != nil {
		return err
	}
	if stream != nil {
		stream.release()
	}
	if projection.includeThought && projection.bufferThought && primary.Thought != "" {
		if err := writeOpenAIDelta(w, id, created, model, choice, gin.H{"reasoning_content": primary.Thought}); err != nil {
			return err
		}
	}
	if projection.bufferText {
		calls = assignToolCallIDs(calls, id)
		content := renderCandidateMarkdown(parsed, markdownOutput, projection.textRunes)
		if content != "" {
			if err := writeOpenAIDelta(w, id, created, model, choice, gin.H{"content": content}); err != nil {
				return err
			}
		}
		if bridge.LegacyFunctions && len(calls) > 0 {
			calls = calls[:1]
		}
		for index, call := range calls {
			if bridge.LegacyFunctions {
				if err := writeOpenAIDelta(w, id, created, model, choice, gin.H{"function_call": gin.H{"name": call.Name, "arguments": string(call.Arguments)}}); err != nil {
					return err
				}
				continue
			}
			item := openAIToolCallItem(call, bridge)
			item["index"] = index
			delta := gin.H{"tool_calls": []gin.H{item}}
			if err := writeOpenAIDelta(w, id, created, model, choice, delta); err != nil {
				return err
			}
		}
	}
	if audio != nil {
		if err := writeOpenAIDelta(w, id, created, model, choice, gin.H{"audio": audio}); err != nil {
			return err
		}
	}
	fullContent := renderCandidateMarkdown(parsed, markdownOutput, 0)
	if annotations := openAICitationAnnotations(fullContent, primary.Citations); len(annotations) > 0 {
		if err := writeOpenAIDelta(w, id, created, model, choice, gin.H{"annotations": annotations}); err != nil {
			return err
		}
	}
	return nil
}

func openAICitationAnnotations(text string, citations []gemini.Citation) []gin.H {
	annotations := make([]gin.H, 0, len(citations))
	for _, citation := range citations {
		start, end := citationRange(text, citation)
		annotations = append(annotations, gin.H{
			"type":         "url_citation",
			"url_citation": gin.H{"start_index": start, "end_index": end, "title": citation.Title, "url": citation.URL},
		})
	}
	return annotations
}

func citationRange(text string, citation gemini.Citation) (int, int) {
	length := len([]rune(text))
	start, end := citation.Start, citation.End
	if start < 0 || start > length {
		start = 0
	}
	if end < start || end > length {
		end = start
	}
	return start, end
}

func writeOpenAIRole(w io.Writer, id string, created int64, model string, choice int) error {
	return writeOpenAIDelta(w, id, created, model, choice, gin.H{"role": "assistant", "content": ""})
}

func writeOpenAIDelta(w io.Writer, id string, created int64, model string, choice int, delta gin.H) error {
	return writeSSEJSON(w, fieldorder.Official("chat", gin.H{
		"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
		"choices": []gin.H{{"index": choice, "delta": delta, "finish_reason": nil}},
	}))
}

func writeOpenAIFinish(w io.Writer, id string, created int64, model string, choice int, result generationResult, bridge ToolBridge) error {
	finishReason := "stop"
	if result.Truncated {
		finishReason = "length"
	}
	primary := result.Accumulator.Primary()
	_, calls, _ := bridge.truncated(result.Truncated).Parse(primary.Text)
	if len(calls) > 0 {
		finishReason = "tool_calls"
		if bridge.LegacyFunctions {
			finishReason = "function_call"
		}
	}
	chunk := gin.H{
		"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
		"provider_model": result.ProviderModel, "response_id": result.ResponseID,
		"choices": []gin.H{{"index": choice, "delta": gin.H{}, "finish_reason": finishReason}},
	}
	if result.ConversationID != "" {
		chunk["conversation_id"] = result.ConversationID
	}
	if len(result.MCPCalls) > 0 {
		chunk["mcp_calls"] = result.MCPCalls
	}
	return writeSSEJSON(w, fieldorder.Official("chat", chunk))
}

func writeOpenAIUsageChunk(w io.Writer, id string, created int64, model string, usage *gemini.Usage) error {
	return writeSSEJSON(w, fieldorder.Official("chat", gin.H{
		"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
		"choices": []interface{}{}, "usage": openAIUsage(usage),
	}))
}

// writeOpenAIStreamError writes an OpenAI error object into an already-started stream
func writeOpenAIStreamError(w io.Writer, status int, code string, err error) error {
	return writeSSEJSON(w, gin.H{"error": openAIErrorObject(status, code, err.Error())})
}

func writeSSEJSON(w io.Writer, payload interface{}) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
		return err
	}
	return streamio.Flush(w)
}

// writeSSEDone writes the [DONE] sentinel and propagates any write error
func writeSSEDone(w io.Writer) error {
	if _, err := fmt.Fprint(w, "data: [DONE]\n\n"); err != nil {
		return err
	}
	return streamio.Flush(w)
}

func setSSEHeaders(c *gin.Context) {
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
}

// mergeLegacyFunctions rewrites historical legacy function_call and function-role messages into tool calls/messages and merges current functions and function_call into tools and tool_choice
func (request *ChatRequest) mergeLegacyFunctions() error {
	for index, message := range request.Messages {
		if message.FunctionCall != nil {
			request.Messages[index].ToolCalls = append(message.ToolCalls, OpenAIToolCall{Type: "function", Function: *message.FunctionCall})
		}
		if message.Role == "function" {
			request.Messages[index].Role = "tool"
		}
	}
	if len(request.Functions) == 0 || string(request.Functions) == "null" {
		return nil
	}
	var functions []struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	}
	if err := json.Unmarshal(request.Functions, &functions); err != nil {
		return fmt.Errorf("invalid functions: %w", err)
	}
	for _, function := range functions {
		tool := OpenAITool{Type: "function"}
		tool.Function.Name, tool.Function.Description, tool.Function.Parameters = function.Name, function.Description, function.Parameters
		request.Tools = append(request.Tools, tool)
	}
	if len(request.ToolChoice) == 0 && len(request.FunctionCall) > 0 {
		request.ToolChoice = request.FunctionCall
		var call struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(request.FunctionCall, &call) == nil && call.Name != "" {
			request.ToolChoice, _ = json.Marshal(gin.H{"type": "function", "function": gin.H{"name": call.Name}})
		}
	}
	request.legacyFunctions = true
	return nil
}

func openAIToolBridge(request ChatRequest) (ToolBridge, error) {
	stop, err := stopSequences(request.Stop)
	if err != nil {
		return ToolBridge{}, err
	}
	bridge := ToolBridge{Choice: openAIToolChoice(request.ToolChoice), LegacyFunctions: request.legacyFunctions, Stop: stop, SingleCall: request.ParallelToolCalls != nil && !*request.ParallelToolCalls}
	for _, limit := range []*int{request.MaxTokens, request.MaxCompletionTokens} {
		if limit != nil {
			bridge.MaxTokens = *limit
		}
	}
	if len(request.WebSearchOptions) > 0 && string(request.WebSearchOptions) != "null" {
		var options struct {
			UserLocation json.RawMessage `json:"user_location"`
		}
		_ = json.Unmarshal(request.WebSearchOptions, &options)
		bridge.WebSearch, bridge.SearchLocation = true, searchLocation(options.UserLocation)
	}
	for _, tool := range request.Tools {
		if tool.Type == "custom" && tool.Custom.Name != "" {
			bridge.Definitions = append(bridge.Definitions, customToolDefinition(ResponsesTool{Name: tool.Custom.Name, Description: tool.Custom.Description, Format: chatCustomFormat(tool.Custom.Format)}, ""))
			continue
		}
		if tool.Type != "function" || tool.Function.Name == "" {
			return ToolBridge{}, fmt.Errorf("only function and custom tools are supported")
		}
		parameters := tool.Function.Parameters
		if len(parameters) == 0 {
			parameters = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		bridge.Definitions = append(bridge.Definitions, ToolDefinition{
			Name: tool.Function.Name, Description: tool.Function.Description, Parameters: parameters,
		})
	}
	if err := restrictAllowedTools(&bridge, request.ToolChoice); err != nil {
		return ToolBridge{}, err
	}
	if len(request.ResponseFormat) > 0 && string(request.ResponseFormat) != "null" {
		var responseFormat struct {
			Type       string `json:"type"`
			JSONSchema struct {
				Schema json.RawMessage `json:"schema"`
				Strict *bool           `json:"strict"`
			} `json:"json_schema"`
		}
		if err := json.Unmarshal(request.ResponseFormat, &responseFormat); err != nil {
			return ToolBridge{}, fmt.Errorf("invalid response_format: %w", err)
		}
		switch responseFormat.Type {
		case "json_object":
			bridge.JSONSchema = json.RawMessage(`{"type":"object"}`)
		case "json_schema":
			bridge.JSONSchema = responseFormat.JSONSchema.Schema
			if len(bridge.JSONSchema) == 0 || string(bridge.JSONSchema) == "null" {
				return ToolBridge{}, fmt.Errorf("response_format.json_schema.schema cannot be empty")
			}
			bridge.SchemaUnchecked = responseFormat.JSONSchema.Strict == nil || !*responseFormat.JSONSchema.Strict
		case "text", "":
		default:
			return ToolBridge{}, fmt.Errorf("unsupported response_format.type %q", responseFormat.Type)
		}
	}
	return bridge, bridge.checkExplicitTool()
}

func openAIToolChoice(raw json.RawMessage) string {
	var choice string
	if json.Unmarshal(raw, &choice) == nil {
		return choice
	}
	var object struct {
		Type     string `json:"type"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
		Custom struct {
			Name string `json:"name"`
		} `json:"custom"`
	}
	if json.Unmarshal(raw, &object) == nil && object.Function.Name != "" {
		return explicitChoicePrefix + object.Function.Name
	}
	if object.Custom.Name != "" {
		return explicitChoicePrefix + object.Custom.Name
	}
	var flat struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &flat) == nil && flat.Name != "" {
		return explicitChoicePrefix + flat.Name
	}
	if flat.Type != "" && flat.Type != "function" {
		return flat.Type
	}
	return "auto"
}

func continuationMessages(messages []ChatMessage) []ChatMessage {
	for index := len(messages) - 1; index >= 0; index-- {
		if messages[index].Role == "assistant" || messages[index].Role == "model" {
			if index+1 < len(messages) {
				return messages[index+1:]
			}
		}
	}
	return messages
}

func unsupportedChatParameters(request ChatRequest) []string {
	var fields []string
	if request.Temperature != nil {
		fields = append(fields, "temperature")
	}
	if request.TopP != nil {
		fields = append(fields, "top_p")
	}
	if request.PresencePenalty != nil {
		fields = append(fields, "presence_penalty")
	}
	if request.FrequencyPenalty != nil {
		fields = append(fields, "frequency_penalty")
	}
	if request.Seed != nil {
		fields = append(fields, "seed")
	}
	return fields
}

func openAIToolCallResponses(calls []ToolCall, bridge ToolBridge) []gin.H {
	result := make([]gin.H, 0, len(calls))
	for _, call := range calls {
		result = append(result, openAIToolCallItem(call, bridge))
	}
	return result
}

// openAIToolCallItem projects a tool call into a Chat tool_calls item according to the declared tool type
func openAIToolCallItem(call ToolCall, bridge ToolBridge) gin.H {
	if bridge.tool(call.Name).Kind == "custom" {
		return gin.H{"id": call.ID, "type": "custom", "custom": gin.H{"name": call.Name, "input": customToolInput(call.Arguments)}}
	}
	return gin.H{"id": call.ID, "type": "function", "function": gin.H{"name": call.Name, "arguments": string(call.Arguments)}}
}

// customCallsAsFunctions rewrites historical custom tool calls as function calls with {"input"} arguments, matching their function declarations
func (request *ChatRequest) customCallsAsFunctions() {
	for _, message := range request.Messages {
		for index, call := range message.ToolCalls {
			if call.Custom != nil {
				arguments, _ := json.Marshal(map[string]string{"input": call.Custom.Input})
				message.ToolCalls[index] = OpenAIToolCall{ID: call.ID, Type: "function", Function: OpenAIFunction{Name: call.Custom.Name, Arguments: string(arguments)}}
			}
		}
	}
}

// chatCustomFormat flattens nested grammar in Chat custom tool format into Responses format
func chatCustomFormat(raw json.RawMessage) json.RawMessage {
	var format struct {
		Type    string `json:"type"`
		Grammar struct {
			Syntax     string `json:"syntax"`
			Definition string `json:"definition"`
		} `json:"grammar"`
	}
	if json.Unmarshal(raw, &format) != nil || format.Type != "grammar" {
		return raw
	}
	flat, _ := json.Marshal(map[string]string{"type": "grammar", "syntax": format.Grammar.Syntax, "definition": format.Grammar.Definition})
	return flat
}

func openAIUsage(usage *gemini.Usage) gin.H {
	return gin.H{
		"prompt_tokens": usage.PromptTokens, "completion_tokens": usage.OutputTokens(), "total_tokens": usage.TotalTokens,
		"prompt_tokens_details": gin.H{"cached_tokens": 0}, "completion_tokens_details": gin.H{"reasoning_tokens": usage.ThoughtTokens},
	}
}
