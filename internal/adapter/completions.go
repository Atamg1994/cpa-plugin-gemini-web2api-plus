package adapter

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
	"github.com/gin-gonic/gin"
)

// fillInMiddleInstruction is the system instruction written for completion requests with a suffix
const fillInMiddleInstruction = "Write the text that belongs between the prompt and the suffix in the next message. Output only that text as plain text, without a code block and without repeating the prompt or the suffix."

// CompletionRequest represents a legacy OpenAI Completions request
type CompletionRequest struct {
	Model            string             `json:"model"`
	Prompt           json.RawMessage    `json:"prompt"`
	Suffix           string             `json:"suffix"`
	Stream           bool               `json:"stream"`
	StreamOptions    *ChatStreamOptions `json:"stream_options"`
	Echo             bool               `json:"echo"`
	N                *int               `json:"n"`
	BestOf           *int               `json:"best_of"`
	MaxTokens        *int               `json:"max_tokens"`
	Temperature      *float64           `json:"temperature"`
	TopP             *float64           `json:"top_p"`
	Stop             json.RawMessage    `json:"stop"`
	PresencePenalty  *float64           `json:"presence_penalty"`
	FrequencyPenalty *float64           `json:"frequency_penalty"`
	Logprobs         *int               `json:"logprobs"`
	LogitBias        json.RawMessage    `json:"logit_bias"`
	Seed             *int               `json:"seed"`
}

// completionPrompts parses prompt as a string, string array, token array, or array of token arrays, decoding tokens with the Gemini tokenizer and defaulting to empty string for document start
func completionPrompts(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return []string{""}, nil
	}
	var prompt string
	if json.Unmarshal(raw, &prompt) == nil {
		return []string{prompt}, nil
	}
	var prompts []string
	if json.Unmarshal(raw, &prompts) == nil && len(prompts) > 0 {
		return prompts, nil
	}
	var tokens []int
	if json.Unmarshal(raw, &tokens) == nil && len(tokens) > 0 {
		text, err := tokencount.Decode(tokens)
		return []string{text}, err
	}
	var batches [][]int
	if json.Unmarshal(raw, &batches) == nil && len(batches) > 0 {
		prompts = make([]string, 0, len(batches))
		for _, batch := range batches {
			text, err := tokencount.Decode(batch)
			if err != nil {
				return nil, err
			}
			prompts = append(prompts, text)
		}
		return prompts, nil
	}
	return nil, fmt.Errorf("prompt must be a string, an array of strings, an array of tokens or an array of token arrays")
}

// repeatEach repeats each prompt n times in sequence; the choice index equals prompt index * n + generation offset
func repeatEach(prompts []string, n int) []string {
	repeated := make([]string, 0, len(prompts)*n)
	for _, prompt := range prompts {
		for range n {
			repeated = append(repeated, prompt)
		}
	}
	return repeated
}

// completionTranscript formats prompt and suffix into a conversation sent to Gemini Web
func completionTranscript(prompt string, suffix string) string {
	if suffix == "" {
		return prompt
	}
	var builder strings.Builder
	builder.WriteString("[Prompt]\n")
	builder.WriteString(fenced(prompt))
	builder.WriteString("[/Prompt]\n[Suffix]\n")
	builder.WriteString(fenced(suffix))
	builder.WriteString("[/Suffix]")
	return renderTranscript([]transcriptTurn{{Role: "system", Text: fillInMiddleInstruction}, {Role: "user", Text: builder.String()}}, "")
}

// unsupportedCompletionParameters returns completion sampling parameters not supported by Gemini Web
func unsupportedCompletionParameters(request CompletionRequest) []string {
	fields := unsupportedChatParameters(ChatRequest{
		MaxTokens: request.MaxTokens, Temperature: request.Temperature, TopP: request.TopP, Stop: request.Stop,
		PresencePenalty: request.PresencePenalty, FrequencyPenalty: request.FrequencyPenalty, Seed: request.Seed,
	})
	if request.Logprobs != nil {
		fields = append(fields, "logprobs")
	}
	if len(request.LogitBias) > 0 && string(request.LogitBias) != "null" {
		fields = append(fields, "logit_bias")
	}
	if request.BestOf != nil && *request.BestOf != 1 {
		fields = append(fields, "best_of")
	}
	return fields
}

// completionFinish returns the completion finish_reason: "length" when the output limit was reached, otherwise "stop"
func completionFinish(result generationResult) string {
	if result.Truncated {
		return "length"
	}
	return "stop"
}

// completionChoice returns a single choice object for text_completion
func completionChoice(index int, text string, finishReason any) gin.H {
	return gin.H{"text": text, "index": index, "logprobs": nil, "finish_reason": finishReason}
}

// completionUsage returns token usage for Completions
func completionUsage(usage gemini.Usage) gin.H {
	return gin.H{"prompt_tokens": usage.PromptTokens, "completion_tokens": usage.OutputTokens(), "total_tokens": usage.PromptTokens + usage.OutputTokens()}
}

// CompletionHandler handles OpenAI /v1/completions: sends prompt and suffix as a conversation and generates n choices per prompt sequentially
func CompletionHandler(pool *balancer.AccountPool) gin.HandlerFunc {
	return func(c *gin.Context) {
		var request CompletionRequest
		if err := decodeRequest(c, &request); err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		prompts, promptErr := completionPrompts(request.Prompt)
		logging.FromContext(c.Request.Context()).Begin("completions", request.Model, request.Stream, len(prompts), 0)
		bindScope(c, pool, request.Model)
		if request.Model == "" {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "model is required")
			return
		}
		if promptErr != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", promptErr.Error())
			return
		}
		n, ok := choiceCount(c, request.N)
		if !ok {
			return
		}
		prompts = repeatEach(prompts, n)
		if err := awaitModel(c, pool, request.Model); err != nil {
			writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
			return
		}
		sequences, err := stopSequences(request.Stop)
		if err != nil {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		setUnsupportedParameters(c, unsupportedCompletionParameters(request))

		id := randomID("cmpl-", 24, false)
		created := time.Now().Unix()
		model := config.MapModel(request.Model)
		chunk := func(choices []gin.H) gin.H {
			return gin.H{"id": id, "object": "text_completion", "created": created, "model": model, "choices": choices}
		}
		var usage gemini.Usage
		maxTokens := 0
		if request.MaxTokens != nil {
			maxTokens = *request.MaxTokens
		}
		generate := func(index int, onEvent func(gemini.Event) error, projection *streamProjection) (generationResult, error) {
			transcript := completionTranscript(prompts[index], request.Suffix)
			result, accountID, err := runGeneration(c.Request.Context(), pool, "", sessionCreate, request.Model, fmt.Sprintf("%s-%d", id, index), generationMedia{}, gemini.ThinkingLow, ToolBridge{Stop: sequences, MaxTokens: maxTokens},
				func(*gemini.Client, bool) (string, []gemini.FileData, error) {
					return transcript, nil, nil
				}, onEvent, projection)
			c.Set("account_id", accountID)
			if err == nil && result.Accumulator.Usage != nil {
				usage.PromptTokens += result.Accumulator.Usage.PromptTokens
				usage.CompletionTokens += result.Accumulator.Usage.CompletionTokens
				usage.ThoughtTokens += result.Accumulator.Usage.ThoughtTokens
			}
			return result, err
		}

		if !request.Stream {
			defer startNonstreamKeepalive(c)()
			choices := make([]gin.H, 0, len(prompts))
			for index := range prompts {
				result, err := generate(index, nil, nil)
				if err != nil {
					writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
					return
				}
				if err := inlineResultMedia(c.Request.Context(), &result); err != nil {
					writeOpenAIError(c, http.StatusBadGateway, "media_download_error", err.Error())
					return
				}
				primary := result.Accumulator.Primary()
				text := renderCandidateMarkdown(primary.Text, primary, 0)
				if request.Echo {
					text = prompts[index] + text
				}
				choices = append(choices, completionChoice(index, text, completionFinish(result)))
			}
			logging.FromContext(c.Request.Context()).SetUsage(usage.PromptTokens, usage.ThoughtTokens, usage.CompletionTokens)
			response := chunk(choices)
			response["usage"] = completionUsage(usage)
			c.JSON(http.StatusOK, response)
			return
		}

		setSSEHeaders(c)
		stream, stop := holdStream(c, openAIKeepalive)
		defer stop()
		for index := range prompts {
			if request.Echo && prompts[index] != "" {
				if err := writeSSEJSON(c.Writer, chunk([]gin.H{completionChoice(index, prompts[index], nil)})); err != nil {
					return
				}
			}
			projection := newStreamProjection(ToolBridge{}, false)
			result, err := generate(index, func(event gemini.Event) error {
				if !usageOnly(event) {
					stream.release()
				}
				return projection.project(event, func(event gemini.Event) error {
					return writeSSEJSON(c.Writer, chunk([]gin.H{completionChoice(index, event.Delta, nil)}))
				})
			}, projection)
			if err != nil {
				if stream.reject() {
					writeOpenAIError(c, upstreamStatus(err), openAIUpstreamCode(err), err.Error())
				} else {
					_ = writeOpenAIStreamError(c.Writer, upstreamStatus(err), openAIUpstreamCode(err), streamFailure(c, err))
				}
				return
			}
			if err := inlineResultMedia(c.Request.Context(), &result); err != nil {
				_ = writeOpenAIStreamError(c.Writer, http.StatusBadGateway, "media_download_error", streamFailure(c, err))
				return
			}
			primary := result.Accumulator.Primary()
			if projection.bufferText {
				if rest := renderCandidateMarkdown(primary.Text, primary, projection.textRunes); rest != "" {
					if err := writeSSEJSON(c.Writer, chunk([]gin.H{completionChoice(index, rest, nil)})); err != nil {
						return
					}
				}
			}
			if err := writeSSEJSON(c.Writer, chunk([]gin.H{completionChoice(index, "", completionFinish(result))})); err != nil {
				return
			}
		}
		logging.FromContext(c.Request.Context()).SetUsage(usage.PromptTokens, usage.ThoughtTokens, usage.CompletionTokens)
		if request.StreamOptions != nil && request.StreamOptions.IncludeUsage {
			final := chunk([]gin.H{})
			final["usage"] = completionUsage(usage)
			if err := writeSSEJSON(c.Writer, final); err != nil {
				return
			}
		}
		_ = writeSSEDone(c.Writer)
	}
}
