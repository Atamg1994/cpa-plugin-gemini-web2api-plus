package claude

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/Mag1cFall/Gemini-Web2API/internal/fieldorder"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/streamio"
)

// StreamProcessor encodes canonical events as Claude SSE.
type StreamProcessor struct {
	writer           io.Writer
	messageID        string
	model            string
	messageStartSent bool
	messageStopSent  bool
	blockIndex       int
	currentBlockType string
	usage            *gemini.Usage
	conversationID   string
	// providerModel is the actual upstream model ID that answered, written into message_delta.
	providerModel string
	// webSearchRequests and webFetchRequests count search and fetch tool calls for message_delta usage.server_tool_use.
	webSearchRequests int
	webFetchRequests  int
	// stopSequence is the matched stop sequence reported in message_delta.
	stopSequence *string
	// contextManagement and iterations hold the active context edits and per-sample usage reported in message_delta.
	contextManagement map[string]any
	iterations        []map[string]any
}

// NewStreamProcessor creates a Claude SSE encoder with messageID used in message_start.
func NewStreamProcessor(model string, writer io.Writer, messageID string) *StreamProcessor {
	return &StreamProcessor{writer: writer, messageID: messageID, model: model, usage: &gemini.Usage{}}
}

// SetConversationID sets the explicit conversation ID carried on the final message.
func (p *StreamProcessor) SetConversationID(conversationID string) {
	p.conversationID = conversationID
}

// SetProviderModel sets the actual upstream model carried in message_delta.
func (p *StreamProcessor) SetProviderModel(model string) {
	p.providerModel = model
}

// SetModel sets the validated actual model.
func (p *StreamProcessor) SetModel(model string) {
	if !p.messageStartSent && model != "" {
		p.model = model
	}
}

// ProcessEvent consumes a single Gemini canonical event.
func (p *StreamProcessor) ProcessEvent(event gemini.Event) error {
	if event.Usage != nil {
		p.usage = event.Usage
		if event.Kind == gemini.EventMetadata {
			return p.ensureStarted()
		}
	}

	switch event.Kind {
	case gemini.EventText:
		return p.emitContent("text", event)
	case gemini.EventThought:
		return p.emitContent("thinking", event)
	}
	return nil
}

// EmitToolCall emits a complete Claude tool_use block.
func (p *StreamProcessor) EmitToolCall(id string, name string, arguments json.RawMessage) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	if err := p.emit("content_block_start", map[string]interface{}{
		"type":  "content_block_start",
		"index": p.blockIndex,
		"content_block": map[string]interface{}{
			"type": "tool_use", "id": id, "name": name, "input": map[string]interface{}{},
		},
	}); err != nil {
		return err
	}
	p.currentBlockType = "tool_use"
	if err := p.emit("content_block_delta", map[string]interface{}{
		"type":  "content_block_delta",
		"index": p.blockIndex,
		"delta": map[string]interface{}{"type": "input_json_delta", "partial_json": string(arguments)},
	}); err != nil {
		return err
	}
	return p.closeBlock()
}

// EmitThinking emits a complete thinking block with a proxy signature.
func (p *StreamProcessor) EmitThinking(thinking string, signature string) error {
	if err := p.emitContent("thinking", gemini.Event{Kind: gemini.EventThought, Operation: gemini.SnapshotAppend, Delta: thinking}); err != nil {
		return err
	}
	return p.FinishThinking(signature)
}

// FinishThinking finishes the current thinking block and emits its signature.
func (p *StreamProcessor) FinishThinking(signature string) error {
	if err := p.emit("content_block_delta", map[string]interface{}{
		"type":  "content_block_delta",
		"index": p.blockIndex,
		"delta": map[string]interface{}{"type": "signature_delta", "signature": signature},
	}); err != nil {
		return err
	}
	return p.closeBlock()
}

// SetContextManagement sets the context edit result and per-sample usage carried in message_delta.
func (p *StreamProcessor) SetContextManagement(management map[string]any, iterations []map[string]any) {
	p.contextManagement, p.iterations = management, iterations
}

// EmitCompaction emits a compaction block produced by context compaction for this request, sending the summary via compaction_delta.
func (p *StreamProcessor) EmitCompaction(summary string) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	if err := p.emit("content_block_start", map[string]interface{}{
		"type": "content_block_start", "index": p.blockIndex,
		"content_block": map[string]interface{}{"type": "compaction", "content": nil, "encrypted_content": nil},
	}); err != nil {
		return err
	}
	p.currentBlockType = "compaction"
	if err := p.emit("content_block_delta", map[string]interface{}{
		"type": "content_block_delta", "index": p.blockIndex,
		"delta": map[string]interface{}{"type": "compaction_delta", "content": summary, "encrypted_content": nil},
	}); err != nil {
		return err
	}
	return p.closeBlock()
}

// FinishStopSequence finishes the Claude SSE message with the matched stop sequence.
func (p *StreamProcessor) FinishStopSequence(sequence string) error {
	p.stopSequence = &sequence
	return p.Finish("stop_sequence")
}

// Finish completes the Claude SSE message.
func (p *StreamProcessor) Finish(stopReason string) error {
	if p.messageStopSent {
		return nil
	}
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}

	messageDelta := map[string]interface{}{
		"type":  "message_delta",
		"delta": map[string]interface{}{"stop_reason": stopReason, "stop_sequence": p.stopSequence},
	}
	if p.conversationID != "" {
		messageDelta["conversation_id"] = p.conversationID
	}
	if p.providerModel != "" {
		messageDelta["provider_model"] = p.providerModel
	}
	usage := map[string]any{"output_tokens": p.usage.OutputTokens()}
	if p.webSearchRequests > 0 || p.webFetchRequests > 0 {
		usage["server_tool_use"] = map[string]int{"web_search_requests": p.webSearchRequests, "web_fetch_requests": p.webFetchRequests}
	}
	if p.iterations != nil {
		usage["iterations"] = p.iterations
	}
	messageDelta["usage"] = usage
	if p.contextManagement != nil {
		messageDelta["context_management"] = p.contextManagement
	}
	if err := p.emit("message_delta", messageDelta); err != nil {
		return err
	}
	p.messageStopSent = true
	return p.emit("message_stop", map[string]interface{}{"type": "message_stop"})
}

// EmitErrorType emits a Claude streaming error with the specified error type.
func (p *StreamProcessor) EmitErrorType(errorType string, err error) error {
	if err == nil {
		return nil
	}
	return p.emit("error", map[string]interface{}{
		"type":  "error",
		"error": map[string]string{"type": errorType, "message": err.Error()},
	})
}

// EmitServerToolUse emits a server_tool_use block with input sent as input_json_delta.
func (p *StreamProcessor) EmitServerToolUse(id string, name string, input any) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	if err := p.emit("content_block_start", map[string]interface{}{
		"type": "content_block_start", "index": p.blockIndex,
		"content_block": map[string]interface{}{"type": "server_tool_use", "id": id, "name": name, "input": map[string]interface{}{}},
	}); err != nil {
		return err
	}
	p.currentBlockType = "server_tool_use"
	arguments, err := json.Marshal(input)
	if err != nil {
		return err
	}
	if err := p.emit("content_block_delta", map[string]interface{}{
		"type": "content_block_delta", "index": p.blockIndex,
		"delta": map[string]interface{}{"type": "input_json_delta", "partial_json": string(arguments)},
	}); err != nil {
		return err
	}
	switch name {
	case "web_search":
		p.webSearchRequests++
	case "web_fetch":
		p.webFetchRequests++
	}
	return p.closeBlock()
}

// EmitMCPToolCall emits Anthropic MCP Connector mcp_tool_use and mcp_tool_result blocks.
func (p *StreamProcessor) EmitMCPToolCall(id, name, serverName, arguments, output string, isError bool) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	if err := p.emit("content_block_start", map[string]interface{}{
		"type": "content_block_start", "index": p.blockIndex,
		"content_block": map[string]interface{}{
			"type": "mcp_tool_use", "id": id, "name": name, "server_name": serverName, "input": map[string]interface{}{},
		},
	}); err != nil {
		return err
	}
	p.currentBlockType = "mcp_tool_use"
	if arguments == "" {
		arguments = "{}"
	}
	if err := p.emit("content_block_delta", map[string]interface{}{
		"type": "content_block_delta", "index": p.blockIndex,
		"delta": map[string]interface{}{"type": "input_json_delta", "partial_json": arguments},
	}); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	return p.EmitBlock(map[string]any{
		"type":        "mcp_tool_result",
		"tool_use_id": id,
		"is_error":    isError,
		"content":     []map[string]any{{"type": "text", "text": output}},
	})
}

// EmitBlock emits a complete content block (such as web_search_tool_result) as a content_block_start and content_block_stop pair.
func (p *StreamProcessor) EmitBlock(block map[string]any) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	if err := p.emit("content_block_start", map[string]interface{}{
		"type": "content_block_start", "index": p.blockIndex, "content_block": block,
	}); err != nil {
		return err
	}
	p.currentBlockType = fmt.Sprint(block["type"])
	return p.closeBlock()
}

// EmitCitedText emits a text block with citations, sending citations via citations_delta before the text body.
func (p *StreamProcessor) EmitCitedText(text string, citations []map[string]any) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if err := p.closeBlock(); err != nil {
		return err
	}
	block := map[string]interface{}{"type": "text", "text": ""}
	if len(citations) > 0 {
		block["citations"] = []any{}
	}
	if err := p.emit("content_block_start", map[string]interface{}{
		"type": "content_block_start", "index": p.blockIndex, "content_block": block,
	}); err != nil {
		return err
	}
	p.currentBlockType = "cited_text"
	for _, citation := range citations {
		if err := p.emit("content_block_delta", map[string]interface{}{
			"type": "content_block_delta", "index": p.blockIndex,
			"delta": map[string]interface{}{"type": "citations_delta", "citation": citation},
		}); err != nil {
			return err
		}
	}
	if err := p.emit("content_block_delta", map[string]interface{}{
		"type": "content_block_delta", "index": p.blockIndex,
		"delta": map[string]interface{}{"type": "text_delta", "text": text},
	}); err != nil {
		return err
	}
	return p.closeBlock()
}

func (p *StreamProcessor) emitContent(blockType string, event gemini.Event) error {
	if err := p.ensureStarted(); err != nil {
		return err
	}
	if p.currentBlockType != blockType {
		if err := p.closeBlock(); err != nil {
			return err
		}
		block := map[string]interface{}{"type": blockType}
		if blockType == "thinking" {
			block["thinking"] = ""
			block["signature"] = ""
		} else {
			block["text"] = ""
		}
		if err := p.emit("content_block_start", map[string]interface{}{
			"type": "content_block_start", "index": p.blockIndex, "content_block": block,
		}); err != nil {
			return err
		}
		p.currentBlockType = blockType
	}

	deltaType := "text_delta"
	field := "text"
	if blockType == "thinking" {
		deltaType = "thinking_delta"
		field = "thinking"
	}
	delta := map[string]interface{}{"type": deltaType, field: event.Delta}
	return p.emit("content_block_delta", map[string]interface{}{
		"type": "content_block_delta", "index": p.blockIndex, "delta": delta,
	})
}

func (p *StreamProcessor) ensureStarted() error {
	if p.messageStartSent {
		return nil
	}
	p.messageStartSent = true
	message := map[string]interface{}{
		"id": p.messageID, "type": "message", "role": "assistant", "model": p.model,
		"content": []interface{}{}, "stop_reason": nil, "stop_sequence": nil,
	}
	message["usage"] = map[string]int{"input_tokens": p.usage.PromptTokens, "output_tokens": 0}
	return p.emit("message_start", map[string]interface{}{"type": "message_start", "message": message})
}

func (p *StreamProcessor) closeBlock() error {
	if p.currentBlockType == "" {
		return nil
	}
	err := p.emit("content_block_stop", map[string]interface{}{
		"type": "content_block_stop", "index": p.blockIndex,
	})
	p.blockIndex++
	p.currentBlockType = ""
	return err
}

func (p *StreamProcessor) emit(eventType string, payload interface{}) error {
	data, err := json.Marshal(fieldorder.Official("anthropic", payload))
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(p.writer, "event: %s\ndata: %s\n\n", eventType, data); err != nil {
		return err
	}
	return streamio.Flush(p.writer)
}
