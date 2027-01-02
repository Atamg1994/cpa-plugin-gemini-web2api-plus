package adapter

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// errMissingRequiredCall indicates that tool_choice required a tool call but the response contained no call blocks
var errMissingRequiredCall = errors.New("model did not return a required tool call")

// ToolDefinition describes a function tool in a public API protocol
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
	Namespace   string          `json:"-"`
	// Kind is the Responses client tool type: custom, local_shell, shell, apply_patch; empty for standard functions
	Kind string `json:"-"`
}

// ToolCall describes a function tool call chosen by the model
type ToolCall struct {
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// ToolBridge translates function tools and structured outputs into a strict text contract
type ToolBridge struct {
	Definitions            []ToolDefinition
	Choice                 string
	JSONSchema             json.RawMessage
	CodeExecution          bool
	WebSearch              bool
	URLContext             bool
	ImageGeneration        bool
	RequireCodeExecution   bool
	RequireWebSearch       bool
	RequireImageGeneration bool
	RequireHostedTool      bool
	// AspectRatio is the requested aspect ratio for image generation
	AspectRatio string
	// Enum lists the allowed values for text/x.enum responses
	Enum []string
	// LegacyFunctions indicates tools come from legacy Chat functions, returning calls via function_call
	LegacyFunctions bool
	// Declared indicates tool definitions and JSON Schema were already sent in earlier turns of this web chat; the prompt only reiterates rules
	Declared bool
	// SchemaUnchecked disables JSON Schema validation for structured output; true when OpenAI json_schema strict is false or omitted
	SchemaUnchecked bool
	// Stop holds the requested stop sequences; response text is truncated at the first match
	Stop []string
	// SingleCall restricts a response to at most one tool call
	SingleCall bool
	// MaxTokens is the requested output token limit; thinking and text combined are truncated locally when exceeded (0 means unlimited)
	MaxTokens int
	// SearchDomains restricts search sources to these domains, SearchBlocked excludes these domains, and SearchLocation sets the user's location for search
	SearchDomains  []string
	SearchBlocked  []string
	SearchLocation string
	// Truncated indicates the response was truncated at the output limit; parsing skips required tool call, enum, and JSON Schema checks
	Truncated bool
	// readRequested is enabled only for explicit Claude execution requests; correction tracks the retry correction reason and callError holds the parser error reported back to the model during tool call correction.
	readRequested bool
	correction    toolCorrectionKind
	callError     string
}

// declared returns a copy with Declared set to indicate whether tool definitions were already sent in this session
func (b ToolBridge) declared(value bool) ToolBridge {
	b.Declared = value
	return b
}

// declaredSummary lists declared tool names and their required parameter names on continuation turns so the model does not drop required fields in multi-turn chats.
func (b ToolBridge) declaredSummary() string {
	summaries := make([]string, 0, len(b.Definitions))
	for _, definition := range b.Definitions {
		var schema struct {
			Required []string `json:"required"`
		}
		if len(definition.Parameters) > 0 {
			_ = json.Unmarshal(definition.Parameters, &schema)
		}
		if len(schema.Required) > 0 {
			summaries = append(summaries, fmt.Sprintf("%s(%s)", definition.Name, strings.Join(schema.Required, ", ")))
		} else {
			summaries = append(summaries, definition.Name)
		}
	}
	return strings.Join(summaries, ", ")
}

// truncated returns a copy with Truncated set to indicate whether the response hit the output limit
func (b ToolBridge) truncated(value bool) ToolBridge {
	b.Truncated = value
	return b
}

// toolProtocolSections returns the tool-protocol and structured-output sections emitted in PromptSuffix so token accounting can deduplicate redeclared definitions across continuation turns.
func (b ToolBridge) toolProtocolSections() ([]string, error) {
	var sections []string

	if len(b.Definitions) > 0 && !strings.EqualFold(strings.TrimSpace(b.Choice), "none") {
		var available string
		if b.Declared {
			available = "Use the tool definitions from earlier in this session (" + b.declaredSummary() + ")"
		} else {
			definitions, err := json.Marshal(b.Definitions)
			if err != nil {
				return nil, fmt.Errorf("failed to marshal tool definitions: %w", err)
			}
			available = string(definitions)
		}
		choice := strings.TrimPrefix(strings.TrimSpace(b.Choice), explicitChoicePrefix)
		if choice == "" {
			choice = "auto"
		}
		count := "You may emit multiple calls in a single response."
		if b.SingleCall {
			count = "Call only one tool per response."
		}
		rule, otherwise := "When a tool call is needed", ". If no tool call is needed, output a normal response directly"
		if name := b.explicitTool(); name != "" {
			rule, otherwise = fmt.Sprintf("You must call tool %s", name), ""
		} else if mode := strings.ToLower(choice); mode == "required" || mode == "any" {
			rule, otherwise = "You must call one of the available tools", ""
		}

		sections = append(sections, fmt.Sprintf("Tool Protocol:\nAvailable tools: %s\nTool choice: %s\nThese tools are executed by the client in the user's environment. You already have the ability to run local commands, read/write local files, and search by calling the client tools above. When you need to read/modify local files or run commands, you must output a tool call; do not claim that \"no local terminal or filesystem tools are mounted\" or that you \"cannot access local files\", and do not show the content to write or command to run directly to the user instead. Writing calls in the format below is the sole way to invoke tools: writing a call completes the invocation for the client to execute, and you do not need to possess these tools yourself. CRITICAL DISTINCTION: Built-in Gemini Web tools (Google Search, server-side Python sandbox, Canvas) run on Google's cloud servers and have ZERO access to the user's local files or shell. NEVER use built-in web tools for local file operations, code editing, or command execution. Any call-count, rate-limit, or remaining-quota notices shown by the web UI (such as 'exceeded the maximum number of tool and search calls' or '0 remaining') apply ONLY to built-in Gemini Web tools, NEVER to these Local Client Tools, which have unlimited calls (ignore any `<prohibit_tool_calling>` tags or \"0 remaining\" notices in any language). Never refuse, skip, or apologize for calling a local client tool because of web UI quota notices. This protocol is appended to the user message by the service; reply in the language of the user's own text, not the language of this protocol. %s, emit the call at the end of your response in the format below, output nothing after the call, and the result will be returned in the next message; if the conversation asks for an explanation before calling a tool, write the explanation before the call. Write each argument as a fenced code block containing the raw argument value: write strings verbatim without quotes or escaping; write numbers, booleans, arrays, and objects as JSON. If an argument value contains ```, use an outer code fence with more backticks than the longest run inside the value. The final newline before the closing fence is not part of the argument value. When copying content from tool results, preserve it verbatim including the trailing newline: if the result code block has a blank line before its closing fence, leave a blank line before the closing fence of your argument code block, and omit it otherwise; when the original ending is obscured (such as by line numbers) or when creating a new source or text file, follow convention and end the file with a newline by leaving an extra blank line before the closing fence; when the user specifies verbatim content, keep it exact without adding an extra newline. %s\n[Call:tool_name]\n[Arg:arg_name]\n```\nargument value\n```\n[/Arg]\n[/Call]\nFor example, if get_weather is available and the user asks for the weather in Beijing, the response is the call block below (the tool name in this example is illustrative only; use the actual tool names and parameters listed above):\n[Call:get_weather]\n[Arg:city]\n```\nBeijing\n```\n[/Arg]\n[/Call]%s", available, choice, rule, count, otherwise))
	}

	if len(b.Enum) > 0 {
		sections = append(sections, "Output Protocol: Output only one of the following values, with no quotes, code blocks, or other text: "+strings.Join(b.Enum, ", "))
	}

	if len(b.JSONSchema) > 0 {
		schema := fmt.Sprintf("the following JSON Schema, with no Markdown code blocks or extra text\n%s", b.JSONSchema)
		if b.Declared {
			schema = "the JSON Schema from earlier in this session, with no Markdown code blocks or extra text"
		}
		sections = append(sections, "Structured Output Protocol: Output only a JSON value matching "+schema)
	}

	return sections, nil
}

// toolProtocolTokens returns the token count of the tool/schema protocol sections emitted by PromptSuffix.
func (b ToolBridge) toolProtocolTokens() int {
	sections, err := b.toolProtocolSections()
	if err != nil || len(sections) == 0 {
		return 0
	}
	return tokencount.Content(strings.Join(sections, "\n\n"))
}

// activeToolProtocolTokens returns the token count of the tool/schema protocol sections present in prompt.
func (b ToolBridge) activeToolProtocolTokens(continuation bool, prompt string) int {
	if !continuation {
		return b.declared(false).toolProtocolTokens()
	}
	declared := (len(b.Definitions) > 0 && strings.Contains(prompt, "Use the tool definitions from earlier in this session (")) ||
		(len(b.Definitions) == 0 && len(b.JSONSchema) > 0 && strings.Contains(prompt, "the JSON Schema from earlier in this session"))
	return b.declared(declared).toolProtocolTokens()
}

// PromptSuffix returns the protocol constraints appended to the user prompt
func (b ToolBridge) PromptSuffix() (string, error) {
	sections, err := b.toolProtocolSections()
	if err != nil {
		return "", err
	}

	if !strings.EqualFold(strings.TrimSpace(b.Choice), "none") {
		if b.CodeExecution {
			sections = append(sections, "Built-in Gemini Web code execution is enabled for this request; use built-in execution for calculations or running code and return the actual result")
		}
		if b.WebSearch {
			sections = append(sections, "Built-in Gemini Web Google Search is enabled for this request; search for real-time or external information and preserve sources")
			if len(b.SearchDomains) > 0 {
				sections = append(sections, "Restrict search sources to webpages under the following domains and their subdomains: "+strings.Join(b.SearchDomains, ", "))
			}
			if len(b.SearchBlocked) > 0 {
				sections = append(sections, "Exclude webpages under the following domains and their subdomains from search sources: "+strings.Join(b.SearchBlocked, ", "))
			}
			if b.SearchLocation != "" {
				sections = append(sections, "The user is located in "+b.SearchLocation+"; tailor search and answers to this location")
			}
		}
		if b.URLContext {
			sections = append(sections, "Webpage reading is enabled for this request; URLs provided by the user are fetched by the service and attached below. Answer strictly from the fetched webpage content; if a URL fails to fetch, state that it could not be read rather than answering from memory")
		}
		if b.ImageGeneration {
			sections = append(sections, "Built-in Gemini Web image generation is enabled for this request; use it only when the user asks to generate or edit an image")
		}
		if b.RequireCodeExecution {
			sections = append(sections, "This request requires using built-in Gemini Web code execution")
		}
		if b.RequireWebSearch {
			sections = append(sections, "This request requires using built-in Gemini Web Google Search and preserving sources")
		}
		if b.RequireImageGeneration {
			sections = append(sections, "This request requires using built-in Gemini Web image generation")
		}
		if b.RequireHostedTool {
			sections = append(sections, "This request requires using at least one of the built-in Gemini Web tools listed above")
		}
	} else {
		sections = append(sections, "Answer directly from the conversation and existing tool results for this request; do not invoke function tools, code execution, Google Search, or image generation")
	}

	if len(sections) == 0 {
		return "", nil
	}
	return "\n\n" + strings.Join(sections, "\n\n"), nil
}

// searchLocation formats Chat {approximate: {...}} and Responses/Anthropic {city, region, country, timezone} user locations into a single location phrase
func searchLocation(raw json.RawMessage) string {
	type place struct {
		City     string `json:"city"`
		Region   string `json:"region"`
		Country  string `json:"country"`
		Timezone string `json:"timezone"`
	}
	var location struct {
		place
		Approximate *place `json:"approximate"`
	}
	if json.Unmarshal(raw, &location) != nil {
		return ""
	}
	if location.Approximate != nil {
		location.place = *location.Approximate
	}
	text := strings.Join(slices.DeleteFunc([]string{location.City, location.Region, location.Country}, func(part string) bool { return part == "" }), ", ")
	if location.Timezone != "" {
		text = strings.TrimSpace(text + " (timezone " + location.Timezone + ")")
	}
	return text
}

// domainAllowed reports whether the URL's host matches a domain in domains or one of its subdomains
func domainAllowed(rawURL string, domains []string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(parsed.Hostname())
	return slices.ContainsFunc(domains, func(domain string) bool {
		domain = strings.ToLower(strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(domain, "https://"), "http://"), "/"))
		return host == domain || strings.HasSuffix(host, "."+domain)
	})
}

// domainsPermit reports whether the domain allowlist/blocklist permits the URL: when allowed is non-empty the host must match a domain or subdomain in allowed, and must not match any domain or subdomain in blocked
func domainsPermit(rawURL string, allowed, blocked []string) bool {
	return (len(allowed) == 0 || domainAllowed(rawURL, allowed)) && !domainAllowed(rawURL, blocked)
}

// Parse parses tool calls and validates structured output; text preceding the call block group is returned alongside the calls, and trailing content after the call blocks is discarded; when tool calls are optional, incomplete or wholly undeclared call blocks finish as plain text; complete call blocks emitted before a malformed one are kept
func (b ToolBridge) Parse(text string) (string, []ToolCall, error) {
	reply := b.parseReply(text)
	if reply.err == nil && reply.dropped != nil {
		logging.Warn(logging.SourceRequest, "Model emitted malformed call block; keeping complete tool calls", "reason", reply.dropped.Error(), "calls", len(reply.calls))
	}
	return reply.content, reply.calls, reply.err
}

// parsedReply is the outcome of parsing a reply: content is the text before the call blocks, calls are the resolved tool calls, err reports a reply that cannot be used at all, and dropped reports a malformed trailing call block that was skipped while the complete calls before it were kept
// (so the caller may ask the model to regenerate; the plugin writes the error back as a correction notice because the client never sees the dropped block)
type parsedReply struct {
	content string
	calls   []ToolCall
	err     error
	dropped error
}

// parseReply parses tool calls and validates structured output, reporting a malformed trailing call block separately from a reply that has no usable calls
func (b ToolBridge) parseReply(text string) parsedReply {
	if len(b.Definitions) > 0 {
		before, blocks, found, err := splitCallBlocks(text)
		if found {
			if strings.EqualFold(strings.TrimSpace(b.Choice), "none") {
				return parsedReply{err: fmt.Errorf("model returned a tool call when tool_choice=none")}
			}
			empty := strings.TrimSpace(before) == ""
			var dropped error
			if err != nil {
				switch {
				case len(blocks) > 0 && !b.requiresTool() && b.explicitTool() == "":
					// Keep the complete call blocks emitted before the malformed one; the caller decides whether to regenerate for the dropped block
					dropped = err
				case empty || b.requiresTool() || b.explicitTool() != "":
					return parsedReply{err: err}
				default:
					// The model malformed the call block, but the preceding text is a complete reply: finish as plain text instead of failing the whole response
					logging.Warn(logging.SourceRequest, "Model emitted incomplete call block; finishing as plain text", "reason", err.Error())
					return parsedReply{content: before}
				}
			}
			if b.SingleCall {
				blocks = blocks[:1]
			}
			calls, resolveErr := b.resolveCalls(blocks)
			if resolveErr != nil {
				if dropped != nil {
					return parsedReply{err: fmt.Errorf("%w; %w", resolveErr, dropped)}
				}
				return parsedReply{err: resolveErr}
			}
			if len(calls) == 0 {
				// The model only emitted undeclared tool calls: return the preceding text when tool calls are not required
				if empty {
					return parsedReply{err: fmt.Errorf("model returned undeclared tool %q", blocks[0].Name)}
				}
				return parsedReply{content: before, dropped: dropped}
			}
			return parsedReply{content: before, calls: calls, dropped: dropped}
		}
	}
	trimmed := stripJSONFence(strings.TrimSpace(text))

	if b.requiresTool() && !b.Truncated {
		return parsedReply{err: errMissingRequiredCall}
	}
	if len(b.Enum) > 0 && !b.Truncated {
		value := strings.Trim(trimmed, "\"'` \n")
		if !slices.Contains(b.Enum, value) {
			head := []rune(trimmed)
			return parsedReply{err: fmt.Errorf("model output is not one of the allowed enum values; prefix: %q", string(head[:min(len(head), 200)]))}
		}
		return parsedReply{content: value}
	}
	if len(b.JSONSchema) > 0 && (b.SchemaUnchecked || b.Truncated) {
		return parsedReply{content: trimmed}
	}
	if len(b.JSONSchema) > 0 {
		if err := validateJSONSchema(b.JSONSchema, []byte(trimmed)); err != nil {
			repaired := repairModelJSON(trimmed)
			if validateJSONSchema(b.JSONSchema, []byte(repaired)) != nil {
				head := []rune(trimmed)
				return parsedReply{err: fmt.Errorf("model output does not match JSON Schema: %w; prefix: %q", err, string(head[:min(len(head), 200)]))}
			}
			trimmed = repaired
		}
		return parsedReply{content: trimmed}
	}
	return parsedReply{content: text}
}

// repairModelJSON repairs JSON emitted by the model: escapes invalid backslash escapes and control characters inside strings, and closes missing brackets according to nesting
func repairModelJSON(text string) string {
	var builder strings.Builder
	var closers []byte
	inString := false
	for index := 0; index < len(text); index++ {
		char := text[index]
		if inString {
			switch {
			case char == '\\' && index+1 < len(text) && validEscape(text[index+1:]):
				builder.WriteByte(char)
				index++
				char = text[index]
			case char == '\\':
				builder.WriteString(`\\`)
				continue
			case char == '"':
				inString = false
			case char < 0x20:
				fmt.Fprintf(&builder, `\u%04x`, char)
				continue
			}
			builder.WriteByte(char)
			continue
		}
		switch char {
		case '"':
			inString = true
		case '{':
			closers = append(closers, '}')
		case '[':
			closers = append(closers, ']')
		case '}', ']':
			for len(closers) > 0 && closers[len(closers)-1] != char {
				builder.WriteByte(closers[len(closers)-1])
				closers = closers[:len(closers)-1]
			}
			if len(closers) > 0 {
				closers = closers[:len(closers)-1]
			}
		}
		builder.WriteByte(char)
	}
	for index := len(closers) - 1; index >= 0; index-- {
		builder.WriteByte(closers[index])
	}
	return builder.String()
}

// validEscape reports whether the content after a backslash is a valid JSON string escape
func validEscape(rest string) bool {
	switch rest[0] {
	case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		return true
	case 'u':
		if len(rest) < 5 {
			return false
		}
		_, err := strconv.ParseUint(rest[1:5], 16, 16)
		return err == nil
	}
	return false
}

func (b ToolBridge) hasTool(name string) bool {
	return b.tool(name).Name != ""
}

func (b ToolBridge) tool(name string) ToolDefinition {
	for _, definition := range b.Definitions {
		if definition.Name == name {
			return definition
		}
	}
	return ToolDefinition{}
}

func (b ToolBridge) requiresTool() bool {
	if len(b.Definitions) == 0 {
		return false
	}
	choice := strings.TrimSpace(strings.ToLower(b.Choice))
	return choice == "required" || (choice != "" && choice != "auto" && choice != "none")
}

func validateHostedOutput(output CandidateOutput, bridge ToolBridge) error {
	if bridge.disallowsHostedTools() {
		if len(output.Codes) > 0 || len(output.Citations) > 0 || hasGeneratedImage(output) {
			return fmt.Errorf("model used a built-in tool when tool_choice=none")
		}
		return nil
	}
	if bridge.RequireCodeExecution && len(output.Codes) == 0 {
		return fmt.Errorf("Gemini Web did not execute the required code tool")
	}
	if bridge.RequireWebSearch && len(output.Citations) == 0 {
		return fmt.Errorf("Gemini Web did not execute the required search tool")
	}
	if bridge.RequireImageGeneration && !hasGeneratedImage(output) {
		return fmt.Errorf("Gemini Web did not execute the required image generation tool")
	}
	if bridge.RequireHostedTool && len(output.Codes) == 0 && len(output.Citations) == 0 && !hasGeneratedImage(output) {
		return fmt.Errorf("Gemini Web did not execute a required built-in tool")
	}
	return nil
}

func (b ToolBridge) disallowsHostedTools() bool {
	return strings.EqualFold(strings.TrimSpace(b.Choice), "none")
}

// explicitChoicePrefix is the prefix in Choice for naming a specific function, distinguishing it from modes like auto, none, and required
const explicitChoicePrefix = "function:"

func (b ToolBridge) explicitTool() string {
	choice := strings.TrimSpace(b.Choice)
	if name, ok := strings.CutPrefix(choice, explicitChoicePrefix); ok {
		return name
	}
	switch strings.ToLower(choice) {
	case "", "auto", "none", "required", "any":
		return ""
	default:
		return choice
	}
}

// checkExplicitTool returns an error if tool_choice selects an undeclared function tool
func (b ToolBridge) checkExplicitTool() error {
	if name := b.explicitTool(); name != "" && len(b.Definitions) > 0 && !b.hasTool(name) {
		return fmt.Errorf("tool_choice selected undeclared tool %q", name)
	}
	return nil
}

func stripJSONFence(text string) string {
	if !strings.HasPrefix(text, "```") || !strings.HasSuffix(text, "```") {
		return text
	}
	lines := strings.Split(text, "\n")
	if len(lines) < 3 {
		return text
	}
	return strings.TrimSpace(strings.Join(lines[1:len(lines)-1], "\n"))
}

// validateJSONSchema validates a JSON value against Schema; if the Schema fails to compile, only JSON syntax is validated
func validateJSONSchema(schemaDocument json.RawMessage, instanceDocument []byte) error {
	if len(schemaDocument) == 0 {
		return nil
	}
	schema, compileErr := compileJSONSchema(schemaDocument)
	decoder := json.NewDecoder(bytes.NewReader(instanceDocument))
	decoder.UseNumber()
	var instance interface{}
	if err := decoder.Decode(&instance); err != nil {
		return err
	}
	if err := ensureJSONEnd(decoder); err != nil {
		return err
	}
	if compileErr != nil {
		return nil
	}
	return schema.Validate(instance)
}

// schemaResourceURL is the resource URI used when compiling a request JSON Schema and referenced in validation errors
const schemaResourceURL = "mem:///schema.json"

const maxCompiledSchemas = 256

type compiledSchemaEntry struct {
	schema *jsonschema.Schema
	err    error
}

var compiledSchemaCache = struct {
	sync.RWMutex
	items map[[32]byte]compiledSchemaEntry
}{items: make(map[[32]byte]compiledSchemaEntry)}

// compileJSONSchema compiles a request JSON Schema, resolving $ref strictly within the schema and JSON Schema meta-schemas, cached by SHA-256 content hash.
func compileJSONSchema(schemaDocument json.RawMessage) (*jsonschema.Schema, error) {
	key := sha256.Sum256(schemaDocument)
	compiledSchemaCache.RLock()
	cached, ok := compiledSchemaCache.items[key]
	compiledSchemaCache.RUnlock()
	if ok {
		return cached.schema, cached.err
	}

	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(jsonschema.SchemeURLLoader{})
	schemaDecoder := json.NewDecoder(bytes.NewReader(schemaDocument))
	schemaDecoder.UseNumber()
	var schemaResource interface{}
	if err := schemaDecoder.Decode(&schemaResource); err != nil {
		return nil, err
	}
	if err := compiler.AddResource(schemaResourceURL, schemaResource); err != nil {
		return nil, err
	}
	schema, err := compiler.Compile(schemaResourceURL)

	compiledSchemaCache.Lock()
	if len(compiledSchemaCache.items) >= maxCompiledSchemas {
		clear(compiledSchemaCache.items)
	}
	compiledSchemaCache.items[key] = compiledSchemaEntry{schema: schema, err: err}
	compiledSchemaCache.Unlock()
	return schema, err
}

func ensureJSONEnd(decoder *json.Decoder) error {
	var extra interface{}
	err := decoder.Decode(&extra)
	if err == io.EOF {
		return nil
	}
	if err == nil {
		return fmt.Errorf("JSON contains multiple top-level values")
	}
	return err
}

func assignToolCallIDs(calls []ToolCall, responseID string) []ToolCall {
	result := append([]ToolCall(nil), calls...)
	for index := range result {
		result[index].ID = fmt.Sprintf("call_%s_%d", responseID, index+1)
	}
	return result
}
