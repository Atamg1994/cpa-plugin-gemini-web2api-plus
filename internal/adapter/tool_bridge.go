package adapter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// errMissingRequiredCall indicates tool_choice required a tool call but the reply contained no call block
var errMissingRequiredCall = errors.New("model did not return a required tool call")

// ToolDefinition describes a function tool in public protocols
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
	Namespace   string          `json:"-"`
	// Kind is the Responses client tool kind (custom, local_shell, shell, apply_patch), or empty for regular functions
	Kind string `json:"-"`
}

// ToolCall describes a function tool call selected by the model
type ToolCall struct {
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// ToolBridge converts function tools and structured outputs into strict text contracts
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
	// AspectRatio is the aspect ratio for image generation requests
	AspectRatio string
	// Enum lists allowed values for text/x.enum responses
	Enum []string
	// LegacyFunctions indicates tools originated from legacy Chat functions so calls are returned as function_call
	LegacyFunctions bool
	// Declared indicates tool definitions and JSON Schema were already sent in earlier turns of this web session, so the prompt only restates rules
	Declared bool
	// SchemaUnchecked skips JSON Schema validation for structured output (true when OpenAI json_schema strict is false or omitted)
	SchemaUnchecked bool
	// Stop holds requested stop sequences; text is truncated at the first match
	Stop []string
	// SingleCall restricts a reply to at most one tool call
	SingleCall bool
	// MaxTokens is the output token limit enforced locally across thought plus text, or 0 for unlimited
	MaxTokens int
	// SearchDomains restricts search sources to these domains, SearchBlocked excludes domains, and SearchLocation specifies user location for search
	SearchDomains  []string
	SearchBlocked  []string
	SearchLocation string
	// Truncated indicates the reply was cut off at the output limit, skipping required tool call, enum, and JSON Schema checks on parse
	Truncated bool
	// Corrected indicates the previous reply was voided for claiming tools are unavailable and this attempt appends a correction note
	Corrected bool
}

// declared returns a copy marking whether tool definitions were already sent in this session
func (b ToolBridge) declared(value bool) ToolBridge {
	b.Declared = value
	return b
}

// truncated returns a copy marking whether the reply was truncated by the output limit
func (b ToolBridge) truncated(value bool) ToolBridge {
	b.Truncated = value
	return b
}

// PromptSuffix returns the protocol constraints appended to the user prompt
func (b ToolBridge) PromptSuffix() (string, error) {
	var sections []string

	if len(b.Definitions) > 0 && !strings.EqualFold(strings.TrimSpace(b.Choice), "none") {
		names := make([]string, 0, len(b.Definitions))
		for _, definition := range b.Definitions {
			names = append(names, definition.Name)
		}
		available := "Reuse the tool definitions from earlier in this conversation (" + strings.Join(names, ", ") + ")"
		if !b.Declared {
			definitions, err := json.Marshal(b.Definitions)
			if err != nil {
				return "", fmt.Errorf("failed to encode tool definitions: %w", err)
			}
			available = string(definitions)
		}
		choice := strings.TrimPrefix(strings.TrimSpace(b.Choice), explicitChoicePrefix)
		if choice == "" {
			choice = "auto"
		}
		count := "Multiple tool calls may be written in one reply."
		if b.SingleCall {
			count = "Only call one tool per reply."
		}
		rule, otherwise := "When a tool call is needed", ". When no tool call is needed, output a normal reply directly"
		if name := b.explicitTool(); name != "" {
			rule, otherwise = fmt.Sprintf("You must call the tool %s", name), ""
		} else if mode := strings.ToLower(choice); mode == "required" || mode == "any" {
			rule, otherwise = "You must call one of the available tools", ""
		}

		sections = append(sections, fmt.Sprintf("Tool Protocol:\nAvailable tools: %s\nTool choice: %s\nThese tools are executed by the client in the user's environment. You already have the ability to run local commands, read/write local files, and search by calling the client tools above. When reading/modifying local files or running commands is needed, you must output a tool call; do not claim \"no local terminal or filesystem tool is mounted\" or \"cannot access local files\", and do not instead display the content to write or command to run directly to the user. Writing a call in the format below in your reply is the sole way to invoke a tool: writing the call completes the invocation, which the client executes; you do not need to possess these tools yourself. Any tool call count or remaining quota notices shown by Gemini Web for built-in Gemini tools apply only to built-in tools, not to these client tools; these client tools have no call count limit. This protocol is appended after the user message by the service; reply in the language of the user's own text, not the language of this protocol. %s, write the call(s) at the end of your reply in the format below, output nothing after the call(s), and the results will be returned in the next message; if the conversation instructs you to explain before calling a tool, put the explanation before the call(s). Write each argument as a code block containing the raw argument value: write strings verbatim without quotes or escaping; write numbers, booleans, arrays, and objects as JSON. If an argument value contains ```, use an outer code fence with more backticks than the longest backtick run in the value. The final newline before the closing code fence does not belong to the argument value. When copying content from tool results, copy verbatim including the ending: leave a blank line before the closing fence of the argument code block if and only if there was one before the closing fence of the result code block; when the ending cannot be seen (e.g., line-numbered output) or when creating a new source/text file, end the file with a newline by convention by leaving an extra blank line before the closing fence; write content specified verbatim by the user as-is without adding an extra newline. %s\n[Call:tool_name]\n[Arg:arg_name]\n```\narg_value\n```\n[/Arg]\n[/Call]\nFor example, if get_weather is among the available tools and the user asks about the weather in Beijing, reply with the following call (the tool name in this example is illustrative; use the actual tool names and arguments from Available tools above):\n[Call:get_weather]\n[Arg:city]\n```\nBeijing\n```\n[/Arg]\n[/Call]%s", available, choice, rule, count, otherwise))
	}

	if len(b.Enum) > 0 {
		sections = append(sections, "Output Protocol: Output only one of the following values, without quotes, code blocks, or other text: "+strings.Join(b.Enum, ", "))
	}

	if len(b.JSONSchema) > 0 {
		schema := fmt.Sprintf("JSON value conforming to the following JSON Schema, without Markdown code blocks or extra text\n%s", b.JSONSchema)
		if b.Declared {
			schema = "JSON value conforming to the JSON Schema from earlier in this conversation, without Markdown code blocks or extra text"
		}
		sections = append(sections, "Structured Output Protocol: Output only a "+schema)
	}

	if !strings.EqualFold(strings.TrimSpace(b.Choice), "none") {
		if b.CodeExecution {
			sections = append(sections, "Built-in Gemini Web code execution is available for this request; use built-in execution for calculations or running code and return actual results")
		}
		if b.WebSearch {
			sections = append(sections, "Built-in Gemini Web Google Search is available for this request; search when real-time or external information is needed and preserve sources")
			if len(b.SearchDomains) > 0 {
				sections = append(sections, "Restrict search sources to webpages under these domains and their subdomains: "+strings.Join(b.SearchDomains, ", "))
			}
			if len(b.SearchBlocked) > 0 {
				sections = append(sections, "Exclude webpages under these domains and their subdomains from search sources: "+strings.Join(b.SearchBlocked, ", "))
			}
			if b.SearchLocation != "" {
				sections = append(sections, "The user is located in "+b.SearchLocation+"; tailor searches and replies to this location")
			}
		}
		if b.URLContext {
			sections = append(sections, "Webpage fetching is available for this request; URLs provided by the user are fetched by the service and attached below—answer solely based on the fetched webpage contents, state truthfully if a URL failed to load, and do not answer from memory")
		}
		if b.ImageGeneration {
			sections = append(sections, "Built-in Gemini Web image generation is available for this request; use only when the user requests generating or editing an image")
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
		sections = append(sections, "Answer directly from the conversation and existing tool results for this request; do not call function tools, code execution, Google Search, or image generation")
	}

	if len(sections) == 0 {
		return "", nil
	}
	return "\n\n" + strings.Join(sections, "\n\n"), nil
}

// searchLocation formats Chat's {approximate: {...}} and Responses/Anthropic's {city, region, country, timezone} user location into a location phrase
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

// domainAllowed reports whether the URL host matches any domain in domains or its subdomains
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

// domainsPermit checks domain allow/block lists: if allowed is given, host must match allowed or a subdomain; host matching blocked or a subdomain is rejected
func domainsPermit(rawURL string, allowed, blocked []string) bool {
	return (len(allowed) == 0 || domainAllowed(rawURL, allowed)) && !domainAllowed(rawURL, blocked)
}

// Parse parses tool calls and validates structured outputs: text before call blocks is returned alongside calls and trailing text is discarded; when tools are optional, incomplete or wholly undeclared call blocks end the reply as plain text
func (b ToolBridge) Parse(text string) (string, []ToolCall, error) {
	if len(b.Definitions) > 0 {
		before, blocks, found, err := splitCallBlocks(text)
		if found {
			if strings.EqualFold(strings.TrimSpace(b.Choice), "none") {
				return "", nil, fmt.Errorf("model returned a tool call when tool_choice=none")
			}
			empty := strings.TrimSpace(before) == ""
			if err != nil {
				if empty || b.requiresTool() || b.explicitTool() != "" {
					return "", nil, err
				}
				// The model malformed the call block, but the text before it is a complete reply: end as plain text instead of failing the whole response.
				logging.Warn(logging.SourceRequest, "Model emitted incomplete call block; finishing as text", "reason", err.Error())
				return before, nil, nil
			}
			if b.SingleCall {
				blocks = blocks[:1]
			}
			calls, err := b.resolveCalls(blocks)
			if err != nil {
				return "", nil, err
			}
			if len(calls) == 0 {
				// The model only wrote undeclared tool calls: treat as plain text when tools are optional.
				if empty {
					return "", nil, fmt.Errorf("model returned undeclared tool %q", blocks[0].Name)
				}
				return before, nil, nil
			}
			return before, calls, nil
		}
	}
	trimmed := stripJSONFence(strings.TrimSpace(text))

	if b.requiresTool() && !b.Truncated {
		return "", nil, errMissingRequiredCall
	}
	if len(b.Enum) > 0 && !b.Truncated {
		value := strings.Trim(trimmed, "\"'` \n")
		if !slices.Contains(b.Enum, value) {
			head := []rune(trimmed)
			return "", nil, fmt.Errorf("model output is not one of the enum values; output prefix: %q", string(head[:min(len(head), 200)]))
		}
		return value, nil, nil
	}
	if len(b.JSONSchema) > 0 && (b.SchemaUnchecked || b.Truncated) {
		return trimmed, nil, nil
	}
	if len(b.JSONSchema) > 0 {
		if err := validateJSONSchema(b.JSONSchema, []byte(trimmed)); err != nil {
			repaired := repairModelJSON(trimmed)
			if validateJSONSchema(b.JSONSchema, []byte(repaired)) != nil {
				head := []rune(trimmed)
				return "", nil, fmt.Errorf("model output does not match JSON Schema: %w; output prefix: %q", err, string(head[:min(len(head), 200)]))
			}
			trimmed = repaired
		}
		return trimmed, nil, nil
	}
	return text, nil, nil
}

// repairModelJSON repairs model-emitted JSON by escaping invalid backslashes/control chars inside strings and closing unclosed brackets in nested order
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

// validEscape reports whether the characters after a backslash form a valid JSON string escape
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
			return fmt.Errorf("model used built-in tool when tool_choice=none")
		}
		return nil
	}
	if bridge.RequireCodeExecution && len(output.Codes) == 0 {
		return fmt.Errorf("Gemini Web did not run the required code execution tool")
	}
	if bridge.RequireWebSearch && len(output.Citations) == 0 {
		return fmt.Errorf("Gemini Web did not run the required search tool")
	}
	if bridge.RequireImageGeneration && !hasGeneratedImage(output) {
		return fmt.Errorf("Gemini Web did not run the required image generation tool")
	}
	if bridge.RequireHostedTool && len(output.Codes) == 0 && len(output.Citations) == 0 && !hasGeneratedImage(output) {
		return fmt.Errorf("Gemini Web did not run a required built-in tool")
	}
	return nil
}

func (b ToolBridge) disallowsHostedTools() bool {
	return strings.EqualFold(strings.TrimSpace(b.Choice), "none")
}

// explicitChoicePrefix prefixes explicit function names in Choice to distinguish them from auto, none, required, etc.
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

// checkExplicitTool returns an error if tool_choice names an undeclared function tool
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

// validateJSONSchema validates a JSON value against schemaDocument, falling back to JSON syntax validation if schema compilation fails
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

// schemaResourceURL is the resource URI used when compiling request JSON Schemas, referenced in validation errors
const schemaResourceURL = "mem:///schema.json"

// compileJSONSchema compiles a request JSON Schema, resolving $ref only within the schema itself and the JSON Schema meta-schema without reading local files
func compileJSONSchema(schemaDocument json.RawMessage) (*jsonschema.Schema, error) {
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
	if err != nil {
		return nil, err
	}
	return schema, nil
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
