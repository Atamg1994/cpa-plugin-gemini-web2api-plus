package adapter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// callStartPattern matches the start of a call block, including backslash-escaped brackets emitted by upstream Markdown
var callStartPattern = regexp.MustCompile(`\\?\[\s*Call\s*\\?:\s*([^\]\r\n\\]+?)\s*\\?\]`)

// argStartPattern matches an argument block start at position 0
var argStartPattern = regexp.MustCompile(`^\\?\[\s*Arg\s*\\?:\s*([^\]\r\n\\]+?)\s*\\?\]`)

// argEndPattern matches an argument block end at position 0
var argEndPattern = regexp.MustCompile(`^\\?\[\s*\\?/\s*Arg\s*\\?\]`)

// callEndPattern matches a call block end at position 0
var callEndPattern = regexp.MustCompile(`^\\?\[\s*\\?/\s*Call\s*\\?\]`)

// transcriptEndAtPattern matches echoed transcript turn-end markers at position 0
var transcriptEndAtPattern = regexp.MustCompile(`^<\|(?:im_end|model)\|>`)

// callEndAnywherePattern matches a call block end at any position
var callEndAnywherePattern = regexp.MustCompile(`\\?\[\s*\\?/\s*Call\s*\\?\]`)

// callsComplete reports whether text ends with a complete call block (only whitespace after the last call end marker)
func callsComplete(text string) bool {
	text = strings.TrimRightFunc(text, unicode.IsSpace)
	locations := callEndAnywherePattern.FindAllStringIndex(text, -1)
	return len(locations) > 0 && locations[len(locations)-1][1] == len(text)
}

// structureAnywherePattern matches an argument start, argument end, or call end at any position
var structureAnywherePattern = regexp.MustCompile(`\\?\[\s*(?:Arg\s*\\?:|\\?/\s*(?:Arg|Call)\s*\\?\])`)

// backtickRunPattern matches contiguous runs of backticks
var backtickRunPattern = regexp.MustCompile("`+")

// callBlock represents a call block in a reply: tool name and raw arguments in appearance order
type callBlock struct {
	Name string
	Args []callArg
}

// callArg represents an argument in a call block: argument name and raw value
type callArg struct {
	Name  string
	Value string
}

// callStartAtPattern matches a call block start at position 0
var callStartAtPattern = regexp.MustCompile(`^` + callStartPattern.String())

// firstCallStart returns the byte span of the first call block start outside code spans and fenced code blocks (matches inside code are examples); checks only at '[' positions
func firstCallStart(text string) []int {
	for from := 0; from < len(text); {
		bracket := strings.IndexByte(text[from:], '[')
		if bracket < 0 {
			return nil
		}
		start := from + bracket
		if start > from && text[start-1] == '\\' {
			start--
		}
		match := callStartAtPattern.FindStringIndex(text[start:])
		if match == nil {
			from += bracket + 1
			continue
		}
		location := []int{start, start + match[1]}
		if inside, _ := codeSpanAt(text, location[0]); !inside && !gemini.InFencedCode(text, location[0]) {
			return location
		}
		from = location[1]
	}
	return nil
}

// codeSpanAt checks how byte position relates to inline code on its line (a backtick run paired with the next equal-length run): inside means within an inline code span; unclosed means an unclosed backtick run precedes position on that line
func codeSpanAt(text string, position int) (inside, unclosed bool) {
	start := strings.LastIndexByte(text[:position], '\n') + 1
	end := len(text)
	if newline := strings.IndexByte(text[position:], '\n'); newline >= 0 {
		end = position + newline
	}
	runs := backtickRunPattern.FindAllStringIndex(text[start:end], -1)
	for index := 0; index < len(runs) && runs[index][0]+start < position; index++ {
		size := runs[index][1] - runs[index][0]
		closing := slices.IndexFunc(runs[index+1:], func(run []int) bool { return run[1]-run[0] == size })
		if closing < 0 {
			unclosed = true
			continue
		}
		index += closing + 1
		if runs[index][0]+start >= position {
			return true, unclosed
		}
	}
	return false, unclosed
}

// dropUnfinishedCalls strips incomplete call blocks from the end starting at the last call start, returning a reply with only complete call blocks
func dropUnfinishedCalls(text string) string {
	for {
		location := firstCallStart(text)
		if _, _, found, err := splitCallBlocks(text); !found || err == nil {
			return text
		}
		starts := callStartPattern.FindAllStringIndex(text[location[0]:], -1)
		text = strings.TrimRightFunc(text[:location[0]+starts[len(starts)-1][0]], unicode.IsSpace)
	}
}

// splitCallBlocks splits a reply into text before call blocks and contiguous call blocks, discarding trailing text; found is true if a call start was found, and returns an error if a call block is incomplete
func splitCallBlocks(text string) (before string, blocks []callBlock, found bool, err error) {
	location := firstCallStart(text)
	if location == nil {
		return "", nil, false, nil
	}
	before = strings.TrimRightFunc(text[:location[0]], unicode.IsSpace)
	rest := text[location[0]:]
	for {
		start := callStartPattern.FindStringSubmatchIndex(rest)
		if start == nil || start[0] != 0 {
			return before, blocks, true, nil
		}
		block := callBlock{Name: strings.TrimSpace(rest[start[2]:start[3]])}
		rest = rest[start[1]:]
		argClosed := false
		for {
			rest = strings.TrimLeftFunc(rest, unicode.IsSpace)
			if end := callEndPattern.FindStringIndex(rest); end != nil {
				rest = rest[end[1]:]
				break
			}
			if next := callStartPattern.FindStringIndex(rest); next != nil && next[0] == 0 {
				break
			}
			arg := argStartPattern.FindStringSubmatchIndex(rest)
			if arg == nil {
				// Models occasionally omit [/Call] at turn end or emit <|im_end|> / <|model|> instead;
				// accept the block when the last argument was cleanly closed by [/Arg] or a closing fence.
				if argClosed && (rest == "" || transcriptEndAtPattern.MatchString(rest)) {
					rest = ""
					break
				}
				head := []rune(rest)
				// Complete blocks collected before the malformed one stay valid; they are returned alongside the error so the caller can salvage them
				return before, blocks, true, fmt.Errorf("incomplete call block for tool %q; remaining prefix: %q", block.Name, string(head[:min(len(head), 200)]))
			}
			value, remaining, closed := argValue(rest[arg[1]:])
			block.Args = append(block.Args, callArg{Name: strings.TrimSpace(rest[arg[2]:arg[3]]), Value: restoreMarkers(value)})
			argClosed = closed
			rest = strings.TrimLeftFunc(remaining, unicode.IsSpace)
			if end := argEndPattern.FindStringIndex(rest); end != nil {
				rest = rest[end[1]:]
				argClosed = true
			}
		}
		blocks = append(blocks, block)
		rest = strings.TrimLeftFunc(rest, unicode.IsSpace)
	}
}

// argValue extracts an argument value, remaining text, and whether the argument was cleanly terminated: for fenced code blocks, takes raw content up to the first closing fence immediately followed by a structural marker, echoed turn-end marker, or end of reply; for unfenced values, reads up to the next structural marker and strips a standalone trailing closing fence if the opening fence was omitted
func argValue(text string) (string, string, bool) {
	body := strings.TrimLeft(text, " \t")
	if newline := strings.IndexByte(body, '\n'); newline >= 0 && strings.TrimSpace(body[:newline]) == "" {
		body = strings.TrimLeft(body[newline+1:], " \t")
	}
	fence := len(body) - len(strings.TrimLeft(body, "`"))
	if fence < 3 {
		end := len(body)
		closed := false
		if location := structureAnywherePattern.FindStringIndex(body); location != nil {
			end = location[0]
			closed = true
		}
		value := strings.TrimSpace(body[:end])
		if newline := strings.LastIndexByte(value, '\n'); newline >= 0 {
			if last := strings.TrimSpace(value[newline+1:]); len(last) >= 3 && strings.Trim(last, "`") == "" {
				value = strings.TrimRight(value[:newline], " \t\r")
			}
		}
		return value, body[end:], closed
	}
	newline := strings.IndexByte(body, '\n')
	if newline < 0 {
		return "", "", false
	}
	content := body[newline+1:]
	for offset := 0; ; {
		line := strings.IndexByte(content[offset:], '\n')
		current, next := content[offset:], len(content)
		if line >= 0 {
			current, next = content[offset:offset+line], offset+line+1
		}
		trimmed := strings.TrimSpace(current)
		if len(trimmed) >= fence && strings.Trim(trimmed, "`") == "" && structureFollows(content[next:]) {
			return strings.TrimSuffix(content[:max(offset-1, 0)], "\r"), content[next:], true
		}
		if line < 0 {
			return strings.TrimRight(content, "\r\n"), "", false
		}
		offset = next
	}
}

// structureFollows reports whether a closing code fence is immediately followed by an arg end, next arg, call end, next call, echoed turn-end marker, or end of reply
func structureFollows(after string) bool {
	rest := strings.TrimLeftFunc(after, unicode.IsSpace)
	if rest == "" || argEndPattern.MatchString(rest) || argStartPattern.MatchString(rest) || callEndPattern.MatchString(rest) || transcriptEndAtPattern.MatchString(rest) {
		return true
	}
	location := callStartPattern.FindStringIndex(rest)
	return location != nil && location[0] == 0
}

// resolveCalls converts call blocks into tool calls per declarations (stripping leading underscores when matching tool names and coercing/validating arguments per Schema); drops undeclared tool calls when tools are optional
func (b ToolBridge) resolveCalls(blocks []callBlock) ([]ToolCall, error) {
	if len(blocks) == 0 {
		return nil, fmt.Errorf("model returned empty tool calls")
	}
	calls := make([]ToolCall, 0, len(blocks))
	for index, block := range blocks {
		name := block.Name
		if !b.hasTool(name) && b.hasTool(strings.TrimLeft(name, "_")) {
			name = strings.TrimLeft(name, "_")
		}
		if !b.hasTool(name) {
			if b.requiresTool() || b.explicitTool() != "" {
				return nil, fmt.Errorf("model returned undeclared tool %q", block.Name)
			}
			// Model emitted an undeclared tool call (e.g. a built-in web tool): drop it when tools are optional instead of failing the reply.
			logging.Warn(logging.SourceRequest, "Dropping undeclared tool call returned by model", "tool", block.Name)
			continue
		}
		if b.explicitTool() != "" && name != b.explicitTool() {
			return nil, fmt.Errorf("model returned tool %q, expected %q", name, b.explicitTool())
		}
		arguments, err := typedArguments(b.tool(name).Parameters, block.Args)
		if err != nil {
			return nil, fmt.Errorf("invalid arguments for tool %q: %w", name, err)
		}
		if err := validateJSONSchema(b.tool(name).Parameters, arguments); err != nil {
			return nil, fmt.Errorf("arguments for tool %q do not match parameter schema: %w", name, err)
		}
		calls = append(calls, ToolCall{ID: fmt.Sprintf("call_%d", index+1), Name: name, Arguments: arguments})
	}
	return calls, nil
}

// typedArguments builds a JSON object from raw argument values according to the parameter schema; empty optional non-string arguments are omitted instead of failing validation
func typedArguments(parameters json.RawMessage, args []callArg) (json.RawMessage, error) {
	required := requiredProperties(parameters)
	object := make(map[string]json.RawMessage, len(args))
	for _, arg := range args {
		schema := propertySchema(parameters, parameters, arg.Name, map[string]bool{})
		if strings.TrimSpace(arg.Value) == "" && !required[arg.Name] && schema != nil {
			if types := schemaTypes(parameters, schema, map[string]bool{}); len(types) > 0 && !types["string"] && !types["null"] {
				continue
			}
		}
		value, err := typedValue(parameters, schema, arg.Value)
		if err != nil {
			return nil, fmt.Errorf("argument %q %w", arg.Name, err)
		}
		object[arg.Name] = value
	}
	return marshalJSON(object)
}

// requiredProperties collects required property names declared by the schema and its allOf branches
func requiredProperties(schema json.RawMessage) map[string]bool {
	names := map[string]bool{}
	var node struct {
		Required []string          `json:"required"`
		AllOf    []json.RawMessage `json:"allOf"`
	}
	if json.Unmarshal(schema, &node) != nil {
		return names
	}
	for _, name := range node.Required {
		names[name] = true
	}
	for _, branch := range node.AllOf {
		for name := range requiredProperties(branch) {
			names[name] = true
		}
	}
	return names
}

// propertySchema returns the sub-schema for parameter name: checks properties, expands local $ref and allOf, then falls back to additionalProperties; seen tracks visited refs
func propertySchema(root, schema json.RawMessage, name string, seen map[string]bool) json.RawMessage {
	var node struct {
		Properties           map[string]json.RawMessage `json:"properties"`
		Ref                  string                     `json:"$ref"`
		AllOf                []json.RawMessage          `json:"allOf"`
		AdditionalProperties json.RawMessage            `json:"additionalProperties"`
	}
	if json.Unmarshal(schema, &node) != nil {
		return nil
	}
	if property, ok := node.Properties[name]; ok {
		return property
	}
	branches := node.AllOf
	if node.Ref != "" && !seen[node.Ref] {
		seen[node.Ref] = true
		branches = append(branches, schemaRef(root, node.Ref))
	}
	for _, branch := range branches {
		if property := propertySchema(root, branch, name, seen); property != nil {
			return property
		}
	}
	return node.AdditionalProperties
}

// marshalJSON encodes JSON like JSON.stringify without escaping HTML characters
func marshalJSON(value any) (json.RawMessage, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n")), nil
}

// typedValue converts raw text according to allowed Schema types: keeps raw text if only string is allowed; parses non-string JSON of an allowed type; falls back to repaired JSON and plain scalar text (numbers written as prose, capitalized booleans) when the declared type is not string; uses JSON if untyped and valid, else raw text; keeps raw text when string is allowed
func typedValue(root, schema json.RawMessage, raw string) (json.RawMessage, error) {
	types := schemaTypes(root, schema, map[string]bool{})
	if len(types) == 1 && types["string"] {
		return marshalJSON(raw)
	}
	trimmed := strings.TrimSpace(raw)
	if normalized, ok := decodeTypedJSON(trimmed, types); ok {
		return normalized, nil
	}
	if unescaped := unescapeMarkdownJSON(trimmed); unescaped != trimmed {
		trimmed = unescaped
		if normalized, ok := decodeTypedJSON(trimmed, types); ok {
			return normalized, nil
		}
	}
	if len(types) > 0 && !types["string"] {
		if repaired := repairModelJSON(trimmed); repaired != trimmed {
			if normalized, ok := decodeTypedJSON(repaired, types); ok {
				return normalized, nil
			}
		}
		if normalized, ok := coerceScalarText(trimmed, types); ok {
			return normalized, nil
		}
	}
	if len(types) == 0 || types["string"] {
		return marshalJSON(raw)
	}
	return nil, fmt.Errorf("raw value is not JSON of type %s", strings.Join(slices.Sorted(maps.Keys(types)), ", "))
}

// numericTextPattern matches a plain number optionally followed by a unit word, as models sometimes write "101" as "101 lines"
var numericTextPattern = regexp.MustCompile(`(?i)^([-+]?[0-9][0-9_]*(?:\.[0-9]+)?)\s*(?:lines?|rows?|chars?|characters?|bytes?|px|pts?)?$`)

// coerceScalarText converts plain scalar argument text into a declared number, integer, or boolean type
func coerceScalarText(trimmed string, types map[string]bool) (json.RawMessage, bool) {
	if types["boolean"] {
		switch strings.ToLower(strings.TrimSpace(trimmed)) {
		case "true", "yes":
			return json.RawMessage("true"), true
		case "false", "no":
			return json.RawMessage("false"), true
		}
	}
	if !types["number"] && !types["integer"] {
		return nil, false
	}
	match := numericTextPattern.FindStringSubmatch(trimmed)
	if match == nil {
		return nil, false
	}
	digits := strings.TrimPrefix(strings.ReplaceAll(match[1], "_", ""), "+")
	if strings.Contains(digits, ".") {
		if !types["number"] {
			return nil, false
		}
		if _, err := strconv.ParseFloat(digits, 64); err != nil {
			return nil, false
		}
		return json.RawMessage(digits), true
	}
	if _, err := strconv.ParseFloat(digits, 64); err != nil {
		return nil, false
	}
	return json.RawMessage(digits), true
}

func decodeTypedJSON(trimmed string, types map[string]bool) (json.RawMessage, bool) {
	if trimmed == "" {
		return nil, false
	}
	decoder := json.NewDecoder(strings.NewReader(trimmed))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil || ensureJSONEnd(decoder) != nil {
		return nil, false
	}
	kind := jsonKind(value)
	if kind != "string" && (len(types) == 0 || types[kind] || kind == "integer" && types["number"]) {
		return json.RawMessage(trimmed), true
	}
	return nil, false
}

// unescapeMarkdownJSON strips backslash escapes that upstream Markdown rendering occasionally inserts before structural JSON brackets or underscores.
func unescapeMarkdownJSON(text string) string {
	var replacer = strings.NewReplacer(
		`\[`, `[`,
		`\]`, `]`,
		`\{`, `{`,
		`\}`, `}`,
		`\_`, `_`,
	)
	return replacer.Replace(text)
}

// schemaTypes collects JSON types declared via type, anyOf, oneOf, allOf, enum, const, and local $ref; seen tracks visited refs
func schemaTypes(root, schema json.RawMessage, seen map[string]bool) map[string]bool {
	var node struct {
		Type  json.RawMessage   `json:"type"`
		Ref   string            `json:"$ref"`
		AnyOf []json.RawMessage `json:"anyOf"`
		OneOf []json.RawMessage `json:"oneOf"`
		AllOf []json.RawMessage `json:"allOf"`
		Enum  []any             `json:"enum"`
		Const json.RawMessage   `json:"const"`
	}
	types := map[string]bool{}
	if json.Unmarshal(schema, &node) != nil {
		return types
	}
	var single string
	var multiple []string
	if json.Unmarshal(node.Type, &single) == nil && single != "" {
		types[strings.ToLower(single)] = true
	} else if json.Unmarshal(node.Type, &multiple) == nil {
		for _, name := range multiple {
			types[strings.ToLower(name)] = true
		}
	}
	branches := slices.Concat(node.AnyOf, node.OneOf, node.AllOf)
	if node.Ref != "" && !seen[node.Ref] {
		seen[node.Ref] = true
		branches = append(branches, schemaRef(root, node.Ref))
	}
	for _, branch := range branches {
		for name := range schemaTypes(root, branch, seen) {
			types[name] = true
		}
	}
	var fixed any
	if json.Unmarshal(node.Const, &fixed) == nil {
		node.Enum = append(node.Enum, fixed)
	}
	for _, value := range node.Enum {
		types[jsonKind(value)] = true
	}
	return types
}

// schemaRef resolves a local JSON Pointer ref inside root, returning nil if not found
func schemaRef(root json.RawMessage, ref string) json.RawMessage {
	pointer, local := strings.CutPrefix(ref, "#")
	if !local {
		return nil
	}
	current := root
	for _, token := range strings.Split(pointer, "/")[1:] {
		var object map[string]json.RawMessage
		if json.Unmarshal(current, &object) != nil {
			return nil
		}
		current = object[strings.NewReplacer("~1", "/", "~0", "~").Replace(token)]
	}
	return current
}

// jsonKind returns the JSON Schema type name of a decoded JSON value, reporting integers as "integer"
func jsonKind(value any) string {
	switch typed := value.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case json.Number:
		if rational, ok := new(big.Rat).SetString(typed.String()); ok && rational.IsInt() {
			return "integer"
		}
		return "number"
	case float64:
		if typed == float64(int64(typed)) {
			return "integer"
		}
		return "number"
	case []any:
		return "array"
	default:
		return "object"
	}
}

// writeCallBlock formats a tool call into the prompt per the Tool Protocol: one code block per argument, raw text for strings and JSON for other types
func writeCallBlock(builder *strings.Builder, name string, arguments json.RawMessage) {
	startBlock(builder)
	fmt.Fprintf(builder, "[Call:%s]\n", name)
	var object map[string]json.RawMessage
	if json.Unmarshal(arguments, &object) == nil {
		for _, key := range slices.Sorted(maps.Keys(object)) {
			text := string(object[key])
			if strings.HasPrefix(text, `"`) {
				_ = json.Unmarshal(object[key], &text)
			}
			fmt.Fprintf(builder, "[Arg:%s]\n%s[/Arg]\n", key, fenced(text))
		}
	}
	builder.WriteString("[/Call]\n")
}

// toolCallRef holds the ID and name of a historical tool call
type toolCallRef struct {
	ID   string
	Name string
}

// labelToolCalls populates labels with call-ID to result-label mappings for one turn: plain name if called once, or "name #index" if called multiple times
func labelToolCalls(labels map[string]string, calls []toolCallRef) {
	total := map[string]int{}
	for _, call := range calls {
		total[call.Name]++
	}
	current := map[string]int{}
	for _, call := range calls {
		current[call.Name]++
		labels[call.ID] = call.Name
		if total[call.Name] > 1 {
			labels[call.ID] = fmt.Sprintf("%s #%d", call.Name, current[call.Name])
		}
	}
}

// failedResult is the prompt placeholder for a failed tool result with no output
const failedResult = "(execution failed with no output)"

// writeResultBlock formats a tool result into the prompt with its raw text inside a code block, or a placeholder when empty
func writeResultBlock(builder *strings.Builder, name string, content string) {
	if strings.TrimSpace(content) == "" {
		content = "(execution completed with no output)"
	}
	startBlock(builder)
	fmt.Fprintf(builder, "[Result:%s]\n%s[/Result]\n", name, fenced(content))
}

// startBlock ensures a structural block begins on a new line
func startBlock(builder *strings.Builder) {
	if builder.Len() > 0 && !strings.HasSuffix(builder.String(), "\n") {
		builder.WriteByte('\n')
	}
}

var (
	// transcriptMarker matches transcript turn markers
	transcriptMarker = regexp.MustCompile(`<\|im_(start|end)\|>`)
	// markerEntity matches entity-encoded turn markers; group 1 captures extra amp; layers from literal entities in source text
	markerEntity = regexp.MustCompile(`&((?:amp;)*)lt;\|im_(start|end)\|&gt;`)
)

// escapeMarkers adds an escape layer to existing literal entities and entity-encodes transcript turn markers
func escapeMarkers(text string) string {
	text = markerEntity.ReplaceAllString(text, "&amp;${1}lt;|im_${2}|&gt;")
	return transcriptMarker.ReplaceAllString(text, "&lt;|im_${1}|&gt;")
}

// restoreMarkers decodes entity-encoded turn markers in tool arguments back into markers and unescapes one layer of literal entities
func restoreMarkers(text string) string {
	return markerEntity.ReplaceAllStringFunc(text, func(entity string) string {
		if rest, layered := strings.CutPrefix(entity, "&amp;"); layered {
			return "&" + rest
		}
		return "<" + entity[len("&lt;"):len(entity)-len("&gt;")] + ">"
	})
}

// fenced wraps raw text in a code block, entity-encoding turn markers and using a fence at least 3 backticks and longer than any backtick run in text
func fenced(text string) string {
	if strings.Contains(text, "|im_") {
		text = escapeMarkers(text)
	}
	fence := strings.Repeat("`", max(3, longestBacktickRun(text)+1))
	return fence + "\n" + text + "\n" + fence + "\n"
}
