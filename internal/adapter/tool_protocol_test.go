package adapter

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// TestToolBridgeParsesCallBlocks verifies that call block arguments extract raw code-block content without unescaping quotes, backslashes, or newlines, and handle longer/shorter outer fences, backslash-escaped brackets, spaced or underscore-prefixed tool names, missing arg end markers, unfenced args, and missing opening fences
func TestToolBridgeParsesCallBlocks(t *testing.T) {
	bridge := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "bash", Parameters: json.RawMessage(`{"type":"object","properties":{"command":{"type":"string"}},"required":["command"]}`)}}}
	raw := "printf 'name=\"torrents\"'\ntype C:\\new\\table.txt \\d+"
	nested := "cat <<EOF\n```python\nprint(\"x\")\n```\nEOF"
	cases := []struct {
		name    string
		reply   string
		command string
	}{
		{"raw text", "[Call:bash]\n[Arg:command]\n```\n" + raw + "\n```\n[/Arg]\n[/Call]", raw},
		{"trailing newline", "[Call:bash]\n[Arg:command]\n```\nls\n\n```\n[/Arg]\n[/Call]", "ls\n"},
		{"longer fence", "[Call:bash]\n[Arg:command]\n````\n" + nested + "\n````\n[/Arg]\n[/Call]", nested},
		{"short fence", "[Call:bash]\n[Arg:command]\n```\n" + nested + "\n```\n[/Arg]\n[/Call]", nested},
		{"escaped brackets", "\\[Call:bash\\]\n\\[Arg:command\\]\n```\nls\n```\n\\[/Arg\\]\n\\[/Call\\]", "ls"},
		{"name spacing", "[Call: _bash ]\n[Arg: command ]\n```\nls\n```\n[/Arg]\n[/Call]", "ls"},
		{"missing arg end", "[Call:bash]\n[Arg:command]\n```\nls\n```\n[/Call]", "ls"},
		{"unfenced", "[Call:bash]\n[Arg:command]\nls -la\n[/Arg]\n[/Call]", "ls -la"},
		{"missing opening fence", "[Call:bash]\n[Arg:command]\nconfig.ini\n```\n[/Arg]\n[/Call]", "config.ini"},
	}
	for _, tc := range cases {
		content, calls, err := bridge.Parse(tc.reply)
		if err != nil || content != "" || len(calls) != 1 || calls[0].Name != "bash" {
			t.Fatalf("%s: content %q calls %+v err %v", tc.name, content, calls, err)
		}
		var arguments struct{ Command string }
		if err := json.Unmarshal(calls[0].Arguments, &arguments); err != nil || arguments.Command != tc.command {
			t.Fatalf("%s: arguments %s err %v", tc.name, calls[0].Arguments, err)
		}
	}
}

// TestToolBridgeTypedArguments verifies that raw argument values are coerced per Schema types: string-only params stay raw, number/boolean/array/object parse as JSON, untyped params parse valid JSON, mismatched types error, and HTML characters remain unescaped
func TestToolBridgeTypedArguments(t *testing.T) {
	bridge := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "search", Parameters: json.RawMessage(`{"type":"object","properties":{
		"path":{"type":"string"},"limit":{"type":"integer"},"recursive":{"type":"boolean"},"globs":{"type":"array","items":{"type":"string"}},
		"options":{"type":"object"},"ratio":{"type":["number","null"]},"extra":{}}}`)}}}
	call := func(pairs ...string) string {
		var builder strings.Builder
		builder.WriteString("[Call:search]\n")
		for index := 0; index+1 < len(pairs); index += 2 {
			builder.WriteString("[Arg:" + pairs[index] + "]\n```\n" + pairs[index+1] + "\n```\n[/Arg]\n")
		}
		builder.WriteString("[/Call]")
		return builder.String()
	}
	_, calls, err := bridge.Parse(call("path", "42", "limit", "10", "recursive", "true", "globs", `["*.go","a\\b"]`, "options", `{"depth":2}`, "ratio", "0.5", "extra", `{"x":1}`))
	if err != nil || len(calls) != 1 {
		t.Fatalf("calls %+v err %v", calls, err)
	}
	var got, want map[string]any
	_ = json.Unmarshal(calls[0].Arguments, &got)
	_ = json.Unmarshal([]byte(`{"path":"42","limit":10,"recursive":true,"globs":["*.go","a\\b"],"options":{"depth":2},"ratio":0.5,"extra":{"x":1}}`), &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("arguments %s", calls[0].Arguments)
	}
	if _, _, err := bridge.Parse(call("limit", "ten")); err == nil {
		t.Fatal("integer parameter with non-integer raw text should return an error")
	}
	_, calls, err = bridge.Parse(call("limit", "1.0"))
	if err != nil || string(calls[0].Arguments) != `{"limit":1.0}` {
		t.Fatalf("1.0 is a valid JSON Schema integer: %s err %v", argumentsOf(calls), err)
	}
	_, calls, err = bridge.Parse(call("limit", "123456789012345678901234567890"))
	if err != nil || string(calls[0].Arguments) != `{"limit":123456789012345678901234567890}` {
		t.Fatalf("integer exceeding int64: %s err %v", argumentsOf(calls), err)
	}
	referenced := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "search", Parameters: json.RawMessage(`{"type":"object","$defs":{"text":{"type":"string"}},"properties":{
		"id":{"$ref":"#/$defs/text"},"all":{"allOf":[{"type":"string"}]},"fixed":{"const":"7"}}}`)}}}
	_, calls, err = referenced.Parse(call("id", "123", "all", "true", "fixed", "7"))
	if err != nil || string(calls[0].Arguments) != `{"all":"true","fixed":"7","id":"123"}` {
		t.Fatalf("$ref, allOf, and const string types should preserve raw text: %s err %v", argumentsOf(calls), err)
	}
	circular := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "search", Parameters: json.RawMessage(`{"type":"object","properties":{"a":{"$ref":"#/properties/a"}}}`)}}}
	if _, _, err := circular.Parse(call("a", "1")); err == nil {
		t.Fatal("self-referencing Schema should fail validation")
	}
	_, calls, err = bridge.Parse(call("path", "a < b && c > d"))
	if err != nil || string(calls[0].Arguments) != `{"path":"a < b && c > d"}` {
		t.Fatalf("HTML characters should be preserved verbatim in arguments: %s err %v", calls[0].Arguments, err)
	}
}

// argumentsOf returns the first call's arguments, or empty if there are no calls
func argumentsOf(calls []ToolCall) string {
	if len(calls) == 0 {
		return ""
	}
	return string(calls[0].Arguments)
}

// TestToolCallHistoryRoundTrip verifies that historical tool calls formatted as call blocks parse back to identical arguments, extending code fences past the longest backtick run and preserving null
func TestToolCallHistoryRoundTrip(t *testing.T) {
	bridge := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "write_file", Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"},"mode":{"type":"integer"},"tags":{"type":"array"}}}`)}}}
	arguments := `{"content":"# Title\n` + "````" + `go\nfmt.Println(\"a\\\\b\")\n` + "````" + `\n[/Arg]\n[/Call]\n<TemplateWidget a=\"b\">","mode":420,"note":null,"path":"C:\\new\\x.md","tags":["a","b"]}`
	var builder strings.Builder
	writeCallBlock(&builder, "write_file", json.RawMessage(arguments))
	_, calls, err := bridge.Parse(builder.String())
	if err != nil || len(calls) != 1 {
		t.Fatalf("history %q calls %+v err %v", builder.String(), calls, err)
	}
	var got, want map[string]any
	_ = json.Unmarshal(calls[0].Arguments, &got)
	_ = json.Unmarshal([]byte(arguments), &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip %s\nwant %s", calls[0].Arguments, arguments)
	}
}

// TestSplitCallGateHoldsCallMarkers verifies that call block start markers never leak into emitted text regardless of chunk boundaries, while trailing backslashes and plain brackets emit normally once disambiguated
func TestSplitCallGateHoldsCallMarkers(t *testing.T) {
	for _, marker := range []string{"[Call:bash]", `\[Call:bash\]`, `\[Call\:bash\]`, "[ Call : bash ]"} {
		text := "intro " + marker + "\n"
		for first := 1; first < len(text); first++ {
			for second := first; second < len(text); second++ {
				output, held, found := "", "", false
				for _, chunk := range []string{text[:first], text[first:second], text[second:]} {
					if found {
						break
					}
					var safe string
					safe, held, found = splitCallGate("", held+chunk)
					output += safe
				}
				if !found || output != "intro" {
					t.Fatalf("%q split at %d, %d: output %q, held %q, found %v", marker, first, second, output, held, found)
				}
			}
		}
	}
	safe, held, _ := splitCallGate("", `path C:\`)
	if safe != "path C:" || held != `\` {
		t.Fatalf("trailing backslash should be held: %q %q", safe, held)
	}
	safe, held, _ = splitCallGate("", held+`new [x] done`)
	if safe != `\new [x] done` || held != "" {
		t.Fatalf("backslash not starting a call block should be emitted: %q %q", safe, held)
	}
}

// TestCallAfterUnclosedBacktick verifies that unclosed backticks act as plain characters before call blocks, while call blocks inside closed same-line inline code are treated as examples
func TestCallAfterUnclosedBacktick(t *testing.T) {
	bridge := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "echo", Parameters: json.RawMessage(`{"type":"object"}`)}}}
	text, calls, err := bridge.Parse("ok ( ´ ▽ ` )ﾉ[Call:echo]\n[/Call]\n[Call:echo]\n[/Call]")
	if err != nil || len(calls) != 2 || text != "ok ( ´ ▽ ` )ﾉ" {
		t.Fatalf("text %q calls %d err %v", text, len(calls), err)
	}
	for _, sample := range []string{"syntax ` x [Call:echo] y ` done", "`` a ` [Call:echo] ``"} {
		text, calls, err := bridge.Parse(sample)
		if err != nil || len(calls) != 0 || text != sample {
			t.Fatalf("sample %q: text %q calls %d err %v", sample, text, len(calls), err)
		}
	}
}

// TestSplitCallGateWaitsForLineAfterUnclosedBacktick verifies that a call marker after an unclosed backtick is held until the line resolves (call at newline, example on closing backtick) regardless of chunk boundaries
func TestSplitCallGateWaitsForLineAfterUnclosedBacktick(t *testing.T) {
	cases := []struct {
		text   string
		output string
		found  bool
	}{
		{"ok ( ` )ﾉ[Call:echo]\n", "ok ( ` )ﾉ", true},
		{"syntax ` x [Call:echo] y ` done\n", "syntax ` x [Call:echo] y ` done", false},
	}
	for _, item := range cases {
		for first := 1; first < len(item.text); first++ {
			output, held, found := "", "", false
			for _, chunk := range []string{item.text[:first], item.text[first:]} {
				var safe string
				safe, held, found = splitCallGate(output, held+chunk)
				output += safe
				if found {
					break
				}
			}
			if found != item.found || output != item.output {
				t.Fatalf("%q split at %d: output %q, held %q, found %v", item.text, first, output, held, found)
			}
		}
	}
}

// TestToolBridgeToleratesInvalidCalls verifies that undeclared or malformed call blocks finish as plain text when tools are optional, still error when required or lacking preceding text, and valid calls parse normally
func TestToolBridgeToleratesInvalidCalls(t *testing.T) {
	definitions := []ToolDefinition{{Name: "echo", Parameters: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}}}`)}}
	undeclared := "Here is the reply.[Call:google:search]\n[Arg:query]\n```\nx\n```\n[/Arg]\n[/Call]"
	incomplete := "Here is the reply.[Call:echo]\n[Arg:text]\n```\nunfinished"
	for _, tc := range []struct{ name, choice, reply string }{
		{"undeclared tool", "auto", undeclared},
		{"malformed call block", "auto", incomplete},
		{"undeclared tool during client history recovery", "", undeclared},
	} {
		bridge := ToolBridge{Choice: tc.choice, Definitions: definitions}
		text, calls, err := bridge.Parse(tc.reply)
		if err != nil || len(calls) != 0 || text != "Here is the reply." {
			t.Fatalf("%s: text %q calls %+v err %v", tc.name, text, calls, err)
		}
	}
	for _, tc := range []struct{ name, choice, reply string }{
		{"undeclared tool when required", "required", undeclared},
		{"malformed call block when explicit tool", "function:echo", incomplete},
	} {
		bridge := ToolBridge{Choice: tc.choice, Definitions: definitions}
		if _, _, err := bridge.Parse(tc.reply); err == nil {
			t.Fatalf("%s: should return error when tool call is required", tc.name)
		}
	}
	if _, _, err := (ToolBridge{Choice: "auto", Definitions: definitions}).Parse(undeclared[len("Here is the reply."):]); err == nil {
		t.Fatal("undeclared tool call with no preceding text should return an error")
	}
	bridge := ToolBridge{Choice: "auto", Definitions: definitions}
	text, calls, err := bridge.Parse("OK.[Call:echo]\n[Arg:text]\n```\nhi\n```\n[/Arg]\n[/Call]")
	if err != nil || text != "OK." || len(calls) != 1 || calls[0].Name != "echo" {
		t.Fatalf("valid call: text %q calls %+v err %v", text, calls, err)
	}
}

// TestResponsesToolSearch verifies Responses tool_search declaration, tool_search_call projection, and history round-trip
func TestResponsesToolSearch(t *testing.T) {
	req := ResponsesRequest{
		Tools: []ResponsesTool{{
			Type:        "tool_search",
			Execution:   "client",
			Description: "Search deferred tools",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"number"}},"required":["query"]}`),
		}},
	}
	bridge, err := responsesToolBridge(req)
	if err != nil {
		t.Fatalf("responsesToolBridge err: %v", err)
	}
	if len(bridge.Definitions) != 1 || bridge.Definitions[0].Name != "tool_search" || bridge.Definitions[0].Kind != "tool_search" {
		t.Fatalf("unexpected definitions: %+v", bridge.Definitions)
	}
	item := responsesCallItem(ToolCall{ID: "call_1", Name: "tool_search", Arguments: json.RawMessage(`{"query":"mcp","limit":5}`)}, bridge)
	if item["type"] != "tool_search_call" || item["execution"] != "client" {
		t.Fatalf("unexpected call item: %+v", item)
	}
	rawHistory := json.RawMessage(`[
		{"type":"tool_search_call","call_id":"call_1","execution":"client","arguments":{"query":"mcp","limit":5}},
		{"type":"tool_search_output","call_id":"call_1","execution":"client","tools":[{"type":"function","name":"mcp_tool"}]}
	]`)
	msgs, err := responsesMessages(rawHistory, bridge.Definitions)
	if err != nil {
		t.Fatalf("responsesMessages err: %v", err)
	}
	if len(msgs) != 2 || len(msgs[0].ToolCalls) != 1 || msgs[0].ToolCalls[0].Function.Name != "tool_search" {
		t.Fatalf("unexpected messages: %+v", msgs)
	}
	if msgs[0].ToolCalls[0].Function.Arguments != `{"query":"mcp","limit":5}` {
		t.Fatalf("unexpected arguments: %s", msgs[0].ToolCalls[0].Function.Arguments)
	}
	if msgs[1].Role != "tool" || msgs[1].ToolCallID != "call_1" {
		t.Fatalf("unexpected tool output message: %+v", msgs[1])
	}
}

func TestToolBridgeAcceptsMissingCallEndAndTranscriptMarkers(t *testing.T) {
	bridge := ToolBridge{Choice: "auto", Definitions: []ToolDefinition{{Name: "bash", Parameters: json.RawMessage(`{"type":"object","properties":{"command":{"type":"string"}},"required":["command"]}`)}}}
	cases := []struct {
		name    string
		reply   string
		command string
	}{
		{"missing call end after arg end", "[Call:bash]\n[Arg:command]\n```\nls\n```\n[/Arg]", "ls"},
		{"missing arg and call end after fence", "[Call:bash]\n[Arg:command]\n```\nls\n```", "ls"},
		{"im_end after arg end", "[Call:bash]\n[Arg:command]\n```\nls\n```\n[/Arg]\n<|im_end|>\n<|model|>\nnext", "ls"},
		{"im_end after closing fence", "[Call:bash]\n[Arg:command]\n```\nls\n```\n<|im_end|>", "ls"},
		{"model tag after closing fence", "[Call:bash]\n[Arg:command]\n```\nls\n```\n<|model|>", "ls"},
	}
	for _, tc := range cases {
		_, calls, err := bridge.Parse(tc.reply)
		if err != nil || len(calls) != 1 || calls[0].Name != "bash" {
			t.Fatalf("%s: calls %+v err %v", tc.name, calls, err)
		}
		var args struct{ Command string }
		if err := json.Unmarshal(calls[0].Arguments, &args); err != nil || args.Command != tc.command {
			t.Fatalf("%s: args %s err %v", tc.name, calls[0].Arguments, err)
		}
	}
	for _, tc := range []struct{ name, reply string }{
		{"unclosed fence", "[Call:bash]\n[Arg:command]\n```\nls"},
		{"unclosed unfenced", "[Call:bash]\n[Arg:command]\nls"},
		{"trailing garbage after arg end", "[Call:bash]\n[Arg:command]\n```\nls\n```\n[/Arg]\nextra text"},
	} {
		if _, _, err := bridge.Parse(tc.reply); err == nil {
			t.Fatalf("%s: expected error for incomplete call block", tc.name)
		}
	}
}
