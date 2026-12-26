package adapter

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

func readToolBridge(choice string) ToolBridge {
	return ToolBridge{Choice: choice, Definitions: []ToolDefinition{{
		Name:       "read",
		Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"offset":{"type":"number"},"limit":{"type":"integer"}},"required":["path"]}`),
	}}}
}

// TestParseSalvagesCompleteCallsBeforeMalformedBlock verifies that complete call blocks emitted before a malformed one are kept while the malformed tail is reported separately
func TestParseSalvagesCompleteCallsBeforeMalformedBlock(t *testing.T) {
	reply := strings.Join([]string{
		"Reading the file.",
		"[Call:read]\n[Arg:path]\n```\na.txt\n```\n[/Arg]\n[/Call]",
		"[Call:read]\n[Arg:path]\n```\nb.txt\n```\n[/Arg]\n[/Arg]\n[Call:read]",
	}, "\n")
	bridge := readToolBridge("auto")
	if _, calls, err := bridge.Parse(reply); err != nil || len(calls) != 1 {
		t.Fatalf("Parse must keep the complete call: calls %+v err %v", calls, err)
	}
	parsed := bridge.parseReply(reply)
	if parsed.err != nil || len(parsed.calls) != 1 || parsed.dropped == nil {
		t.Fatalf("parseReply must report the dropped block: %+v", parsed)
	}
	if !strings.Contains(parsed.dropped.Error(), "incomplete call block") {
		t.Fatalf("unexpected dropped reason: %v", parsed.dropped)
	}
	if parsed.content != "Reading the file." {
		t.Fatalf("unexpected content: %q", parsed.content)
	}
	// A reply whose only call block is malformed stays a fatal error, so the caller can regenerate with a correction
	only := "[Call:read]\n[Arg:path]\n```\na.txt\n```\n[/Arg]\n[/Arg]\n"
	if failed := bridge.parseReply(only); failed.err == nil || len(failed.calls) != 0 || failed.dropped != nil {
		t.Fatalf("fatal parse error expected: %+v", failed)
	}
	// Required tool calls must not be silently downgraded to a salvaged partial set
	if required := readToolBridge("required").parseReply(reply); required.err == nil {
		t.Fatalf("required tool choice must report the malformed block: %+v", required)
	}
}

// TestTypedArgumentsCoercesPlainScalars verifies that models writing numbers as prose or leaving optional numbers empty still produce schema-valid arguments
func TestTypedArgumentsCoercesPlainScalars(t *testing.T) {
	parameters := json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"offset":{"type":"number"},"limit":{"type":"integer"},"flag":{"type":"boolean"},"note":{"type":"string"}},"required":["path"]}`)
	arguments, err := typedArguments(parameters, []callArg{
		{Name: "path", Value: "a.txt"},
		{Name: "offset", Value: "101 lines"},
		{Name: "limit", Value: ""},
		{Name: "flag", Value: "True"},
		{Name: "note", Value: ""},
	})
	if err != nil {
		t.Fatalf("typedArguments err: %v", err)
	}
	if err := validateJSONSchema(parameters, arguments); err != nil {
		t.Fatalf("coerced arguments %s failed schema validation: %v", arguments, err)
	}
	var decoded struct {
		Path   string `json:"path"`
		Offset int    `json:"offset"`
		Limit  *int   `json:"limit"`
		Flag   bool   `json:"flag"`
		Note   string `json:"note"`
	}
	if err := json.Unmarshal(arguments, &decoded); err != nil {
		t.Fatalf("unmarshal arguments %s: %v", arguments, err)
	}
	if decoded.Path != "a.txt" || decoded.Offset != 101 || decoded.Limit != nil || !decoded.Flag || decoded.Note != "" {
		t.Fatalf("unexpected arguments: %s", arguments)
	}
	if _, err := typedArguments(parameters, []callArg{{Name: "path", Value: "a.txt"}, {Name: "offset", Value: "many"}}); err == nil {
		t.Fatal("non-numeric text must still fail for a numeric parameter")
	}
}

// TestToolCorrectionQuotesParserError verifies the correction notice sent back to the model on regeneration quotes the parser error and the tool protocol
func TestToolCorrectionQuotesParserError(t *testing.T) {
	bridge := readToolBridge("auto")
	bridge.correction = correctToolCallError
	bridge.callError = `arguments for tool "read" do not match parameter schema: missing property 'path'`
	correction := bridge.toolCorrection()
	if !strings.Contains(correction, `missing property 'path'`) || !strings.Contains(correction, "[Call:name]") || !strings.Contains(correction, "read(path)") {
		t.Fatalf("unexpected correction: %s", correction)
	}
	prompt := correctedPrompt("intro\n<|im_start|>assistant\n", correction)
	if !strings.Contains(prompt, "<|im_start|>system\n"+correction+"\n<|im_end|>") || !strings.HasSuffix(prompt, assistantTurnStart) {
		t.Fatalf("correction must be injected as a system block before the assistant turn: %s", prompt)
	}
}

// TestProjectionThoughtOnlyIsNotVisibleOutput verifies that streamed reasoning alone does not block a regeneration of a malformed reply
func TestProjectionThoughtOnlyIsNotVisibleOutput(t *testing.T) {
	projection := newStreamProjection(readToolBridge("auto"), true)
	emitted := 0
	if err := projection.project(gemini.Event{Kind: gemini.EventThought, Operation: gemini.SnapshotAppend, Delta: "thinking..."}, func(gemini.Event) error {
		emitted++
		return nil
	}); err != nil {
		t.Fatalf("project thought failed: %v", err)
	}
	if emitted != 1 || projection.visibleOutput || !projection.emittedOutput {
		t.Fatalf("thought-only projection: emitted=%d visible=%t emittedOutput=%t", emitted, projection.visibleOutput, projection.emittedOutput)
	}
	if err := projection.project(gemini.Event{Kind: gemini.EventText, Operation: gemini.SnapshotAppend, Delta: "hello"}, func(gemini.Event) error {
		emitted++
		return nil
	}); err != nil {
		t.Fatalf("project text failed: %v", err)
	}
	if emitted != 1 || projection.visibleOutput || projection.heldText != "hello" {
		t.Fatalf("text under a tool protocol must be held: emitted=%d visible=%t held=%q", emitted, projection.visibleOutput, projection.heldText)
	}
}
