package adapter

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/claude"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
	"github.com/gin-gonic/gin"
)

func TestClaudeCompactionReplayKeepsSummaryAndRealTask(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/messages", nil)
	withImage := func(text, data string) json.RawMessage {
		t.Helper()
		b, err := json.Marshal([]any{
			gin.H{"type": "image", "source": gin.H{"type": "base64", "media_type": "image/png", "data": data}},
			gin.H{"type": "text", "text": text},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, summary := range []string{
		fmt.Sprintf(compactionSummaryContext, "saved context"),
		"This session is being continued from a previous conversation that ran out of context. saved context",
	} {
		req := claude.ClaudeRequest{
			System: json.RawMessage(`"system rules"`),
			Messages: []claude.Message{
				{Role: "user", Content: withImage(summary, "YQ==")},
				{Role: "assistant", Content: json.RawMessage(`"older reply"`)},
				{Role: "user", Content: withImage("historical-"+strings.Repeat("x", replayInlineLimit), "Yg==")},
				{Role: "assistant", Content: json.RawMessage(`"old context"`)},
				{Role: "user", Content: withImage("real task", "Yw==")},
				{Role: "user", Content: json.RawMessage(`[{"type":"tool_result","tool_use_id":"one","content":"last result"}]`)},
				{Role: "user", Content: json.RawMessage(`[{"type":"text","text":"<system-reminder>ignored</system-reminder>"}]`)},
				{Role: "user", Content: json.RawMessage(`" <total_tokens>42</total_tokens>"`)},
			},
		}
		prompt, files, err := buildClaudePrompt(c, nil, req, false, ToolBridge{})
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"system rules", "saved context", "[Current user request]\n[Image]\nreal task", "last result"} {
			if !strings.Contains(prompt, want) {
				t.Fatalf("missing inline %q", want)
			}
		}
		if len(files) != 3 || string(files[0].Data) != "a" || string(files[1].Data) != "c" || files[2].FileName != "message.txt" {
			t.Fatal("expected summary and active media, then an archive without historical media")
		}
		archive := string(files[2].Data)
		if !strings.Contains(archive, "historical-") || strings.Contains(archive, "saved context") || strings.Contains(archive, "real task") {
			t.Fatal("archive must contain only history between the summary and active task")
		}
	}
}

func TestClaudeCompactionActiveFallback(t *testing.T) {
	msgs := []claude.Message{
		{Role: "user", Content: json.RawMessage(`[{"type":"tool_result","content":"ok"}]`)},
		{Role: "user", Content: json.RawMessage(`"<system-reminder>only</system-reminder>"`)},
		{Role: "assistant", Content: json.RawMessage(`"not user"`)},
	}
	if got := claudeActiveUserMessageIndex(msgs); got != 1 {
		t.Fatalf("no real user text: got %d, want last user 1", got)
	}
	msgs[0].Content = json.RawMessage(`"real text <total_tokens>5</total_tokens>"`)
	if got := claudeActiveUserMessageIndex(msgs); got != 0 {
		t.Fatalf("mixed content: got %d, want real user 0", got)
	}
}

func TestClaudeCompactionRebindsOnlySuccessfulAlias(t *testing.T) {
	const alias = sessionAliasPrefix + "fixed"
	r := conversationRegistry{
		states: make(map[string]conversationEntry), ttl: time.Hour, lastGC: time.Now(),
		temporary: map[string]temporaryChat{"old": {}, "fresh": {}},
	}
	pool := balancer.NewAccountPool(time.Minute, time.Hour)
	for _, account := range []string{"A", "B"} {
		pool.Add(&gemini.Client{}, account)
	}
	r.put(gemini.NewConversationStateFrom(gemini.ConversationSnapshot{CID: "old"}), "A", 500, "old", "msg_before", alias)
	pool.BindSession(alias, "A")
	r.rebindClaudeCompaction(pool, alias, "missing")
	if state, _, _, ok := r.get(alias); !ok || state.Snapshot().CID != "old" {
		t.Fatal("an unconfirmed response must not replace the alias")
	}
	r.put(gemini.NewConversationStateFrom(gemini.ConversationSnapshot{CID: "fresh", RCID: "reply"}), "B", 30, "fresh", "msg_after")
	r.rebindClaudeCompaction(pool, alias, "msg_after")
	lookup, _ := r.resolveAlias(alias)
	state, account, tokens, ok := r.get(lookup)
	if !ok || state.Snapshot().CID != "fresh" || state.Snapshot().RCID != "reply" || account != "B" || tokens != 30 {
		t.Fatal("next turn did not resolve the confirmed post-compaction session")
	}
	if _, owner := pool.NextForModelExcluding(alias, "", map[string]struct{}{"B": {}}); owner != "B" {
		t.Fatalf("alias account = %q, want B", owner)
	}
	if state, _, _, ok := r.get("msg_before"); !ok || state.Snapshot().CID != "old" {
		t.Fatal("previous response snapshot changed")
	}
}

func TestIsClaudeCompactionPrompt(t *testing.T) {
	normal := claude.ClaudeRequest{
		Messages: []claude.Message{{Role: "user", Content: json.RawMessage(`"fix the bug in stream.go"`)}},
	}
	if isClaudeCompactionPrompt(normal) {
		t.Fatal("normal prompt must not be detected as compaction")
	}
	compact := claude.ClaudeRequest{
		Messages: []claude.Message{
			{Role: "user", Content: json.RawMessage(`"hello"`)},
			{Role: "assistant", Content: json.RawMessage(`"hi"`)},
			{Role: "user", Content: json.RawMessage(`[{"type":"tool_result","tool_use_id":"1","content":"ok"},{"type":"text","text":"Your task is to create a detailed summary of the conversation so far."}]`)},
		},
	}
	if !isClaudeCompactionPrompt(compact) {
		t.Fatal("expected Claude Code compaction prompt to be detected")
	}
}

func TestBuildClaudeCompactionPromptFitsContextWindow(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/messages", nil)

	client := &gemini.Client{}
	client.SetCachedUsage(&gemini.UsageInfo{Tier: "free"}) // 32768-token window
	limit := client.ContextWindow()
	if limit != 32*1024 {
		t.Fatalf("limit = %d, want 32768", limit)
	}

	var msgs []claude.Message
	for i := 0; i < 80; i++ {
		msgs = append(msgs,
			claude.Message{Role: "user", Content: json.RawMessage(fmt.Sprintf(`"turn %d %s"`, i, strings.Repeat("alpha beta gamma delta ", 60)))},
			claude.Message{Role: "assistant", Content: json.RawMessage(fmt.Sprintf(`"reply %d %s"`, i, strings.Repeat("epsilon zeta eta theta ", 60)))},
		)
	}
	msgs = append(msgs, claude.Message{
		Role:    "user",
		Content: json.RawMessage(`"Your task is to create a detailed summary of the conversation so far."`),
	})

	req := claude.ClaudeRequest{
		System:   json.RawMessage(`"system instructions"`),
		Messages: msgs,
	}
	rawPrompt, rawFiles, err := buildClaudePrompt(c, client, req, false, ToolBridge{})
	if err != nil {
		t.Fatal(err)
	}
	rawTokens := tokencount.Content(rawPrompt) + mediaTokens(rawFiles)
	if rawTokens <= limit {
		t.Fatalf("fixture should exceed %d tokens, got %d", limit, rawTokens)
	}

	compPrompt, compFiles, err := buildClaudeCompactionPrompt(c, client, req, ToolBridge{})
	if err != nil {
		t.Fatal(err)
	}
	compTokens := tokencount.Content(compPrompt) + mediaTokens(compFiles)
	if compTokens > limit {
		t.Fatalf("compaction prompt tokens = %d exceeds context window %d", compTokens, limit)
	}
	if !strings.Contains(compPrompt, "Your task is to create a detailed summary of the conversation so far.") {
		t.Fatal("compaction prompt lost final summary instruction")
	}
	if !strings.Contains(compPrompt, "system instructions") {
		t.Fatal("compaction prompt lost system instructions")
	}
}
