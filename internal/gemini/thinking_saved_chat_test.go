package gemini

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

// TestStreamThinkingModelUsesSavedChat verifies that with saveHistory=false, models supporting thinking levels run as saved chats with the selected level, while models without thinking levels (e.g. Auto) run as Temporary Chat.
func TestStreamThinkingModelUsesSavedChat(t *testing.T) {
	levels := []ThinkingLevel{ThinkingLow, ThinkingMedium, ThinkingHigh}
	for _, c := range []struct {
		name      string
		levels    []ThinkingLevel
		requested ThinkingLevel
		sent      ThinkingLevel
		temporary bool
	}{
		{"high", levels, ThinkingHigh, ThinkingHigh, false},
		{"medium", levels, ThinkingMedium, ThinkingMedium, false},
		{"low", levels, ThinkingLow, ThinkingLow, false},
		{"unspecified", levels, 0, ThinkingLow, false},
		{"no-levels-high", nil, ThinkingHigh, ThinkingHigh, true},
		{"no-levels-unspecified", nil, 0, 0, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			client, err := NewClient(AccountSource{
				ID:       "thinking-chat",
				Language: "zh-TW,zh;q=0.9,en-US;q=0.8",
				Chrome:   158,
				Cookies: []Cookie{
					{Name: "SAPISID", Value: "JUPVaDtut3FHc_Eq/Ar9GlsEsMYoAR-H3z", Domain: ".google.com", Path: "/"},
					{Name: "__Secure-1PAPISID", Value: "JUPVaDtut3FHc_Eq/Ar9GlsEsMYoAR-H3z", Domain: ".google.com", Path: "/"},
					{Name: "__Secure-3PAPISID", Value: "JUPVaDtut3FHc_Eq/Ar9GlsEsMYoAR-H3z", Domain: ".google.com", Path: "/"},
				},
			}, "", false)
			if err != nil {
				t.Fatal(err)
			}
			stub := &telemetryStubClient{HttpClient: client.httpClient, sendDone: make(chan struct{})}
			client.httpClient = stub
			ctx := context.Background()
			if err := client.Init(ctx); err != nil {
				t.Fatalf("Init: %v", err)
			}
			client.bootstrapMu.Lock()
			for i := range client.bootstrap.Catalog.models {
				client.bootstrap.Catalog.models[i].ThinkingLevels = c.levels
			}
			client.bootstrapMu.Unlock()

			var session ConversationSnapshot
			request := GenerateRequest{Prompt: "Reply with exactly: OK", ThinkingLevel: c.requested, OnSession: func(snapshot ConversationSnapshot) { session = snapshot }}
			if err := client.Stream(ctx, request, func(Event) error { return nil }); err != nil {
				t.Fatalf("Stream: %v", err)
			}

			inner := sentGenerateInner(t, stub)
			if c.temporary && inner[45] != float64(1) || !c.temporary && inner[45] != nil {
				t.Fatalf("inner[45] = %v, temporary = %v", inner[45], c.temporary)
			}
			if c.sent == 0 && inner[80] != nil || c.sent != 0 && inner[80] != float64(c.sent) {
				t.Fatalf("inner[80] = %v, want %d", inner[80], c.sent)
			}
			if session.CID == "" || session.Saved == c.temporary || session.ThinkingLevel != c.sent {
				t.Fatalf("OnSession snapshot = %+v, want Saved=%v ThinkingLevel=%d", session, !c.temporary, c.sent)
			}
		})
	}
}

// sentGenerateInner extracts the inner configuration array from the single recorded generate request in stub.
func sentGenerateInner(t *testing.T, stub *telemetryStubClient) []any {
	t.Helper()
	stub.mu.Lock()
	defer stub.mu.Unlock()
	var found []any
	for _, recorded := range stub.requests {
		if recorded.Method != "POST" || !strings.Contains(recorded.URL, "/v1/processSession") {
			continue
		}
		form, err := url.ParseQuery(string(recorded.Body))
		if err != nil || form.Get("ofs") != strconv.Itoa(0) || form.Get("req0___data__") == "" {
			continue
		}
		var config any
		if err := json.Unmarshal([]byte(form.Get("req0___data__")), &config); err != nil {
			t.Fatal(err)
		}
		inner, _ := valueAt(config, 0, 7, 4, 0)
		if found != nil {
			t.Fatal("recorded multiple generate requests")
		}
		found, _ = inner.([]any)
	}
	if found == nil {
		t.Fatal("no generate request recorded")
	}
	return found
}
