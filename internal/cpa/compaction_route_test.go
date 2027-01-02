package cpa

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginabi"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginapi"
	"github.com/tidwall/gjson"
)

func TestIsResponsesCompactAlt(t *testing.T) {
	cases := []struct {
		alt  string
		want bool
	}{
		{"responses/compact", true},
		{"/responses/compact", true},
		{"/v1/responses/compact", true},
		{"v1/responses/compact/", true},
		{"  Responses/Compact  ", true},
		{"sse", false},
		{"responses", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := isResponsesCompactAlt(tc.alt); got != tc.want {
			t.Errorf("isResponsesCompactAlt(%q) = %v, want %v", tc.alt, got, tc.want)
		}
	}
}

func TestBuildInternalHTTPRequestResponsesCompactRouting(t *testing.T) {
	p := NewPlugin(nil)
	p.mu.Lock()
	p.pluginCfg.ModelPrefix = "web/"
	p.mu.Unlock()

	for _, alt := range []string{"responses/compact", "/responses/compact", "/v1/responses/compact"} {
		req, err := p.buildInternalHTTPRequest(context.Background(), pluginapi.ExecutorRequest{
			Model:   "web/gemini-4-neon",
			Format:  "openai-response",
			Alt:     alt,
			Payload: []byte(`{"model":"web/gemini-4-neon","input":[{"type":"message","role":"user","content":"hi"}],"stream":false}`),
		}, false)
		if err != nil {
			t.Fatalf("alt=%q: buildInternalHTTPRequest failed: %v", alt, err)
		}
		if req.URL.Path != "/v1/responses/compact" {
			t.Fatalf("alt=%q: path = %q, want /v1/responses/compact", alt, req.URL.Path)
		}
		if gotAlt := req.URL.Query().Get("alt"); gotAlt != "" {
			t.Fatalf("alt=%q: unexpected query alt=%q", alt, gotAlt)
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatalf("alt=%q: read body: %v", alt, err)
		}
		if gotModel := gjson.GetBytes(body, "model").String(); gotModel != "gemini-4-neon" {
			t.Fatalf("alt=%q: model = %q, want gemini-4-neon", alt, gotModel)
		}
		if gjson.GetBytes(body, "stream").Exists() {
			t.Fatalf("alt=%q: compact request should not contain stream field, got %s", alt, string(body))
		}
	}

	// Regular openai-response request without compact alt still routes to /v1/responses with stream set.
	regularReq, err := p.buildInternalHTTPRequest(context.Background(), pluginapi.ExecutorRequest{
		Model:   "web/gemini-4-neon",
		Format:  "openai-response",
		Payload: []byte(`{"model":"web/gemini-4-neon","input":"hi"}`),
	}, true)
	if err != nil {
		t.Fatalf("regular buildInternalHTTPRequest failed: %v", err)
	}
	if regularReq.URL.Path != "/v1/responses" {
		t.Fatalf("regular path = %q, want /v1/responses", regularReq.URL.Path)
	}
	regularBody, _ := io.ReadAll(regularReq.Body)
	if !gjson.GetBytes(regularBody, "stream").Bool() {
		t.Fatalf("regular responses request should set stream=true, got %s", string(regularBody))
	}
}

func TestExecutorExecuteRoutesResponsesCompact(t *testing.T) {
	tmpDir := t.TempDir()
	p := NewPlugin(func(method string, payload []byte) ([]byte, error) {
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	t.Setenv("HOME", tmpDir)
	t.Setenv("USERPROFILE", tmpDir)
	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nsync_auth_files: false\nmodel_prefix: web/\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}

	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("runtime failed: %v", err)
	}

	var gotPath, gotQuery string
	var gotBody []byte
	rt.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"resp_cmp_1","object":"response.compaction","output":[{"id":"cmp_resp_cmp_1","type":"compaction","encrypted_content":"eyJ2IjoxfQ=="}]}`))
	})

	execReq, _ := json.Marshal(map[string]any{
		"model":   "web/gemini-4-neon",
		"format":  "openai-response",
		"alt":     "responses/compact",
		"payload": []byte(`{"model":"web/gemini-4-neon","input":[{"type":"message","role":"user","content":"hello"}]}`),
	})
	res, err := p.HandleMethod(pluginabi.MethodExecutorExecute, execReq)
	if err != nil {
		t.Fatalf("executor.execute failed: %v", err)
	}
	if gotPath != "/v1/responses/compact" {
		t.Fatalf("internal path = %q, want /v1/responses/compact", gotPath)
	}
	if gotQuery != "" {
		t.Fatalf("internal query = %q, want empty", gotQuery)
	}
	if gotModel := gjson.GetBytes(gotBody, "model").String(); gotModel != "gemini-4-neon" {
		t.Fatalf("internal model = %q, want gemini-4-neon", gotModel)
	}
	if gjson.GetBytes(gotBody, "stream").Exists() {
		t.Fatalf("internal compact body must not include stream: %s", string(gotBody))
	}
	execResp, ok := res.(pluginapi.ExecutorResponse)
	if !ok {
		t.Fatalf("unexpected response type %T", res)
	}
	if obj := gjson.GetBytes(execResp.Payload, "object").String(); obj != "response.compaction" {
		t.Fatalf("response object = %q, want response.compaction", obj)
	}
}
