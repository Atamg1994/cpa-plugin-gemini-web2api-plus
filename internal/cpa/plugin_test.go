package cpa_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/cpa"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginabi"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginapi"
)

func TestPluginLifecycleAndCapabilities(t *testing.T) {
	tmpDir := t.TempDir()
	var hostCalls []string
	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		hostCalls = append(hostCalls, method)
		return json.Marshal(pluginabi.Envelope{
			OK:     true,
			Result: json.RawMessage(`{}`),
		})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, nil)
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})

	// 1. plugin.register
	regRes, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq)
	if err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	regJSON, _ := json.Marshal(regRes)
	if !strings.Contains(string(regJSON), `"Name":"gemini-web2api-plus"`) {
		t.Fatalf("unexpected registration metadata: %s", string(regJSON))
	}
	if !strings.Contains(string(regJSON), `"Version":"1.4.0"`) || !strings.Contains(string(regJSON), `"continue_session"`) || !strings.Contains(string(regJSON), `"hidden_models"`) || !strings.Contains(string(regJSON), `"least-used"`) || !strings.Contains(string(regJSON), `"first_event_timeout"`) || !strings.Contains(string(regJSON), `"login_browser"`) || !strings.Contains(string(regJSON), `"camoufox_path"`) || !strings.Contains(string(regJSON), `"chrome_path"`) || !strings.Contains(string(regJSON), `"task_thinking"`) || !strings.Contains(string(regJSON), `"client_profile"`) || !strings.Contains(string(regJSON), `"resident_worker"`) || !strings.Contains(string(regJSON), `"adaptive_response_budget"`) || !strings.Contains(string(regJSON), `"request_body_log"`) {
		t.Fatalf("expected version 1.4.0 with browser isolation/task_thinking/resident/adaptive_response_budget/request_body_log config fields: %s", string(regJSON))
	}
	if !strings.Contains(string(regJSON), `"executor":true`) || !strings.Contains(string(regJSON), `"auth_provider":true`) {
		t.Fatalf("missing expected capabilities: %s", string(regJSON))
	}

	// 2. auth.identifier & auth.parse
	authIDRes, err := p.HandleMethod(pluginabi.MethodAuthIdentifier, nil)
	if err != nil {
		t.Fatalf("auth.identifier failed: %v", err)
	}
	authIDJSON, _ := json.Marshal(authIDRes)
	if !strings.Contains(string(authIDJSON), `"identifiers":["gemini-web2api-plus"]`) {
		t.Fatalf("expected single auth identifier to avoid duplicate OAuth cards, got: %s", string(authIDJSON))
	}

	// Unrelated providers (including legacy gemini-web2api) should return Handled: false
	for _, unrelated := range []pluginapi.AuthParseRequest{
		{Provider: "openai", FileName: "openai-key.json", RawJSON: []byte(`{"type":"openai"}`)},
		{Provider: "gemini-web2api", FileName: "gemini-web2api-legacy@example.com.json", RawJSON: []byte(`{"type":"gemini-web2api"}`)},
	} {
		unrelatedParseReq, _ := json.Marshal(unrelated)
		unrelatedRes, err := p.HandleMethod(pluginabi.MethodAuthParse, unrelatedParseReq)
		if err != nil {
			t.Fatalf("auth.parse unrelated failed: %v", err)
		}
		if unrelatedRes.(pluginapi.AuthParseResponse).Handled {
			t.Fatalf("expected Handled=false for unrelated provider %s", unrelated.Provider)
		}
	}

	// Matching gemini-web2api-plus auth file
	matchingParseReq, _ := json.Marshal(pluginapi.AuthParseRequest{
		Provider: "gemini-web2api-plus",
		FileName: "gemini-web2api-plus-user@example.com.json",
		RawJSON:  []byte(`{"type":"gemini-web2api-plus","account_id":"user@example.com","tier":"PRO"}`),
	})
	matchingRes, err := p.HandleMethod(pluginabi.MethodAuthParse, matchingParseReq)
	if err != nil {
		t.Fatalf("auth.parse matching failed: %v", err)
	}
	parsedAuth := matchingRes.(pluginapi.AuthParseResponse)
	if !parsedAuth.Handled || parsedAuth.Auth.Provider != "gemini-web2api-plus" || parsedAuth.Auth.Attributes["account_id"] != "user@example.com" {
		t.Fatalf("unexpected parsed auth: %+v", parsedAuth)
	}

	// 3. model.static & model.for_auth & model.route
	staticRes, err := p.HandleMethod(pluginabi.MethodModelStatic, []byte(`{}`))
	if err != nil {
		t.Fatalf("model.static failed: %v", err)
	}
	modelResp := staticRes.(pluginapi.ModelResponse)
	if modelResp.Provider != "gemini-web2api-plus" || len(modelResp.Models) == 0 {
		t.Fatalf("expected non-empty models from model.static, got: %+v", modelResp)
	}
	hasPrefixed := false
	hasUnprefixed := false
	for _, m := range modelResp.Models {
		if strings.HasPrefix(m.ID, "gemini-web2api-plus/") {
			hasPrefixed = true
		} else {
			hasUnprefixed = true
		}
	}
	if !hasPrefixed || hasUnprefixed {
		t.Fatalf("expected all catalog models to have default gemini-web2api-plus/ prefix, got hasPrefixed=%v hasUnprefixed=%v", hasPrefixed, hasUnprefixed)
	}

	routeReq, _ := json.Marshal(pluginapi.ModelRouteRequest{
		RequestedModel: "gemini-web-plus/gemini-3.0-pro",
		Body:           []byte(`{"model":"gemini-web-plus/gemini-3.0-pro","messages":[{"role":"user","content":"hi"}]}`),
	})
	routeRes, err := p.HandleMethod(pluginabi.MethodModelRoute, routeReq)
	if err != nil {
		t.Fatalf("model.route failed: %v", err)
	}
	rResp := routeRes.(pluginapi.ModelRouteResponse)
	if !rResp.Handled || rResp.TargetKind != pluginapi.ModelRouteTargetSelf || rResp.TargetModel != "gemini-3.0-pro" {
		t.Fatalf("unexpected model.route response: %+v", rResp)
	}

	// 4. scheduler.pick
	schedReq, _ := json.Marshal(pluginapi.SchedulerPickRequest{
		Provider: "gemini-web2api-plus",
		Model:    "gemini-3.0-pro",
		Candidates: []pluginapi.SchedulerAuthCandidate{
			{
				ID:         "gemini-web2api-plus-user@example.com.json",
				Provider:   "gemini-web2api-plus",
				Status:     "active",
				Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "user@example.com"},
			},
		},
	})
	schedRes, err := p.HandleMethod(pluginabi.MethodSchedulerPick, schedReq)
	if err != nil {
		t.Fatalf("scheduler.pick failed: %v", err)
	}
	sResp := schedRes.(pluginapi.SchedulerPickResponse)
	if !sResp.Handled {
		t.Fatalf("expected scheduler.pick Handled=true, got: %+v", sResp)
	}

	// 5. quota.describe & quota.fetch
	qDesc, err := p.HandleMethod(pluginabi.MethodQuotaDescribe, nil)
	if err != nil {
		t.Fatalf("quota.describe failed: %v", err)
	}
	if !qDesc.(pluginapi.QuotaDescribeResponse).SupportsReset {
		t.Fatalf("expected SupportsReset=true")
	}

	qFetch, err := p.HandleMethod(pluginabi.MethodQuotaFetch, []byte(`{"provider":"gemini-web2api-plus"}`))
	if err != nil {
		t.Fatalf("quota.fetch failed: %v", err)
	}
	if qFetch.(pluginapi.QuotaFetchResponse).Subscription == nil {
		t.Fatalf("expected Subscription in quota.fetch")
	}

	// 6. management.register & management.handle (Web UI & Status API)
	mgmtReg, err := p.HandleMethod(pluginabi.MethodManagementRegister, nil)
	if err != nil {
		t.Fatalf("management.register failed: %v", err)
	}
	mgmtRegJSON, _ := json.Marshal(mgmtReg)
	if !strings.Contains(string(mgmtRegJSON), `"/accounts"`) {
		t.Fatalf("missing resource route in management.register: %s", string(mgmtRegJSON))
	}

	uiReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/resource/plugins/gemini-web2api-plus/accounts",
	})
	uiRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, uiReq)
	if err != nil {
		t.Fatalf("management.handle UI failed: %v", err)
	}
	uiResp := uiRes.(pluginapi.ManagementResponse)
	if uiResp.StatusCode != http.StatusOK || !strings.Contains(string(uiResp.Body), "Launch Isolated Browser Login") || !strings.Contains(string(uiResp.Body), "loginBrowserMode") {
		t.Fatalf("unexpected UI response: status=%d len=%d", uiResp.StatusCode, len(uiResp.Body))
	}

	resStatusReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/resource/plugins/gemini-web2api-plus/accounts",
		Query:  map[string][]string{"view": {"status"}},
	})
	resStatusRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, resStatusReq)
	if err != nil {
		t.Fatalf("management.handle resource with query failed: %v", err)
	}
	resStatusResp := resStatusRes.(pluginapi.ManagementResponse)
	if resStatusResp.StatusCode != http.StatusOK || !strings.Contains(resStatusResp.Headers.Get("Content-Type"), "text/html") || strings.Contains(string(resStatusResp.Body), `"routing_strategy":"round-robin"`) {
		t.Fatalf("expected static HTML only on /v0/resource/plugins/..., got content-type=%q", resStatusResp.Headers.Get("Content-Type"))
	}

	statusReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/management/gemini-web2api-plus/status",
	})
	statusRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, statusReq)
	if err != nil {
		t.Fatalf("management.handle status failed: %v", err)
	}
	statusResp := statusRes.(pluginapi.ManagementResponse)
	if statusResp.StatusCode != http.StatusOK ||
		!strings.Contains(string(statusResp.Body), `"routing_strategy":"round-robin"`) ||
		!strings.Contains(string(statusResp.Body), `"chrome_available"`) ||
		!strings.Contains(string(statusResp.Body), `"camoufox_available"`) ||
		!strings.Contains(string(statusResp.Body), `"isolation_level"`) {
		t.Fatalf("unexpected status response: %s", string(statusResp.Body))
	}

	reconfChromeYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nlogin_browser: chrome\n")
	reconfChromeReq, _ := json.Marshal(map[string]any{
		"config_yaml":    reconfChromeYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginReconfigure, reconfChromeReq); err != nil {
		t.Fatalf("plugin.reconfigure login_browser=chrome failed: %v", err)
	}
	statusChromeRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, statusReq)
	if err != nil {
		t.Fatalf("status after reconfigure failed: %v", err)
	}
	if !strings.Contains(string(statusChromeRes.(pluginapi.ManagementResponse).Body), `"preferred":"chrome"`) {
		t.Fatalf("expected preferred=chrome in status response, got: %s", string(statusChromeRes.(pluginapi.ManagementResponse).Body))
	}
	if _, err := p.HandleMethod(pluginabi.MethodPluginReconfigure, regReq); err != nil {
		t.Fatalf("restore plugin.reconfigure failed: %v", err)
	}

	t.Setenv("GEMINI_WEB2API_NO_AUTO_BROWSER", "1")
	startRes, err := p.HandleMethod(pluginabi.MethodAuthLoginStart, []byte(`{"provider":"gemini-web2api-plus","base_url":"http://127.0.0.1:8317/v8/management/oauth/callback"}`))
	if err != nil {
		t.Fatalf("auth.login_start failed: %v", err)
	}
	startResp := startRes.(pluginapi.AuthLoginStartResponse)
	if startResp.URL != "http://127.0.0.1:8317/v0/resource/plugins/gemini-web2api-plus/accounts" {
		t.Fatalf("expected valid full URL in AuthLoginStartResponse, got %q", startResp.URL)
	}
	if _, ok := startResp.Metadata["camoufox_available"]; !ok {
		t.Fatalf("expected camoufox_available in AuthLoginStartResponse.Metadata, got %+v", startResp.Metadata)
	}
	if _, ok := startResp.Metadata["isolation_level"]; !ok {
		t.Fatalf("expected isolation_level in AuthLoginStartResponse.Metadata, got %+v", startResp.Metadata)
	}

	// 7. executor.identifier & executor.count_tokens
	execIDRes, err := p.HandleMethod(pluginabi.MethodExecutorIdentifier, nil)
	if err != nil {
		t.Fatalf("executor.identifier failed: %v", err)
	}
	execIDJSON, _ := json.Marshal(execIDRes)
	if !strings.Contains(string(execIDJSON), `"gemini-web2api-plus"`) {
		t.Fatalf("unexpected executor.identifier: %s", string(execIDJSON))
	}

	countReq, _ := json.Marshal(pluginapi.ExecutorRequest{
		Model:   "gemini-2.5-flash",
		Format:  "chat-completions",
		Payload: []byte(`{"model":"gemini-2.5-flash","messages":[{"role":"user","content":"Hello world from Gemini Web2API plugin!"}]}`),
	})
	countRes, err := p.HandleMethod(pluginabi.MethodExecutorCountTokens, countReq)
	if err != nil {
		t.Fatalf("executor.count_tokens failed: %v", err)
	}
	countResp := countRes.(pluginapi.ExecutorResponse)
	if !strings.Contains(string(countResp.Payload), `"totalTokens"`) {
		t.Fatalf("expected totalTokens from SentencePiece tokenizer, got %s", string(countResp.Payload))
	}
}

func TestAuthFileDisabledSyncOnServiceStopAndShutdown(t *testing.T) {
	tmpHome := t.TempDir()
	t.Setenv("HOME", tmpHome)
	t.Setenv("USERPROFILE", tmpHome)
	authDir := filepath.Join(tmpHome, ".cli-proxy-api")
	if err := os.MkdirAll(authDir, 0o700); err != nil {
		t.Fatalf("mkdir authDir: %v", err)
	}
	dataDir := filepath.ToSlash(filepath.Join(tmpHome, ".gemini-web2api-plus"))
	authFilePath := filepath.Join(authDir, "gemini-web2api-plus-testuser@gmail.com.json")
	initialPayload := `{
		"type": "gemini-web2api-plus",
		"provider": "gemini-web2api-plus",
		"account_id": "testuser@gmail.com",
		"email": "testuser@gmail.com",
		"label": "testuser@gmail.com",
		"disabled": true,
		"storage_state": {
			"cookies": [
				{"name": "__Secure-1PSID", "value": "test-1psid-val", "domain": ".google.com", "path": "/", "secure": true, "sameSite": "None"},
				{"name": "__Secure-1PSIDTS", "value": "test-1psidts-val", "domain": ".google.com", "path": "/", "secure": true, "sameSite": "None"},
				{"name": "__Secure-3PSID", "value": "test-3psid-val", "domain": ".google.com", "path": "/", "secure": true, "sameSite": "None"},
				{"name": "SID", "value": "test-sid-val", "domain": ".google.com", "path": "/", "sameSite": "Lax"}
			],
			"origins": []
		}
	}`
	if err := os.WriteFile(authFilePath, []byte(initialPayload), 0o600); err != nil {
		t.Fatalf("write initial auth file: %v", err)
	}

	p := cpa.NewPlugin(nil)
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: \"" + dataDir + "\"\nauto_start: false\nguest_enabled: false\ninit_timeout: 500ms\nsync_auth_files: true\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	// Simulate auto_start=true runtime state for startup sync test
	cfgYAMLAuto := []byte("data_dir: \"" + dataDir + "\"\nauto_start: true\nguest_enabled: false\ninit_timeout: 500ms\nsync_auth_files: true\n")
	regReqAuto, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAMLAuto,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginReconfigure, regReqAuto); err != nil {
		t.Fatalf("plugin.reconfigure failed: %v", err)
	}

	// 1. Parse auth during startup window -> should import account as enabled and flip disabled=false on disk
	parseReq, _ := json.Marshal(pluginapi.AuthParseRequest{
		FileName: "gemini-web2api-plus-testuser@gmail.com.json",
		RawJSON:  []byte(initialPayload),
	})
	parseRes, err := p.HandleMethod(pluginabi.MethodAuthParse, parseReq)
	if err != nil {
		t.Fatalf("auth.parse failed: %v", err)
	}
	parseResp := parseRes.(pluginapi.AuthParseResponse)
	if !parseResp.Handled || parseResp.Auth.Disabled {
		t.Fatalf("expected auth to be enabled on plugin startup, got Disabled=%v", parseResp.Auth.Disabled)
	}

	checkDiskDisabled := func(wantDisabled bool, wantStopped bool, step string) {
		t.Helper()
		raw, err := os.ReadFile(authFilePath)
		if err != nil {
			t.Fatalf("%s: read auth file: %v", step, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("%s: unmarshal auth file: %v", step, err)
		}
		gotDisabled, _ := doc["disabled"].(bool)
		gotStopped, _ := doc["service_stopped"].(bool)
		if gotDisabled != wantDisabled || gotStopped != wantStopped {
			t.Fatalf("%s: disk auth file disabled=%v service_stopped=%v, want disabled=%v service_stopped=%v", step, gotDisabled, gotStopped, wantDisabled, wantStopped)
		}
	}
	checkDiskDisabled(false, false, "after startup auth.parse")

	// 2. Stop service via management API -> should mark disk auth file disabled=true, service_stopped=true
	stopReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v0/management/gemini-web2api-plus/service/stop",
	})
	if _, err := p.HandleMethod(pluginabi.MethodManagementHandle, stopReq); err != nil {
		t.Fatalf("service/stop failed: %v", err)
	}
	checkDiskDisabled(true, true, "after service/stop")

	// 3. Re-enable plugin (reconfigure with auto_start=true) -> should restore disabled=false, service_stopped=false
	if _, err := p.HandleMethod(pluginabi.MethodPluginReconfigure, regReqAuto); err != nil {
		t.Fatalf("plugin.reconfigure failed: %v", err)
	}
	checkDiskDisabled(false, false, "after plugin reconfigure/enable")

	// 4. Quiesce/Shutdown plugin -> should mark disk auth file disabled=true, service_stopped=true
	if _, err := p.HandleMethod(pluginabi.MethodPluginQuiesce, []byte(`{}`)); err != nil {
		t.Fatalf("plugin.quiesce failed: %v", err)
	}
	checkDiskDisabled(true, true, "after plugin.quiesce")
}

func TestPluginReloadAndSchedulerFiltering(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(nil)
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfg1 := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nrouting_strategy: fill-first\naccount_order: acc2@example.com,acc1@example.com\nmodel_accounts: gemini-4-carbon:acc1@example.com\nfirst_event_hedge: 15s\nfirst_event_hedge_models: gemini-4-carbon,gemini-4-argon\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfg1,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}

	parsedCfg := p.Config()
	if parsedCfg.AccountOrder != "acc2@example.com,acc1@example.com" || parsedCfg.ModelAccounts != "gemini-4-carbon:acc1@example.com" {
		t.Fatalf("unexpected parsed config fields: %+v", parsedCfg)
	}

	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}
	for _, accID := range []string{"acc1@example.com", "acc2@example.com"} {
		client, err := gemini.NewClient(gemini.AccountSource{ID: accID, Concurrency: 1}, "", false)
		if err != nil {
			t.Fatalf("NewClient(%s) failed: %v", accID, err)
		}
		rt.Pool.Add(client, accID)
	}

	if !rt.Pool.AllowsAccountForModel(t.Context(), "acc1@example.com", "gemini-4-carbon") {
		t.Fatalf("expected acc1 to be allowed for gemini-4-carbon")
	}
	if rt.Pool.AllowsAccountForModel(t.Context(), "acc2@example.com", "gemini-4-carbon") {
		t.Fatalf("expected acc2 to be excluded for gemini-4-carbon")
	}

	pickModel := func(model string) string {
		t.Helper()
		schedReq, _ := json.Marshal(pluginapi.SchedulerPickRequest{
			Provider: "gemini-web2api-plus",
			Model:    model,
			Candidates: []pluginapi.SchedulerAuthCandidate{
				{
					ID:         "gemini-web2api-plus-acc1.json",
					Provider:   "gemini-web2api-plus",
					Status:     "active",
					Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc1@example.com"},
				},
				{
					ID:         "gemini-web2api-plus-acc2.json",
					Provider:   "gemini-web2api-plus",
					Status:     "active",
					Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc2@example.com"},
				},
			},
		})
		res, err := p.HandleMethod(pluginabi.MethodSchedulerPick, schedReq)
		if err != nil {
			t.Fatalf("scheduler.pick(%s) failed: %v", model, err)
		}
		resp := res.(pluginapi.SchedulerPickResponse)
		if !resp.Handled || resp.Reject {
			t.Fatalf("unexpected scheduler.pick(%s) response: %+v", model, resp)
		}
		return resp.AuthID
	}

	// fill-first + account_order puts acc2 first, so unrestricted model picks acc2.
	if got := pickModel("gemini-3.8-flash"); got != "gemini-web2api-plus-acc2.json" {
		t.Fatalf("expected acc2 first under fill-first account_order, got %s", got)
	}
	// model_accounts restricts gemini-4-carbon to acc1 only.
	if got := pickModel("gemini-4-carbon"); got != "gemini-web2api-plus-acc1.json" {
		t.Fatalf("expected acc1 for model_accounts-restricted gemini-4-carbon, got %s", got)
	}

	// Reconfigure live via plugin.reconfigure (ApplyConfig path) and verify updated bindings, continue_session + round-robin take effect.
	cfg2 := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\ncontinue_session: true\nrouting_strategy: round-robin\naccount_order: acc1@example.com,acc2@example.com\nmodel_accounts: gemini-4-carbon:acc2@example.com\nfirst_event_hedge: off\n")
	reconfReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfg2,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginReconfigure, reconfReq); err != nil {
		t.Fatalf("plugin.reconfigure failed: %v", err)
	}
	if reconfCfg := p.Config(); reconfCfg.ContinueSession == nil || !*reconfCfg.ContinueSession {
		t.Fatalf("expected continue_session=true after reconfigure, got: %+v", reconfCfg.ContinueSession)
	}
	if got := pickModel("google/gemini-4-carbon"); got != "gemini-web2api-plus-acc2.json" {
		t.Fatalf("expected acc2 for google/gemini-4-carbon after reconfigure, got %s", got)
	}
	googleRouteReq, _ := json.Marshal(pluginapi.ModelRouteRequest{
		RequestedModel: "google/gemini-4-carbon",
		Body:           []byte(`{"model":"google/gemini-4-carbon","messages":[{"role":"user","content":"hi"}]}`),
	})
	googleRouteRes, err := p.HandleMethod(pluginabi.MethodModelRoute, googleRouteReq)
	if err != nil {
		t.Fatalf("model.route google/ failed: %v", err)
	}
	grResp := googleRouteRes.(pluginapi.ModelRouteResponse)
	if !grResp.Handled || grResp.TargetKind != pluginapi.ModelRouteTargetSelf || grResp.TargetModel != "google/gemini-4-carbon" {
		t.Fatalf("unexpected model.route google/ response: %+v", grResp)
	}
	if rt.Pool.AllowsAccountForModel(t.Context(), "acc1@example.com", "gemini-4-carbon") {
		t.Fatalf("expected acc1 to be excluded after reconfigure")
	}
	if !rt.Pool.AllowsAccountForModel(t.Context(), "acc2@example.com", "gemini-4-carbon") {
		t.Fatalf("expected acc2 to be allowed after reconfigure")
	}
	if got := pickModel("gemini-4-carbon"); got != "gemini-web2api-plus-acc2.json" {
		t.Fatalf("expected acc2 for gemini-4-carbon after reconfigure, got %s", got)
	}

	// Under round-robin, unrestricted picks should alternate between acc1 and acc2.
	first := pickModel("gemini-3.8-flash")
	second := pickModel("gemini-3.8-flash")
	if first == second {
		t.Fatalf("expected round-robin to alternate between acc1 and acc2, got %s twice", first)
	}

	// Reconfigure to least-used and verify it accepts the new upstream strategy cleanly.
	cfg3 := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nrouting_strategy: least-used\nfirst_event_timeout: 30s\nmax_account_switches: 2\nmax_quota_switches: auto\naccount_switch_interval: 1s\n")
	reconfLeastReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfg3,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginReconfigure, reconfLeastReq); err != nil {
		t.Fatalf("plugin.reconfigure least-used failed: %v", err)
	}
	if got := pickModel("gemini-3.8-flash"); got == "" {
		t.Fatalf("expected non-empty pick under least-used")
	}
}

func TestRouteUnprefixedModelsAndHostCallbacks(t *testing.T) {
	tmpDir := t.TempDir()
	var hostMethods []string
	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		hostMethods = append(hostMethods, method)
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfg := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nroute_unprefixed_models: false\nsync_auth_files: true\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfg,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}

	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}
	client, err := gemini.NewClient(gemini.AccountSource{ID: "acc1@example.com", Concurrency: 1}, "", false)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	rt.Pool.Add(client, "acc1@example.com")

	// With route_unprefixed_models: false, unprefixed model must NOT be claimed, while prefixed model MUST be routed.
	unprefixedReq, _ := json.Marshal(pluginapi.ModelRouteRequest{
		RequestedModel: "gemini-4-carbon",
	})
	unprefixedRes, err := p.HandleMethod(pluginabi.MethodModelRoute, unprefixedReq)
	if err != nil {
		t.Fatalf("model.route unprefixed failed: %v", err)
	}
	if unprefixedRes.(pluginapi.ModelRouteResponse).Handled {
		t.Fatalf("expected Handled=false when route_unprefixed_models is false")
	}

	prefixedReq, _ := json.Marshal(pluginapi.ModelRouteRequest{
		RequestedModel: "gemini-web-plus/gemini-4-carbon",
	})
	prefixedRes, err := p.HandleMethod(pluginabi.MethodModelRoute, prefixedReq)
	if err != nil {
		t.Fatalf("model.route prefixed failed: %v", err)
	}
	if !prefixedRes.(pluginapi.ModelRouteResponse).Handled {
		t.Fatalf("expected Handled=true for gemini-web-plus/ prefix even when route_unprefixed_models is false")
	}

	// SyncAccountIDToHostAuth without callbackID must still invoke host.auth.save over ABI.
	hostMethods = nil
	if err := p.SyncAccountIDToHostAuth("", "acc1@example.com"); err != nil {
		t.Fatalf("SyncAccountIDToHostAuth failed: %v", err)
	}
	foundSave := false
	for _, m := range hostMethods {
		if m == pluginabi.MethodHostAuthSave {
			foundSave = true
		}
	}
	if !foundSave {
		t.Fatalf("expected %s host call, got %v", pluginabi.MethodHostAuthSave, hostMethods)
	}

	// Quota reset must also notify host.routing.reset_cooldown.
	hostMethods = nil
	resetReq, _ := json.Marshal(pluginapi.QuotaResetRequest{
		Attributes: map[string]string{"account_id": "acc1@example.com"},
	})
	if _, err := p.HandleMethod(pluginabi.MethodQuotaReset, resetReq); err != nil {
		t.Fatalf("quota.reset failed: %v", err)
	}
	foundCooldownReset := false
	for _, m := range hostMethods {
		if m == pluginabi.MethodHostRoutingResetCooldown {
			foundCooldownReset = true
		}
	}
	if !foundCooldownReset {
		t.Fatalf("expected %s host call on quota.reset, got %v", pluginabi.MethodHostRoutingResetCooldown, hostMethods)
	}

	// Guest stop management endpoint must succeed and return status JSON.
	guestStopReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v0/management/gemini-web2api-plus/guest/stop",
	})
	guestStopRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, guestStopReq)
	if err != nil {
		t.Fatalf("guest/stop failed: %v", err)
	}
	if guestStopRes.(pluginapi.ManagementResponse).StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from guest/stop, got %d", guestStopRes.(pluginapi.ManagementResponse).StatusCode)
	}
}

func TestExecutorExecuteStreamFakeStreamDoesNotDeadlockOver16Chunks(t *testing.T) {
	tmpDir := t.TempDir()

	const (
		hostQueueCap = 16
		totalChunks  = 30
	)

	type streamBridge struct {
		mu       sync.Mutex
		cond     *sync.Cond
		draining bool
		closed   bool
		queue    [][]byte
		emitted  [][]byte
	}
	bridge := &streamBridge{}
	bridge.cond = sync.NewCond(&bridge.mu)

	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		switch method {
		case pluginabi.MethodHostStreamEmit:
			var req struct {
				StreamID string `json:"stream_id"`
				Payload  []byte `json:"payload"`
			}
			if err := json.Unmarshal(payload, &req); err != nil {
				return nil, err
			}
			bridge.mu.Lock()
			for !bridge.draining && len(bridge.queue) >= hostQueueCap && !bridge.closed {
				bridge.cond.Wait()
			}
			if bridge.draining {
				bridge.emitted = append(bridge.emitted, append([]byte(nil), req.Payload...))
			} else {
				bridge.queue = append(bridge.queue, append([]byte(nil), req.Payload...))
			}
			bridge.mu.Unlock()
		case pluginabi.MethodHostStreamClose:
			bridge.mu.Lock()
			bridge.closed = true
			bridge.cond.Broadcast()
			bridge.mu.Unlock()
		}
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		bridge.mu.Lock()
		bridge.closed = true
		bridge.cond.Broadcast()
		bridge.mu.Unlock()
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nfake_stream: true\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}

	rt.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/responses" && r.Header.Get("X-Test-Error") == "429" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for i := range totalChunks {
			_, _ = fmt.Fprintf(w, "event: response.output_text.delta\ndata: {\"seq\":%d}\n\n", i)
		}
	})

	streamReq, _ := json.Marshal(map[string]any{
		"stream_id": "stream-over-16",
		"model":     "gemini-4-neon",
		"format":    "openai-responses",
		"payload":   []byte(`{"model":"gemini-4-neon","input":"hi","stream":true}`),
	})

	type execResult struct {
		res any
		err error
	}
	done := make(chan execResult, 1)
	go func() {
		res, execErr := p.HandleMethod(pluginabi.MethodExecutorExecuteStream, streamReq)
		done <- execResult{res: res, err: execErr}
	}()

	select {
	case out := <-done:
		if out.err != nil {
			t.Fatalf("executor.execute_stream failed: %v", out.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("executor.execute_stream deadlocked before returning headers with fake_stream=true and >16 chunks")
	}

	// Start host stream consumption only AFTER executor.execute_stream returns, matching CPA streamBridgeStream.
	bridge.mu.Lock()
	bridge.draining = true
	bridge.emitted = append(bridge.emitted, bridge.queue...)
	bridge.queue = nil
	bridge.cond.Broadcast()
	deadline := time.Now().Add(3 * time.Second)
	for !bridge.closed && time.Now().Before(deadline) {
		bridge.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		bridge.mu.Lock()
	}
	closed := bridge.closed
	gotCount := len(bridge.emitted)
	bridge.mu.Unlock()

	if !closed {
		t.Fatalf("expected host.stream.close after draining, got closed=%v emitted=%d", closed, gotCount)
	}
	if gotCount != totalChunks {
		t.Fatalf("expected %d emitted SSE chunks, got %d", totalChunks, gotCount)
	}

	// Fallback without StreamID must still return inline chunks cleanly.
	inlineReq, _ := json.Marshal(map[string]any{
		"model":   "gemini-4-neon",
		"format":  "openai-responses",
		"payload": []byte(`{"model":"gemini-4-neon","input":"hi","stream":true}`),
	})
	inlineRes, err := p.HandleMethod(pluginabi.MethodExecutorExecuteStream, inlineReq)
	if err != nil {
		t.Fatalf("inline executor.execute_stream failed: %v", err)
	}
	inlineJSON, _ := json.Marshal(inlineRes)
	var parsedInline struct {
		Chunks []pluginapi.ExecutorStreamChunk `json:"chunks"`
	}
	if err := json.Unmarshal(inlineJSON, &parsedInline); err != nil {
		t.Fatalf("unmarshal inline response: %v", err)
	}
	if len(parsedInline.Chunks) != totalChunks {
		t.Fatalf("expected %d inline chunks when stream_id is empty, got %d", totalChunks, len(parsedInline.Chunks))
	}

	// Pre-header error under fake_stream=true must still propagate as HTTP error.
	errReq, _ := json.Marshal(map[string]any{
		"stream_id": "stream-err-429",
		"model":     "gemini-4-neon",
		"format":    "openai-responses",
		"headers":   map[string][]string{"X-Test-Error": {"429"}},
		"payload":   []byte(`{"model":"gemini-4-neon","input":"hi","stream":true}`),
	})
	_, err = p.HandleMethod(pluginabi.MethodExecutorExecuteStream, errReq)
	if err == nil {
		t.Fatal("expected error for 429 response")
	}
	pluginErr, ok := err.(*pluginabi.Error)
	if !ok || pluginErr.HTTPStatus != http.StatusTooManyRequests {
		t.Fatalf("expected *pluginabi.Error with status 429, got %T: %v", err, err)
	}
}

func TestExecutorStreamInjectsChatIncludeUsage(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	t.Setenv("HOME", tmpDir)
	t.Setenv("USERPROFILE", tmpDir)
	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nsync_auth_files: false\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}

	var (
		mu       sync.Mutex
		lastPath string
		lastBody []byte
	)
	rt.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf strings.Builder
		tmp := make([]byte, 4096)
		for {
			n, readErr := r.Body.Read(tmp)
			if n > 0 {
				buf.Write(tmp[:n])
			}
			if readErr != nil {
				break
			}
		}
		mu.Lock()
		lastPath = r.URL.Path
		lastBody = []byte(buf.String())
		mu.Unlock()

		if r.URL.Path == "/v1/chat/completions" && strings.Contains(buf.String(), `"stream":false`) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"chatcmpl_1","choices":[]}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	})

	cases := []struct {
		name              string
		method            string
		format            string
		payload           string
		wantPath          string
		wantStreamOptions bool
		wantIncludeUsage  bool
	}{
		{
			name:              "chat stream omits stream_options -> injects true",
			method:            pluginabi.MethodExecutorExecuteStream,
			format:            "openai",
			payload:           `{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			wantPath:          "/v1/chat/completions",
			wantStreamOptions: true,
			wantIncludeUsage:  true,
		},
		{
			name:              "chat stream empty stream_options -> injects true",
			method:            pluginabi.MethodExecutorExecuteStream,
			format:            "chat-completions",
			payload:           `{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{}}`,
			wantPath:          "/v1/chat/completions",
			wantStreamOptions: true,
			wantIncludeUsage:  true,
		},
		{
			name:              "chat stream null stream_options -> injects true",
			method:            pluginabi.MethodExecutorExecuteStream,
			format:            "openai",
			payload:           `{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":null}`,
			wantPath:          "/v1/chat/completions",
			wantStreamOptions: true,
			wantIncludeUsage:  true,
		},
		{
			name:              "chat stream explicit include_usage false -> preserved",
			method:            pluginabi.MethodExecutorExecuteStream,
			format:            "openai",
			payload:           `{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":false}}`,
			wantPath:          "/v1/chat/completions",
			wantStreamOptions: true,
			wantIncludeUsage:  false,
		},
		{
			name:              "chat non-stream -> does not inject stream_options",
			method:            pluginabi.MethodExecutorExecute,
			format:            "openai",
			payload:           `{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":false}`,
			wantPath:          "/v1/chat/completions",
			wantStreamOptions: false,
		},
		{
			name:              "responses stream -> does not inject stream_options",
			method:            pluginabi.MethodExecutorExecuteStream,
			format:            "openai-responses",
			payload:           `{"model":"gemini-4-neon","input":"hi","stream":true}`,
			wantPath:          "/v1/responses",
			wantStreamOptions: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqRaw, _ := json.Marshal(map[string]any{
				"model":   "gemini-4-neon",
				"format":  tc.format,
				"payload": []byte(tc.payload),
			})
			if _, err := p.HandleMethod(tc.method, reqRaw); err != nil {
				t.Fatalf("%s failed: %v", tc.method, err)
			}
			mu.Lock()
			gotPath := lastPath
			gotBody := append([]byte(nil), lastBody...)
			mu.Unlock()

			if gotPath != tc.wantPath {
				t.Fatalf("expected path %s, got %s", tc.wantPath, gotPath)
			}
			var parsed struct {
				StreamOptions *struct {
					IncludeUsage bool `json:"include_usage"`
				} `json:"stream_options"`
			}
			if err := json.Unmarshal(gotBody, &parsed); err != nil {
				t.Fatalf("unmarshal forwarded body %s: %v", string(gotBody), err)
			}
			if tc.wantStreamOptions {
				if parsed.StreamOptions == nil {
					t.Fatalf("expected stream_options in body, got %s", string(gotBody))
				}
				if parsed.StreamOptions.IncludeUsage != tc.wantIncludeUsage {
					t.Fatalf("expected include_usage=%v, got %v (body=%s)", tc.wantIncludeUsage, parsed.StreamOptions.IncludeUsage, string(gotBody))
				}
			} else if parsed.StreamOptions != nil {
				t.Fatalf("did not expect stream_options in body, got %s", string(gotBody))
			}
		})
	}
}

func TestGIFRoutingHighDemandSchedulingAndManagementStats(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nrouting_strategy: fill-first\naccount_order: acc1@example.com,acc2@example.com\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}

	// 1. Verify GIF and Video-GIF OpenAI-style prompt payloads route to image/video endpoints respectively.
	var (
		mu       sync.Mutex
		lastPath string
	)
	rt.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastPath = r.URL.Path
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	routeCases := []struct {
		model    string
		payload  string
		wantPath string
	}{
		{gemini.GIFModelID, `{"model":"gemini-gif","prompt":"a waving cat"}`, "/v1/images/generations"},
		{gemini.VideoGIFModelID, `{"model":"gemini-video-gif","prompt":"ocean waves"}`, "/v1/videos"},
	}
	for _, tc := range routeCases {
		execReq, _ := json.Marshal(map[string]any{
			"model":   tc.model,
			"format":  "openai",
			"payload": []byte(tc.payload),
		})
		if _, err := p.HandleMethod(pluginabi.MethodExecutorExecute, execReq); err != nil {
			t.Fatalf("executor.execute(%s) failed: %v", tc.model, err)
		}
		mu.Lock()
		gotPath := lastPath
		mu.Unlock()
		if gotPath != tc.wantPath {
			t.Fatalf("model %s routed to %s, want %s", tc.model, gotPath, tc.wantPath)
		}
	}

	// 2. Verify scheduler.pick deprioritizes an account flagged with high-demand model mismatch (modelAvoidUntil).
	for _, accID := range []string{"acc1@example.com", "acc2@example.com"} {
		client, err := gemini.NewClient(gemini.AccountSource{ID: accID, Concurrency: 1}, "", false)
		if err != nil {
			t.Fatalf("NewClient(%s) failed: %v", accID, err)
		}
		rt.Pool.Add(client, accID)
	}
	pick := func(model string) string {
		t.Helper()
		schedReq, _ := json.Marshal(pluginapi.SchedulerPickRequest{
			Provider: "gemini-web2api-plus",
			Model:    model,
			Candidates: []pluginapi.SchedulerAuthCandidate{
				{ID: "gemini-web2api-plus-acc1.json", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc1@example.com"}},
				{ID: "gemini-web2api-plus-acc2.json", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc2@example.com"}},
			},
		})
		res, err := p.HandleMethod(pluginabi.MethodSchedulerPick, schedReq)
		if err != nil {
			t.Fatalf("scheduler.pick(%s) failed: %v", model, err)
		}
		return res.(pluginapi.SchedulerPickResponse).AuthID
	}
	if got := pick("gemini-4-carbon"); got != "gemini-web2api-plus-acc1.json" {
		t.Fatalf("expected acc1 before high-demand mark, got %s", got)
	}
	rt.Pool.ReportFailure("acc1@example.com", "gemini-4-carbon", &gemini.ModelMismatchError{HighDemand: true})
	if got := pick("gemini-4-carbon"); got != "gemini-web2api-plus-acc2.json" {
		t.Fatalf("expected scheduler.pick to avoid high-demand acc1 and pick acc2, got %s", got)
	}
	// Other models unaffected by acc1's gemini-4-carbon high-demand mark must still prefer acc1 under fill-first.
	if got := pick("gemini-3.8-flash"); got != "gemini-web2api-plus-acc1.json" {
		t.Fatalf("expected acc1 to remain preferred for unaffected model, got %s", got)
	}

	// 3. Verify management stats, usage-refresh, status request_stats, and upgraded WebUI markers.
	statsReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/management/gemini-web2api-plus/stats",
	})
	statsRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, statsReq)
	if err != nil {
		t.Fatalf("management stats failed: %v", err)
	}
	statsResp := statsRes.(pluginapi.ManagementResponse)
	if statsResp.StatusCode != http.StatusOK || !strings.Contains(string(statsResp.Body), `"window_hours":24`) {
		t.Fatalf("unexpected stats response: status=%d body=%s", statsResp.StatusCode, string(statsResp.Body))
	}

	statusReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/management/gemini-web2api-plus/status",
	})
	statusRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, statusReq)
	if err != nil {
		t.Fatalf("management status failed: %v", err)
	}
	statusBody := string(statusRes.(pluginapi.ManagementResponse).Body)
	if !strings.Contains(statusBody, `"avoided_models":["gemini-4-carbon"]`) || !strings.Contains(statusBody, `"request_stats"`) {
		t.Fatalf("expected avoided_models and request_stats in status response: %s", statusBody)
	}

	uiReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/resource/plugins/gemini-web2api-plus/accounts",
	})
	uiRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, uiReq)
	if err != nil {
		t.Fatalf("management UI failed: %v", err)
	}
	uiHTML := string(uiRes.(pluginapi.ManagementResponse).Body)
	for _, needle := range []string{"Refresh Quotas", "Test Global Proxy", "Request Activity (Last 24h)", "Quota (5h / Weekly)"} {
		if !strings.Contains(uiHTML, needle) {
			t.Fatalf("expected WebUI to contain %q", needle)
		}
	}
}

func TestEmbeddedMCPListenerAndManagementRoute(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nmcp_listen: 127.0.0.1:0\nmcp_token: secret-mcp-test\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}

	// 1. Check status reports live MCP endpoint
	statusReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/management/gemini-web2api-plus/status",
	})
	statusRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, statusReq)
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	var statusDoc struct {
		Status struct {
			MCPEndpoint  string `json:"mcp_endpoint"`
			MCPListening bool   `json:"mcp_listening"`
		} `json:"status"`
	}
	if err := json.Unmarshal(statusRes.(pluginapi.ManagementResponse).Body, &statusDoc); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if !statusDoc.Status.MCPListening || !strings.HasSuffix(statusDoc.Status.MCPEndpoint, "/mcp") {
		t.Fatalf("expected active MCP listener in status, got: %+v", statusDoc.Status)
	}

	// 2. Unauthorized request to dedicated MCP listener must return 401 when mcp_token is set
	initBody := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`
	respUnauth, err := http.Post(statusDoc.Status.MCPEndpoint, "application/json", strings.NewReader(initBody))
	if err != nil {
		t.Fatalf("POST unauth MCP failed: %v", err)
	}
	_ = respUnauth.Body.Close()
	if respUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", respUnauth.StatusCode)
	}

	// 3. Authorized initialize + tools/list against dedicated MCP listener
	for _, body := range []string{
		initBody,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
	} {
		req, _ := http.NewRequest(http.MethodPost, statusDoc.Status.MCPEndpoint, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer secret-mcp-test")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST auth MCP failed: %v", err)
		}
		var buf strings.Builder
		tmp := make([]byte, 4096)
		for {
			n, rerr := resp.Body.Read(tmp)
			if n > 0 {
				buf.Write(tmp[:n])
			}
			if rerr != nil {
				break
			}
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 from MCP listener, got %d: %s", resp.StatusCode, buf.String())
		}
		if strings.Contains(body, "tools/list") {
			for _, toolName := range []string{"generate_image", "create_video_task", "get_video_status", "generate_music", "start_deep_research", "web_search"} {
				if !strings.Contains(buf.String(), toolName) {
					t.Fatalf("expected tool %q in MCP tools/list: %s", toolName, buf.String())
				}
			}
		}
	}

	// 4. Management MCP route (/v0/management/gemini-web2api-plus/mcp) must also respond cleanly
	mgmtMCPReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v0/management/gemini-web2api-plus/mcp",
		Body:   []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`),
	})
	mgmtMCPRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, mgmtMCPReq)
	if err != nil {
		t.Fatalf("management MCP route failed: %v", err)
	}
	mgmtResp := mgmtMCPRes.(pluginapi.ManagementResponse)
	if mgmtResp.StatusCode != http.StatusOK || !strings.Contains(string(mgmtResp.Body), "create_video_task") {
		t.Fatalf("unexpected management MCP response: status=%d body=%s", mgmtResp.StatusCode, string(mgmtResp.Body))
	}
}

func TestParsePluginConfigModelMappingFormatsAndErrors(t *testing.T) {
	yamlMap := []byte("model_mapping:\n  my-gemini: gemini-4-carbon\n  fast: gemini-3.8-flash\n")
	pcfg, cfg, _, err := cpa.ParsePluginConfig(yamlMap)
	if err != nil {
		t.Fatalf("ParsePluginConfig YAML map failed: %v", err)
	}
	if cfg.ModelMapping["my-gemini"] != "gemini-4-carbon" || cfg.ModelMapping["fast"] != "gemini-3.8-flash" {
		t.Fatalf("unexpected YAML map model_mapping: %+v (pcfg=%+v)", cfg.ModelMapping, pcfg.ModelMapping)
	}

	yamlStr := []byte("model_mapping: \"my-gemini:gemini-4-carbon,fast:gemini-3.8-flash\"\n")
	_, cfgStr, _, err := cpa.ParsePluginConfig(yamlStr)
	if err != nil {
		t.Fatalf("ParsePluginConfig string failed: %v", err)
	}
	if cfgStr.ModelMapping["my-gemini"] != "gemini-4-carbon" || cfgStr.ModelMapping["fast"] != "gemini-3.8-flash" {
		t.Fatalf("unexpected string model_mapping: %+v", cfgStr.ModelMapping)
	}

	jsonObj := []byte(`{"model_mapping":{"alias-a":"gemini-4-argon"}}`)
	_, cfgJSON, _, err := cpa.ParsePluginConfig(jsonObj)
	if err != nil {
		t.Fatalf("ParsePluginConfig JSON map failed: %v", err)
	}
	if cfgJSON.ModelMapping["alias-a"] != "gemini-4-argon" {
		t.Fatalf("unexpected JSON map model_mapping: %+v", cfgJSON.ModelMapping)
	}

	if _, _, _, err := cpa.ParsePluginConfig([]byte("model_mapping: [1, 2, 3]\n")); err == nil {
		t.Fatalf("expected invalid model_mapping type to return error")
	}
	if _, _, _, err := cpa.ParsePluginConfig([]byte("not: [valid: yaml")); err == nil {
		t.Fatalf("expected malformed YAML to return error")
	}
}

func TestSchedulerFillFirstConcurrencyAndShortCooldownReject(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(nil)
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\nrouting_strategy: fill-first\nper_account_concurrency: 2\naccount_order: acc1@example.com,acc2@example.com\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}

	c1, err := gemini.NewClient(gemini.AccountSource{ID: "acc1@example.com", Concurrency: 2}, "", false)
	if err != nil {
		t.Fatalf("NewClient acc1: %v", err)
	}
	c2, err := gemini.NewClient(gemini.AccountSource{ID: "acc2@example.com", Concurrency: 2}, "", false)
	if err != nil {
		t.Fatalf("NewClient acc2: %v", err)
	}
	rt.Pool.Add(c1, "acc1@example.com")
	rt.Pool.Add(c2, "acc2@example.com")

	candidates := []pluginapi.SchedulerAuthCandidate{
		{ID: "gemini-web2api-plus-acc1.json", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc1@example.com"}},
		{ID: "gemini-web2api-plus-acc2.json", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc2@example.com"}},
	}
	pick := func() pluginapi.SchedulerPickResponse {
		t.Helper()
		raw, _ := json.Marshal(pluginapi.SchedulerPickRequest{
			Provider:   "gemini-web2api-plus",
			Model:      "gemini-3.8-flash",
			Candidates: candidates,
		})
		res, err := p.HandleMethod(pluginabi.MethodSchedulerPick, raw)
		if err != nil {
			t.Fatalf("scheduler.pick failed: %v", err)
		}
		return res.(pluginapi.SchedulerPickResponse)
	}

	rel1, ok := c1.TryAcquireRequest()
	if !ok {
		t.Fatal("failed to acquire first slot on acc1")
	}
	if resp := pick(); resp.AuthID != "gemini-web2api-plus-acc1.json" {
		rel1()
		t.Fatalf("expected fill-first to keep picking acc1 while slot available (pending=1/2), got %+v", resp)
	}

	rel2, ok := c1.TryAcquireRequest()
	if !ok {
		rel1()
		t.Fatal("failed to acquire second slot on acc1")
	}
	if resp := pick(); resp.AuthID != "gemini-web2api-plus-acc2.json" {
		rel2()
		rel1()
		t.Fatalf("expected fill-first to spill to acc2 when acc1 is full (pending=2/2), got %+v", resp)
	}
	rel2()
	rel1()

	rt.Pool.SetTimings(30*time.Second, 30*time.Minute)
	rt.Pool.ReportFailure("acc1@example.com", "gemini-3.8-flash", &gemini.ProtocolError{HTTPStatus: 429, Code: 1095, Message: "rate limit"})
	rt.Pool.ReportFailure("acc2@example.com", "gemini-3.8-flash", &gemini.ProtocolError{HTTPStatus: 429, Code: 1095, Message: "rate limit"})
	resp := pick()
	if !resp.Handled || !resp.Reject || resp.RejectCode != "rate_limit_exceeded" {
		t.Fatalf("expected immediate reject when all accounts are cooling down (<1m), got %+v", resp)
	}
}

func TestExecutorStreamPanicAfterHeadersStillClosesHostStream(t *testing.T) {
	tmpDir := t.TempDir()
	closedCh := make(chan string, 1)
	p := cpa.NewPlugin(func(method string, raw []byte) ([]byte, error) {
		if method == pluginabi.MethodHostStreamClose {
			closedCh <- string(raw)
		}
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}

	rt.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.Header().Set("X-After-Header", "mutated")
		panic("boom after headers")
	})

	streamReq, _ := json.Marshal(map[string]any{
		"stream_id": "stream-panic-200",
		"model":     "gemini-4-neon",
		"format":    "openai-responses",
		"payload":   []byte(`{"model":"gemini-4-neon","input":"hi","stream":true}`),
	})
	if _, err := p.HandleMethod(pluginabi.MethodExecutorExecuteStream, streamReq); err != nil {
		t.Fatalf("executor.execute_stream failed: %v", err)
	}

	select {
	case closePayload := <-closedCh:
		if !strings.Contains(closePayload, "boom after headers") {
			t.Fatalf("expected panic error in host.stream.close, got %s", closePayload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("host.stream.close was never called after post-header panic")
	}
}

func TestSecurityAndRoutingBoundaries(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(nil)
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, []byte(`{}`))
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() failed: %v", err)
	}

	for _, badID := range []string{"../escape", "a/b", `a\b`, "..", "."} {
		if _, _, err := rt.ReadAccountStorageState(badID); err == nil || !strings.Contains(err.Error(), "invalid account_id") {
			t.Fatalf("expected invalid account_id error for %q, got %v", badID, err)
		}
	}

	var gotPath, gotRawPath string
	rt.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotRawPath = r.URL.EscapedPath()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	httpReqRaw, _ := json.Marshal(pluginapi.ExecutorHTTPRequest{
		Method: http.MethodGet,
		URL:    "v1/models",
	})
	httpRes, err := p.HandleMethod(pluginabi.MethodExecutorHTTPRequest, httpReqRaw)
	if err != nil {
		t.Fatalf("executor.http_request failed: %v", err)
	}
	if httpRes.(pluginapi.ExecutorHTTPResponse).StatusCode != http.StatusOK || gotPath != "/v1/models" {
		t.Fatalf("expected normalized /v1/models (200), got status=%d path=%q", httpRes.(pluginapi.ExecutorHTTPResponse).StatusCode, gotPath)
	}

	execReqRaw, _ := json.Marshal(map[string]any{
		"model":   "gemini-4?injected=1#frag",
		"format":  "gemini",
		"payload": []byte(`{"contents":[{"parts":[{"text":"hi"}]}]}`),
	})
	if _, err := p.HandleMethod(pluginabi.MethodExecutorExecute, execReqRaw); err != nil {
		t.Fatalf("executor.execute escaped model failed: %v", err)
	}
	if !strings.Contains(gotRawPath, "%3F") || !strings.Contains(gotRawPath, "%23") {
		t.Fatalf("expected model path characters to be escaped, got rawPath=%q path=%q", gotRawPath, gotPath)
	}

	tmpDir2 := t.TempDir()
	cfg2YAML := []byte("data_dir: " + filepath.ToSlash(tmpDir2) + "\nauto_start: false\nguest_enabled: false\nlog_file: true\n")
	reconf2Req, _ := json.Marshal(map[string]any{
		"config_yaml":    cfg2YAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	statusReq, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/management/gemini-web2api-plus/status",
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 5 {
			_, _ = p.HandleMethod(pluginabi.MethodManagementHandle, statusReq)
		}
	}()
	go func() {
		defer wg.Done()
		_, _ = p.HandleMethod(pluginabi.MethodPluginReconfigure, reconf2Req)
	}()
	wg.Wait()

	rt2, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime() after data_dir change failed: %v", err)
	}
	if rt2 == rt || !strings.HasPrefix(rt2.DataDir, filepath.Clean(tmpDir2)) {
		t.Fatalf("expected rebuilt runtime for new data_dir %s, got %s (same=%v)", tmpDir2, rt2.DataDir, rt2 == rt)
	}

	_, parsedCfg, _, err := cpa.ParsePluginConfig([]byte(`{}`))
	if err != nil {
		t.Fatalf("ParsePluginConfig empty failed: %v", err)
	}
	if parsedCfg.NonstreamKeepalive {
		t.Fatalf("expected NonstreamKeepalive=false in CPA plugin config, got true")
	}

	var gotHost, gotAlt, gotScheme string
	rt2.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotAlt = r.URL.Query().Get("alt")
		gotScheme = r.URL.Scheme
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	execHostReq, _ := json.Marshal(map[string]any{
		"model":   "gemini-3.8-flash",
		"format":  "gemini",
		"alt":     "sse",
		"headers": http.Header{"Host": {"proxy.example.org:8317"}},
		"payload": []byte(`{"contents":[{"parts":[{"text":"hi"}]}]}`),
	})
	if _, err := p.HandleMethod(pluginabi.MethodExecutorExecute, execHostReq); err != nil {
		t.Fatalf("executor.execute host/alt failed: %v", err)
	}
	if gotHost != "proxy.example.org:8317" || gotAlt != "sse" {
		t.Fatalf("expected Host=proxy.example.org:8317 and alt=sse, got host=%q alt=%q", gotHost, gotAlt)
	}

	httpUpperReq, _ := json.Marshal(pluginapi.ExecutorHTTPRequest{
		Method:  http.MethodGet,
		URL:     "HTTPS://api.example.org/v1beta/files",
		Headers: http.Header{"Host": {"direct.example.org:8317"}},
	})
	if _, err := p.HandleMethod(pluginabi.MethodExecutorHTTPRequest, httpUpperReq); err != nil {
		t.Fatalf("executor.http_request uppercase scheme failed: %v", err)
	}
	if gotHost != "direct.example.org:8317" || !strings.EqualFold(gotScheme, "https") {
		t.Fatalf("expected Host=direct.example.org:8317 and scheme=https, got host=%q scheme=%q", gotHost, gotScheme)
	}

	var countTokensHeader string
	rt2.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		countTokensHeader = r.Header.Get("X-Custom-Trace")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"totalTokens":7}`))
	})
	countReq, _ := json.Marshal(pluginapi.ExecutorRequest{
		Model:   "gemini-3.8-flash",
		Format:  "gemini",
		Headers: http.Header{"Host": {"tokens.example.org:8317"}, "X-Custom-Trace": {"trace-123"}},
	})
	if _, err := p.HandleMethod(pluginabi.MethodExecutorCountTokens, countReq); err != nil {
		t.Fatalf("executor.count_tokens header forwarding failed: %v", err)
	}
	if gotHost != "tokens.example.org:8317" || countTokensHeader != "trace-123" {
		t.Fatalf("expected count_tokens Host=tokens.example.org:8317 and X-Custom-Trace=trace-123, got host=%q trace=%q", gotHost, countTokensHeader)
	}

	isolatedHostAuth := t.TempDir()
	t.Setenv("CLIPROXY_AUTH_DIR", isolatedHostAuth)
	p.SyncAllAccountsToHostDir(rt2)
	dummyAuthPath := filepath.Join(isolatedHostAuth, "gemini-web2api-plus-temp-user.json")
	if err := os.WriteFile(dummyAuthPath, []byte(`{"account_id":"temp-user"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	p.RemoveAccountFromHostAuth("temp-user")
	if _, err := os.Stat(dummyAuthPath); !os.IsNotExist(err) {
		t.Fatalf("expected RemoveAccountFromHostAuth to remove %s, stat err=%v", dummyAuthPath, err)
	}
}

func TestParseResidentWorkerConfig(t *testing.T) {
	// 1. Default config enables lightweight in-process SpiderMonkey WAA with full warmup.
	pcfg, cfg, _, err := cpa.ParsePluginConfig(nil)
	if err != nil {
		t.Fatalf("ParsePluginConfig(nil) failed: %v", err)
	}
	if pcfg.ResidentWorker != "waa" || cfg.ResidentWorker != "waa" || cfg.ResidentBrowser {
		t.Fatalf("expected default resident_worker=waa, got pcfg=%q cfg=%q legacy=%v", pcfg.ResidentWorker, cfg.ResidentWorker, cfg.ResidentBrowser)
	}
	if cfg.WarmWorkers != -1 || cfg.MaxActiveWorkers != 0 || cfg.WarmStartupConcurrency != 2 || cfg.WAAShards != 0 {
		t.Fatalf("unexpected default resident tuning: warm=%d maxActive=%d conc=%d shards=%d",
			cfg.WarmWorkers, cfg.MaxActiveWorkers, cfg.WarmStartupConcurrency, cfg.WAAShards)
	}

	// 2. Legacy resident_browser: true maps cleanly to resident_worker: browser when resident_worker is unset.
	_, legacyCfg, _, err := cpa.ParsePluginConfig([]byte("resident_browser: true\n"))
	if err != nil {
		t.Fatalf("ParsePluginConfig(legacy) failed: %v", err)
	}
	if legacyCfg.ResidentWorker != "browser" || !legacyCfg.ResidentBrowser {
		t.Fatalf("expected legacy resident_browser=true -> resident_worker=browser, got %q (legacy=%v)", legacyCfg.ResidentWorker, legacyCfg.ResidentBrowser)
	}

	// 3. Explicit resident_worker + tuning parameters override defaults and legacy flags.
	customYAML := []byte("resident_worker: waa\nwarm_workers: 3\nmax_active_workers: 5\nwarm_startup_concurrency: 4\nwaa_shards: 3\n")
	_, customCfg, _, err := cpa.ParsePluginConfig(customYAML)
	if err != nil {
		t.Fatalf("ParsePluginConfig(custom) failed: %v", err)
	}
	if customCfg.ResidentWorker != "waa" || customCfg.WarmWorkers != 3 || customCfg.MaxActiveWorkers != 5 || customCfg.WarmStartupConcurrency != 4 || customCfg.WAAShards != 3 {
		t.Fatalf("unexpected custom resident config: %+v", customCfg)
	}

	// 4. Explicit resident_worker: off disables resident pool even if legacy resident_browser: true is left in YAML.
	_, offCfg, _, err := cpa.ParsePluginConfig([]byte("resident_worker: off\nresident_browser: true\nwarm_workers: 0\n"))
	if err != nil {
		t.Fatalf("ParsePluginConfig(off) failed: %v", err)
	}
	if offCfg.ResidentWorker != "off" || offCfg.ResidentBrowser || offCfg.WarmWorkers != 0 {
		t.Fatalf("expected resident_worker=off warm=0, got mode=%q legacy=%v warm=%d", offCfg.ResidentWorker, offCfg.ResidentBrowser, offCfg.WarmWorkers)
	}
}

func TestSchedulerPickHostDispatchedSessionAffinityAndExclusions(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(nil)
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, nil)
	}()

	cfgYAML := []byte(
		"data_dir: " + filepath.ToSlash(tmpDir) + "\n" +
			"auto_start: false\n" +
			"guest_enabled: false\n" +
			"resident_worker: off\n" +
			"routing_strategy: round-robin\n" +
			"model_accounts: gemini-4-neon:acc1@example.com|acc2@example.com\n",
	)
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}
	rt, err := p.Runtime()
	if err != nil {
		t.Fatalf("Runtime failed: %v", err)
	}
	for _, id := range []string{"acc1@example.com", "acc2@example.com", "acc3@example.com"} {
		cl, cErr := gemini.NewClient(gemini.AccountSource{ID: id, Concurrency: 2}, "", false)
		if cErr != nil {
			t.Fatal(cErr)
		}
		rt.Pool.Register(id, balancer.AccountInfo{Source: "cookie"}, false)
		rt.Pool.SetClient(id, cl)
		rt.Pool.MarkReady(id)
	}
	rt.Pool.MarkFailed("acc2@example.com", gemini.ErrSignedOut)

	candidates := []pluginapi.SchedulerAuthCandidate{
		{ID: "auth-acc1", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc1@example.com"}},
		{ID: "auth-acc2", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc2@example.com"}},
		{ID: "auth-acc3", Provider: "gemini-web2api-plus", Status: "active", Attributes: map[string]string{"provider": "gemini-web2api-plus", "account_id": "acc3@example.com"}},
	}

	hostReq, _ := json.Marshal(pluginapi.SchedulerPickRequest{
		Provider:   "gemini-web2api-plus",
		Providers:  []string{"gemini-web2api-plus"},
		Model:      "gemini-4-neon",
		Candidates: candidates,
		Options: pluginapi.SchedulerOptions{
			Metadata: map[string]any{pluginapi.SelectionIDMetadataKey: "sel-host-1"},
		},
	})
	res, err := p.HandleMethod(pluginabi.MethodSchedulerPick, hostReq)
	if err != nil {
		t.Fatalf("host-dispatched scheduler.pick failed: %v", err)
	}
	resp := res.(pluginapi.SchedulerPickResponse)
	if resp.Handled || resp.Reject {
		t.Fatalf("expected Handled=false deferring to host SessionAffinitySelector, got %+v", resp)
	}
	excluded := strings.Join(resp.ExcludeCandidates, ",")
	if !strings.Contains(excluded, "auth-acc2") || !strings.Contains(excluded, "auth-acc3") || strings.Contains(excluded, "auth-acc1") {
		t.Fatalf("expected auth-acc2 (auth_required) and auth-acc3 (model_accounts) excluded while keeping auth-acc1, got %v", resp.ExcludeCandidates)
	}

	rt.Pool.ReportFailure("acc1@example.com", "gemini-4-neon", &gemini.ProtocolError{HTTPStatus: 429, Message: "quota", Retryable: true})

	resCool, err := p.HandleMethod(pluginabi.MethodSchedulerPick, hostReq)
	if err != nil {
		t.Fatalf("cooldown scheduler.pick failed: %v", err)
	}
	coolResp := resCool.(pluginapi.SchedulerPickResponse)
	if !coolResp.Handled || !coolResp.Reject || coolResp.RejectCode != "rate_limit_exceeded" || coolResp.RejectHTTPStatus != 429 || coolResp.RejectRetryAfterSeconds <= 0 {
		t.Fatalf("expected 429 rate_limit_exceeded rejection when all eligible accounts cool down, got %+v", coolResp)
	}

	multiReq, _ := json.Marshal(pluginapi.SchedulerPickRequest{
		Provider:   "gemini-web2api-plus",
		Providers:  []string{"gemini-web2api-plus", "antigravity"},
		Model:      "gemini-4-neon",
		Candidates: candidates,
		Options: pluginapi.SchedulerOptions{
			Metadata: map[string]any{pluginapi.SelectionIDMetadataKey: "sel-host-2"},
		},
	})
	resMulti, err := p.HandleMethod(pluginabi.MethodSchedulerPick, multiReq)
	if err != nil {
		t.Fatalf("multi-provider cooldown scheduler.pick failed: %v", err)
	}
	multiResp := resMulti.(pluginapi.SchedulerPickResponse)
	if multiResp.Handled || multiResp.Reject || len(multiResp.ExcludeCandidates) != 3 {
		t.Fatalf("expected multi-provider cooldown to defer with all 3 gemini candidates excluded, got %+v", multiResp)
	}

	rt.Pool.ReportSuccess("acc1@example.com", "gemini-4-neon")
	rt.Pool.MarkReady("acc2@example.com")
	pickWithSession := func(sid string) string {
		t.Helper()
		raw, _ := json.Marshal(pluginapi.SchedulerPickRequest{
			Provider:   "gemini-web2api-plus",
			Model:      "gemini-4-neon",
			Candidates: candidates[:2],
			Options: pluginapi.SchedulerOptions{
				Headers: map[string][]string{"Session_id": {sid}},
			},
		})
		r, rErr := p.HandleMethod(pluginabi.MethodSchedulerPick, raw)
		if rErr != nil {
			t.Fatalf("scheduler.pick(%s) failed: %v", sid, rErr)
		}
		sr := r.(pluginapi.SchedulerPickResponse)
		if !sr.Handled || sr.Reject || sr.AuthID == "" {
			t.Fatalf("unexpected direct scheduler.pick(%s) response: %+v", sid, sr)
		}
		return sr.AuthID
	}
	first := pickWithSession("codex-sess-A")
	for i := 0; i < 3; i++ {
		if got := pickWithSession("codex-sess-A"); got != first {
			t.Fatalf("expected session codex-sess-A pinned to %s on turn %d, got %s", first, i+2, got)
		}
	}
	other := pickWithSession("codex-sess-B")
	if other == first {
		t.Fatalf("expected distinct session codex-sess-B to round-robin to other account, still got %s", other)
	}
}

func TestManagementRegisterAndDispatchV8AndLegacyV0(t *testing.T) {
	t.Setenv("GEMINI_WEB2API_NO_AUTO_BROWSER", "1")
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(func(method string, payload []byte) ([]byte, error) {
		return json.Marshal(pluginabi.Envelope{OK: true, Result: json.RawMessage(`{}`)})
	})
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, nil)
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}

	// 1. Register under CPA v8 BasePath and ResourceBasePath
	v8RegRaw, _ := json.Marshal(pluginapi.ManagementRegistrationRequest{
		BasePath:         "/v8/management",
		ResourceBasePath: "/v8/resource/plugins/gemini-web2api-plus",
	})
	v8RegRes, err := p.HandleMethod(pluginabi.MethodManagementRegister, v8RegRaw)
	if err != nil {
		t.Fatalf("management.register v8 failed: %v", err)
	}
	v8RegJSON, _ := json.Marshal(v8RegRes)
	if !strings.Contains(string(v8RegJSON), `"/v8/management/gemini-web2api-plus/status"`) ||
		!strings.Contains(string(v8RegJSON), `"/v8/management/gemini-web2api-plus/mcp"`) ||
		!strings.Contains(string(v8RegJSON), `"/v8/management/gemini-web2api-plus/logs"`) ||
		strings.Contains(string(v8RegJSON), `"/v0/management/gemini-web2api-plus/`) {
		t.Fatalf("expected all registered management routes under /v8/management/gemini-web2api-plus/*, got: %s", string(v8RegJSON))
	}

	loginStartRaw, _ := json.Marshal(pluginapi.AuthLoginStartRequest{
		Provider: "gemini-web2api-plus",
		BaseURL:  "http://127.0.0.1:8317/v8/management",
	})
	loginStartRes, err := p.HandleMethod(pluginabi.MethodAuthLoginStart, loginStartRaw)
	if err != nil {
		t.Fatalf("auth.login_start failed: %v", err)
	}
	loginResp := loginStartRes.(pluginapi.AuthLoginStartResponse)
	wantLoginURL := "http://127.0.0.1:8317/v8/resource/plugins/gemini-web2api-plus/accounts"
	if loginResp.URL != wantLoginURL {
		t.Fatalf("expected login URL %q, got %q", wantLoginURL, loginResp.URL)
	}

	// 2. Register when BasePath already includes plugin suffix
	v8ScopedRaw := []byte(`{"base_path":"/v8/management/plugin-routes/gemini-web2api-plus","resource_base_path":"/v8/resource/plugins/gemini-web2api-plus"}`)
	v8ScopedRes, err := p.HandleMethod(pluginabi.MethodManagementRegister, v8ScopedRaw)
	if err != nil {
		t.Fatalf("management.register scoped v8 failed: %v", err)
	}
	v8ScopedJSON, _ := json.Marshal(v8ScopedRes)
	if !strings.Contains(string(v8ScopedJSON), `"/v8/management/plugin-routes/gemini-web2api-plus/status"`) ||
		strings.Contains(string(v8ScopedJSON), `gemini-web2api-plus/gemini-web2api-plus/status`) {
		t.Fatalf("expected non-duplicated plugin-routes paths, got: %s", string(v8ScopedJSON))
	}

	// 3. Static WebUI HTML served on both v0 and v8 resource paths and contains v8 client logic
	for _, uiPath := range []string{
		"/v0/resource/plugins/gemini-web2api-plus/accounts",
		"/v8/resource/plugins/gemini-web2api-plus/accounts",
		"/accounts",
	} {
		reqRaw, _ := json.Marshal(pluginapi.ManagementRequest{
			Method: http.MethodGet,
			Path:   uiPath,
		})
		res, err := p.HandleMethod(pluginabi.MethodManagementHandle, reqRaw)
		if err != nil {
			t.Fatalf("management.handle UI (%s) failed: %v", uiPath, err)
		}
		resp := res.(pluginapi.ManagementResponse)
		body := string(resp.Body)
		if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Headers.Get("Content-Type"), "text/html") {
			t.Fatalf("expected 200 text/html for %s, got status=%d ct=%q", uiPath, resp.StatusCode, resp.Headers.Get("Content-Type"))
		}
		for _, marker := range []string{
			"MGMT_V8_BASE = '/v8/management'",
			"MGMT_V8_PLUGIN_ROUTES_BASE = MGMT_V8_BASE + '/plugin-routes'",
			"MGMT_V8_BASE + '/plugins'",
			"X-CPA-Plugin-Generation",
			"X-CPA-Plugin-SHA256",
			"isPluginGenerationMismatch",
		} {
			if !strings.Contains(body, marker) {
				t.Fatalf("WebUI served at %s missing v8 marker %q", uiPath, marker)
			}
		}
		if strings.Contains(body, "'/v0/management/'") || strings.Contains(body, "'/v8/management/'") || strings.Contains(body, "'/v8/management/plugin-routes/'") {
			t.Fatalf("WebUI served at %s must not embed trailing-slash management path literals that oh-my-cpa rebasePluginReferences corrupts", uiPath)
		}
		if strings.Contains(body, "apiCall('/v0/management/gemini-web2api-plus/") {
			t.Fatalf("WebUI served at %s still contains hardcoded /v0/management/gemini-web2api-plus/ apiCall", uiPath)
		}
	}

	// 4. Management API dispatch across v8 plugin-routes, v8 base, legacy v0, and relative subpaths
	for _, statusPath := range []string{
		"/v0/management/gemini-web2api-plus/status",
		"/v8/management/gemini-web2api-plus/status",
		"/v8/management/plugin-routes/gemini-web2api-plus/gemini-web2api-plus/status",
		"/v8/management/plugin-routes/gemini-web2api-plus/status",
		"/gemini-web2api-plus/status",
		"/status",
	} {
		reqRaw, _ := json.Marshal(pluginapi.ManagementRequest{
			Method: http.MethodGet,
			Path:   statusPath,
		})
		res, err := p.HandleMethod(pluginabi.MethodManagementHandle, reqRaw)
		if err != nil {
			t.Fatalf("management.handle status (%s) failed: %v", statusPath, err)
		}
		resp := res.(pluginapi.ManagementResponse)
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(resp.Body), `"client_profile":"desktop"`) {
			t.Fatalf("unexpected status response for %s: status=%d body=%s", statusPath, resp.StatusCode, string(resp.Body))
		}
	}

	for _, accPath := range []string{
		"/v8/management/plugin-routes/gemini-web2api-plus/gemini-web2api-plus/accounts",
		"/v8/management/plugin-routes/gemini-web2api-plus/accounts",
		"/v8/management/gemini-web2api-plus/accounts",
		"/v0/management/gemini-web2api-plus/accounts",
	} {
		reqRaw, _ := json.Marshal(pluginapi.ManagementRequest{
			Method: http.MethodGet,
			Path:   accPath,
		})
		res, err := p.HandleMethod(pluginabi.MethodManagementHandle, reqRaw)
		if err != nil {
			t.Fatalf("management.handle accounts (%s) failed: %v", accPath, err)
		}
		resp := res.(pluginapi.ManagementResponse)
		if resp.StatusCode != http.StatusOK || !strings.Contains(resp.Headers.Get("Content-Type"), "application/json") || !strings.Contains(string(resp.Body), `"accounts"`) {
			t.Fatalf("expected 200 JSON accounts for %s, got status=%d ct=%q body=%s", accPath, resp.StatusCode, resp.Headers.Get("Content-Type"), string(resp.Body))
		}
	}

	postAccRaw, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodPost,
		Path:   "/v8/management/plugin-routes/gemini-web2api-plus/accounts",
		Body:   []byte(`{}`),
	})
	postAccRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, postAccRaw)
	if err != nil {
		t.Fatalf("POST accounts failed: %v", err)
	}
	postAccResp := postAccRes.(pluginapi.ManagementResponse)
	if postAccResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(postAccResp.Body), "cookies or storage_state is required") {
		t.Fatalf("expected 400 JSON error for empty POST accounts, got status=%d body=%s", postAccResp.StatusCode, string(postAccResp.Body))
	}

	otherRaw, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v8/management/plugin-routes/other-plugin/status",
	})
	otherRes, err := p.HandleMethod(pluginabi.MethodManagementHandle, otherRaw)
	if err != nil {
		t.Fatalf("other-plugin route failed: %v", err)
	}
	if otherRes.(pluginapi.ManagementResponse).StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for cross-plugin path, got %+v", otherRes)
	}
}

func TestWebUIResilientToOhMyCPARebasing(t *testing.T) {
	tmpDir := t.TempDir()
	p := cpa.NewPlugin(nil)
	defer func() {
		_, _ = p.HandleMethod(pluginabi.MethodPluginShutdown, nil)
	}()

	cfgYAML := []byte("data_dir: " + filepath.ToSlash(tmpDir) + "\nauto_start: false\nguest_enabled: false\n")
	regReq, _ := json.Marshal(map[string]any{
		"config_yaml":    cfgYAML,
		"schema_version": pluginabi.SchemaVersion,
	})
	if _, err := p.HandleMethod(pluginabi.MethodPluginRegister, regReq); err != nil {
		t.Fatalf("plugin.register failed: %v", err)
	}

	reqRaw, _ := json.Marshal(pluginapi.ManagementRequest{
		Method: http.MethodGet,
		Path:   "/v0/resource/plugins/gemini-web2api-plus/accounts",
	})
	resRaw, err := p.HandleMethod(pluginabi.MethodManagementHandle, reqRaw)
	if err != nil {
		t.Fatalf("management.handle UI failed: %v", err)
	}
	htmlBody := string(resRaw.(pluginapi.ManagementResponse).Body)

	pluginHostRef := regexp.MustCompile(`(^|[^A-Za-z0-9_.:/\\-])(/(?:v0/resource/plugins|v[08]/management)/)`)
	if loc := pluginHostRef.FindStringSubmatchIndex(htmlBody); loc != nil {
		t.Fatalf("WebUI HTML contains literal matched by oh-my-cpa rebasePluginReferences: %q", htmlBody[loc[0]:loc[1]])
	}

	rebasedHTML := pluginHostRef.ReplaceAllString(htmlBody, "${1}/api/v1/plugin-host${2}")
	scriptStart := strings.Index(rebasedHTML, "<script>")
	scriptEnd := strings.LastIndex(rebasedHTML, "</script>")
	if scriptStart < 0 || scriptEnd <= scriptStart {
		t.Fatalf("failed to locate inline <script> in WebUI HTML")
	}
	inlineJS := rebasedHTML[scriptStart+len("<script>") : scriptEnd]

	nodeBin, err := exec.LookPath("node")
	if err != nil {
		return
	}
	harness := `
const vm = require('vm');
const calls = [];
const elements = new Map();
function getEl(id) {
  if (!elements.has(id)) {
    elements.set(id, { id, value: id === 'mgmtKey' ? 'test-mgmt-key' : '', textContent: '', innerHTML: '', className: '', style: {}, dataset: {}, focus() {}, setAttribute() {}, getAttribute() { return ''; } });
  }
  return elements.get(id);
}
const ctx = {
  console, setTimeout: () => 0, clearTimeout: () => {}, setInterval: () => 0, clearInterval: () => {},
  URL, URLSearchParams, Map, Set, Date, Array, Object, String, Number, Boolean, Error, RegExp, JSON, Promise, Math,
  navigator: { language: 'en-US' },
  location: { origin: 'http://127.0.0.1:8080', pathname: '/api/v1/plugin-host/v0/resource/plugins/gemini-web2api-plus/accounts', search: '', hash: '', href: 'http://127.0.0.1:8080/api/v1/plugin-host/v0/resource/plugins/gemini-web2api-plus/accounts', reload() {} },
  history: { replaceState() {}, pushState() {} },
  localStorage: { getItem() { return null; }, setItem() {}, removeItem() {} },
  sessionStorage: { getItem() { return null; }, setItem() {}, removeItem() {} },
  document: {
    hidden: false,
    documentElement: { lang: 'en' },
    getElementById: getEl,
    querySelectorAll: () => [],
    addEventListener: () => {}
  },
  fetch: async (url, opts) => {
    const rawUrl = String(url);
    const rebasedUrl = /^\/v[08]\/management\//.test(rawUrl) ? '/api/v1/plugin-host' + rawUrl : rawUrl;
    calls.push({ url: rawUrl, rebasedUrl, method: (opts && opts.method) || 'GET', headers: (opts && opts.headers) || {} });
    if (rebasedUrl === '/api/v1/plugin-host/v8/management/plugins') {
      return {
        ok: true, status: 200,
        text: async () => JSON.stringify({
          plugins: [{
            id: 'gemini-web2api-plus',
            enabled: true,
            fused: false,
            runtime_generation: 7,
            artifact_sha256: '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
            management_routes: [
              { method: 'GET', path: '/v0/management/gemini-web2api-plus/status' },
              { method: 'GET', path: '/v8/management/gemini-web2api-plus/logs' },
              { method: 'POST', path: '/v8/management/plugin-routes/gemini-web2api-plus/gemini-web2api-plus/accounts/refresh' }
            ]
          }]
        })
      };
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ status: { state: 'RUNNING', running: true }, accounts: [], cooldowns: [], logs: [], records: [], totals: {}, recent: {} }) };
  }
};
ctx.window = ctx;
ctx.self = ctx;
ctx.globalThis = ctx;
vm.createContext(ctx);
vm.runInContext(process.env.WEBUI_JS, ctx);
(async () => {
  await ctx.apiCall('status');
  await ctx.apiCall('logs');
  await ctx.apiCall('accounts/refresh', 'POST', { account_id: 'a' });
  await ctx.apiCall('/api/v1/plugin-host/v0/management/gemini-web2api-plus/status');
  const expected = {
    status: '/v8/management/plugin-routes/gemini-web2api-plus/gemini-web2api-plus/status',
    logs: '/v8/management/plugin-routes/gemini-web2api-plus/gemini-web2api-plus/logs',
    refresh: '/v8/management/plugin-routes/gemini-web2api-plus/gemini-web2api-plus/accounts/refresh'
  };
  for (const [label, want] of Object.entries(expected)) {
    const matched = calls.find(c => c.url === want && c.rebasedUrl === '/api/v1/plugin-host' + want);
    if (!matched) {
      throw new Error('missing expected ' + label + ' URL ' + want + ', got: ' + JSON.stringify(calls));
    }
    if (matched.headers['X-CPA-Plugin-Generation'] !== '7') {
      throw new Error('missing generation header on ' + label + ': ' + JSON.stringify(matched.headers));
    }
  }
  const bad = calls.find(c => c.url.includes('/v0/management/') || c.url.includes('/plugin-routes/gemini-web2api-plus/v0/'));
  if (bad) {
    throw new Error('corrupted route URL requested: ' + bad.url);
  }
})().catch(err => { console.error(err); process.exit(1); });
`
	cmd := exec.Command(nodeBin, "-e", harness)
	cmd.Env = append(os.Environ(), "WEBUI_JS="+inlineJS)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("rebased WebUI JS execution failed: %v\n%s", err, string(out))
	}
}

func TestBuiltDynamicLibraryExists(t *testing.T) {
	ext := ".so"
	switch runtime.GOOS {
	case "darwin":
		ext = ".dylib"
	case "windows":
		ext = ".dll"
	}
	libPath := filepath.Join("..", "..", "dist", "plugins", runtime.GOOS, runtime.GOARCH, "gemini-web2api-plus"+ext)
	info, err := os.Stat(libPath)
	if err != nil {
		t.Skipf("shared library not found at %s: %v", libPath, err)
	}
	if info.Size() < 1*1024*1024 {
		t.Fatalf("expected built shared library > 1MB, got %d bytes", info.Size())
	}
}
