package cpa

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/app"
	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/chromeauth"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/pluginapi"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
)

type rpcManagementRequest struct {
	pluginapi.ManagementRequest
	HostCallbackID string `json:"host_callback_id,omitempty"`
}

type rpcManagementRegistrationResponse struct {
	Routes    []pluginapi.ManagementRoute `json:"routes,omitempty"`
	Resources []pluginapi.ResourceRoute   `json:"resources,omitempty"`
}

const browserDetectionCacheTTL = 30 * time.Second

func (p *Plugin) detectLoginBrowser(preferredOverride string) chromeauth.BrowserStatus {
	cfg := p.Config()
	preferred := strings.TrimSpace(preferredOverride)
	if preferred == "" {
		preferred = cfg.LoginBrowser
	}
	opts := chromeauth.BrowserDetectionOptions{
		Preferred:    preferred,
		CamoufoxPath: cfg.CamoufoxPath,
		ChromePath:   cfg.ChromePath,
		DataDir:      cfg.DataDir,
	}
	now := time.Now()
	p.browserCacheMu.Lock()
	if p.browserCache != nil && p.browserCache.key == opts && now.Before(p.browserCache.expiresAt) {
		status := p.browserCache.status
		p.browserCacheMu.Unlock()
		return status
	}
	p.browserCacheMu.Unlock()

	status := chromeauth.DetectBrowserStatus(opts)
	p.browserCacheMu.Lock()
	p.browserCache = &browserCacheEntry{
		key:       opts,
		status:    status,
		expiresAt: time.Now().Add(browserDetectionCacheTTL),
	}
	p.browserCacheMu.Unlock()
	return status
}

func (p *Plugin) buildIsolatedLoginRequest(rt *app.PluginRuntime, proxy string, accountID string, preferredEngine string) chromeauth.IsolatedLoginRequest {
	cfg := p.Config()
	preferred := strings.TrimSpace(preferredEngine)
	if preferred == "" {
		preferred = cfg.LoginBrowser
	}
	fpDir := cfg.AccountsDir
	if rt != nil && strings.TrimSpace(rt.AuthDir) != "" {
		fpDir = rt.AuthDir
	}
	return chromeauth.IsolatedLoginRequest{
		PreferredEngine: preferred,
		CamoufoxPath:    cfg.CamoufoxPath,
		BrowserPath:     cfg.ChromePath,
		DataDir:         cfg.DataDir,
		FingerprintDir:  fpDir,
		ProxyURL:        strings.TrimSpace(proxy),
		AccountID:       strings.TrimSpace(accountID),
		Timeout:         5 * time.Minute,
	}
}

func (p *Plugin) handleCLIRegister() (any, error) {
	return pluginapi.CommandLineRegistrationResponse{
		Flags: []pluginapi.CommandLineFlag{
			{
				Name:         "gemini-web2api-plus-login",
				Type:         "bool",
				DefaultValue: "false",
				Usage:        "Launch isolated local browser (prefers installed Camoufox for fingerprint isolation, falls back to Chrome) to sign in to Google Gemini Web",
			},
			{
				Name:         "gemini-web2api-plus-status",
				Type:         "bool",
				DefaultValue: "false",
				Usage:        "Print Gemini-Web2API Plus plugin account pool and runtime status",
			},
		},
	}, nil
}

func (p *Plugin) handleCLIRun(raw []byte) (any, error) {
	var req pluginapi.CommandLineExecutionRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	rt, err := p.Runtime()
	if err != nil {
		return pluginapi.CommandLineExecutionResponse{
			ExitCode: 1,
			Stderr:   []byte("Failed to initialize Gemini-Web2API Plus runtime: " + err.Error() + "\n"),
		}, nil
	}

	if flag, ok := req.TriggeredFlags["gemini-web2api-plus-login"]; ok && flag.Set && strings.EqualFold(flag.Value, "true") {
		res, err := chromeauth.RunIncognitoLogin(p.baseContext(), p.buildIsolatedLoginRequest(rt, p.AppConfig().ProxyURL, "", ""))
		if err != nil {
			return pluginapi.CommandLineExecutionResponse{
				ExitCode: 1,
				Stderr:   []byte("Isolated browser login failed: " + err.Error() + "\n"),
			}, nil
		}
		stateBytes, _ := json.MarshalIndent(res.StorageState, "", "  ")
		importedID, err := rt.Accounts.ImportState(stateBytes)
		if err != nil {
			return pluginapi.CommandLineExecutionResponse{
				ExitCode: 1,
				Stderr:   []byte("Failed to import logged-in account: " + err.Error() + "\n"),
			}, nil
		}
		_ = p.SyncAccountIDToHostAuth("", importedID)
		out, _ := json.MarshalIndent(map[string]any{
			"account_id":           importedID,
			"email":                res.Email,
			"browser_engine":       res.BrowserEngine,
			"fingerprint_isolated": res.FingerprintApplied,
			"fallback_from":        res.FallbackFrom,
		}, "", "  ")
		return pluginapi.CommandLineExecutionResponse{
			ExitCode: 0,
			Stdout:   []byte("Successfully logged in and imported Gemini Web account:\n" + string(out) + "\n"),
		}, nil
	}

	if flag, ok := req.TriggeredFlags["gemini-web2api-plus-status"]; ok && flag.Set && strings.EqualFold(flag.Value, "true") {
		poolStatus := rt.Pool.Status()
		out, _ := json.MarshalIndent(poolStatus, "", "  ")
		return pluginapi.CommandLineExecutionResponse{
			ExitCode: 0,
			Stdout:   []byte(string(out) + "\n"),
		}, nil
	}

	return pluginapi.CommandLineExecutionResponse{ExitCode: 0}, nil
}

type rpcManagementRegisterRequest struct {
	BasePath              string `json:"base_path"`
	BasePathSnake         string `json:"basePath"`
	ResourceBasePath      string `json:"resource_base_path"`
	ResourceBasePathSnake string `json:"resourceBasePath"`
}

func (p *Plugin) handleManagementRegister(raw []byte) (any, error) {
	if len(raw) > 0 {
		var req rpcManagementRegisterRequest
		if err := json.Unmarshal(raw, &req); err == nil {
			basePath := strings.TrimSpace(req.BasePath)
			if basePath == "" {
				basePath = strings.TrimSpace(req.BasePathSnake)
			}
			resourceBasePath := strings.TrimSpace(req.ResourceBasePath)
			if resourceBasePath == "" {
				resourceBasePath = strings.TrimSpace(req.ResourceBasePathSnake)
			}
			p.setManagementPaths(basePath, resourceBasePath)
		}
	}
	routePrefix := p.managementBasePath()
	if !strings.HasSuffix(routePrefix, "/"+PluginID) {
		routePrefix += "/" + PluginID
	}
	return rpcManagementRegistrationResponse{
		Routes: []pluginapi.ManagementRoute{
			{Method: http.MethodGet, Path: routePrefix + "/status", Description: "Get Gemini-Web2API Plus runtime status, accounts, models, guest session, and cooldowns"},
			{Method: http.MethodPost, Path: routePrefix + "/service/start", Description: "Start Gemini-Web2API Plus generation service"},
			{Method: http.MethodPost, Path: routePrefix + "/service/stop", Description: "Stop Gemini-Web2API Plus generation service"},
			{Method: http.MethodPost, Path: routePrefix + "/guest/relaunch", Description: "Start or relaunch anonymous Gemini Web guest session"},
			{Method: http.MethodPost, Path: routePrefix + "/guest/stop", Description: "Stop anonymous Gemini Web guest session"},
			{Method: http.MethodGet, Path: routePrefix + "/accounts", Description: "List Gemini-Web2API Plus accounts"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts", Description: "Import Gemini-Web2API Plus account from Cookie header, Netscape cookies.txt, or StorageState JSON"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/login-browser", Description: "Launch isolated local browser (Camoufox if installed, else Chrome) to sign in to Google Gemini Web and auto-import account"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/relogin", Description: "Re-authenticate an existing Gemini-Web2API Plus account via isolated local browser (Camoufox if installed, else Chrome)"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/refresh", Description: "Verify and refresh an account's model catalog and usage quota"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/update", Description: "Update account settings (enabled, proxy)"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/delete", Description: "Delete an account"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/sync-auth", Description: "Sync all Gemini-Web2API Plus accounts to CLIProxyAPI auths/ directory"},
			{Method: http.MethodPost, Path: routePrefix + "/accounts/usage-refresh", Description: "Refresh official 5h/weekly usage quotas across all ready accounts"},
			{Method: http.MethodPost, Path: routePrefix + "/proxies/probe", Description: "Probe connectivity, latency, exit IP, and /sorry status for a proxy or account"},
			{Method: http.MethodPost, Path: routePrefix + "/cooldowns/clear", Description: "Clear account cooldowns"},
			{Method: http.MethodGet, Path: routePrefix + "/stats", Description: "Get 24h request statistics and recent request records from SQLite store"},
			{Method: http.MethodGet, Path: routePrefix + "/request-detail", Description: "Get captured request/response body and logs for a specific request ID"},
			{Method: http.MethodGet, Path: routePrefix + "/request-download", Description: "Download captured request/response body or logs as a .txt file"},
			{Method: http.MethodPost, Path: routePrefix + "/mcp", Description: "Embedded Gemini-Web2API MCP Streamable HTTP endpoint (JSON-RPC POST)"},
			{Method: http.MethodGet, Path: routePrefix + "/mcp", Description: "Embedded Gemini-Web2API MCP Streamable HTTP endpoint (GET)"},
			{Method: http.MethodDelete, Path: routePrefix + "/mcp", Description: "Embedded Gemini-Web2API MCP Streamable HTTP endpoint (DELETE)"},
			{Method: http.MethodGet, Path: routePrefix + "/models", Description: "List discovered Gemini Web models"},
			{Method: http.MethodGet, Path: routePrefix + "/logs", Description: "List recent Gemini-Web2API logs"},
		},
		Resources: []pluginapi.ResourceRoute{
			{
				Path:        "/accounts",
				Menu:        "Gemini Web Plus",
				Description: "Gemini Web Plus accounts, Camoufox/Chrome isolated login, Cookie import, 5h/7d quotas, proxy probe, MCP, and cooldown management",
			},
		},
	}, nil
}

func hasPathPrefix(path, prefix string) bool {
	if prefix == "" {
		return false
	}
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

func isPluginResourcePath(method, rawPath, resourceBasePath string) bool {
	if method != http.MethodGet && method != http.MethodHead {
		return false
	}
	path := normalizeRoutePrefix(rawPath)
	if path == "" {
		return true
	}
	if path == "/accounts" || path == "/webui" || path == "/" {
		return true
	}
	if hasPathPrefix(path, normalizeRoutePrefix(resourceBasePath)) {
		return true
	}
	if idx := strings.Index(path, "/resource/plugins/"+PluginID); idx >= 0 {
		rest := path[idx+len("/resource/plugins/"+PluginID):]
		return rest == "" || strings.HasPrefix(rest, "/")
	}
	return false
}

func normalizeManagementSubpath(rawPath, basePath string) string {
	path := normalizeRoutePrefix(rawPath)
	if path == "" {
		return "/"
	}
	pluginSuffix := "/" + PluginID
	if base := normalizeRoutePrefix(basePath); base != "" && hasPathPrefix(path, base+pluginSuffix) {
		rest := strings.TrimPrefix(path, base+pluginSuffix)
		if rest == "" {
			return "/"
		}
		return rest
	}
	if hasPathPrefix(path, defaultManagementBasePath+pluginSuffix) {
		rest := strings.TrimPrefix(path, defaultManagementBasePath+pluginSuffix)
		if rest == "" {
			return "/"
		}
		return rest
	}
	if hasPathPrefix(path, "/v8/management/plugin-routes"+pluginSuffix) {
		rest := strings.TrimPrefix(path, "/v8/management/plugin-routes"+pluginSuffix)
		if rest == "" {
			return "/"
		}
		return rest
	}
	if hasPathPrefix(path, "/v8/management"+pluginSuffix) {
		rest := strings.TrimPrefix(path, "/v8/management"+pluginSuffix)
		if rest == "" {
			return "/"
		}
		return rest
	}
	if idx := strings.Index(path, pluginSuffix+"/"); idx >= 0 {
		return path[idx+len(pluginSuffix):]
	}
	if hasPathPrefix(path, pluginSuffix) {
		rest := strings.TrimPrefix(path, pluginSuffix)
		if rest == "" {
			return "/"
		}
		return rest
	}
	return path
}

type adminAccountView struct {
	ID                  string                  `json:"id"`
	Email               string                  `json:"email"`
	State               string                  `json:"state"`
	Enabled             bool                    `json:"enabled"`
	Source              string                  `json:"source,omitempty"`
	Profile             string                  `json:"profile,omitempty"`
	FingerprintIsolated bool                    `json:"fingerprint_isolated,omitempty"`
	Proxy               string                  `json:"proxy,omitempty"`
	ProxySource         string                  `json:"proxy_source,omitempty"`
	BenefitTier         string                  `json:"benefit_tier,omitempty"`
	ContextWindow       int                     `json:"context_window,omitempty"`
	Models              []string                `json:"models"`
	Pending             int                     `json:"pending"`
	Message             string                  `json:"message,omitempty"`
	Usage               *gemini.UsageInfo       `json:"usage,omitempty"`
	AvoidedModels       []string                `json:"avoided_models,omitempty"`
	Cooldowns           []adminCooldownItemView `json:"cooldowns,omitempty"`
}

type adminCooldownItemView struct {
	AccountID    string    `json:"account_id"`
	AccountLabel string    `json:"account_label"`
	Channel      string    `json:"channel"`
	ModelID      string    `json:"model_id"`
	Scope        string    `json:"scope"`
	Until        time.Time `json:"until"`
	Reason       string    `json:"reason"`
}

func (p *Plugin) handleManagementHandle(raw []byte) (any, error) {
	var req rpcManagementRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}

	rawPath := strings.TrimSpace(req.Path)
	path := rawPath
	if idx := strings.IndexByte(rawPath, '?'); idx >= 0 {
		path = rawPath[:idx]
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}

	// Serve static Web Resource UI only
	if isPluginResourcePath(method, path, p.resourceBasePathValue()) {
		return pluginapi.ManagementResponse{
			StatusCode: http.StatusOK,
			Headers: http.Header{
				"Content-Type":  []string{"text/html; charset=utf-8"},
				"Cache-Control": []string{"no-store"},
			},
			Body: []byte(webUIDashboardHTML),
		}, nil
	}
	subpath := normalizeManagementSubpath(path, p.managementBasePath())

	// Allow runtime access even when serviceStopped is true without toggling serviceStopped
	// or auto-starting background account/guest workers while stopped.
	rt, err := p.ensureRuntime(true)
	if err != nil {
		return jsonManagementResponse(http.StatusInternalServerError, map[string]any{
			"error": err.Error(),
		}), nil
	}

	switch {
	case method == http.MethodGet && subpath == "/status":
		return p.buildStatusManagementResponse(rt), nil

	case method == http.MethodPost && subpath == "/service/start":
		p.serviceStopped.Store(false)
		guestEnabled := boolOrDefault(p.Config().GuestEnabled, true)
		go func() {
			rt.StartBackground(guestEnabled)
			if rt.Accounts != nil {
				rt.Accounts.Resume(guestEnabled)
			}
		}()
		if boolOrDefault(p.Config().SyncAuthFiles, true) {
			p.setHostAuthFilesDisabled(rt, false)
		}
		return p.buildStatusManagementResponse(rt), nil

	case method == http.MethodPost && subpath == "/service/stop":
		p.serviceStopped.Store(true)
		if rt.Accounts != nil {
			rt.Accounts.Pause()
		}
		if boolOrDefault(p.Config().SyncAuthFiles, true) {
			p.setHostAuthFilesDisabled(rt, true)
		}
		return p.buildStatusManagementResponse(rt), nil

	case method == http.MethodPost && subpath == "/guest/relaunch":
		rt.Accounts.RelaunchGuest()
		return p.buildStatusManagementResponse(rt), nil

	case method == http.MethodPost && subpath == "/guest/stop":
		rt.Accounts.StopGuest()
		return p.buildStatusManagementResponse(rt), nil

	case method == http.MethodGet && subpath == "/accounts":
		views, _ := p.buildAccountsAndCooldowns(rt)
		return jsonManagementResponse(http.StatusOK, map[string]any{"accounts": views}), nil

	case method == http.MethodPost && subpath == "/accounts/login-browser":
		if !p.chromeLogin.TryLock() {
			return jsonManagementResponse(http.StatusConflict, map[string]any{"error": "An isolated browser login window is already open; finish signing in or close it and try again"}), nil
		}
		defer p.chromeLogin.Unlock()
		var body struct {
			Proxy     string `json:"proxy"`
			AccountID string `json:"account_id"`
			Browser   string `json:"browser"`
		}
		if len(req.Body) > 0 {
			_ = json.Unmarshal(req.Body, &body)
		}
		proxy, _ := resolveSubmittedProxy(rt, body.AccountID, body.Proxy)
		if proxy == "" || isRedactedProxyString(proxy) {
			if realProxy, src, ok := rt.Pool.AccountProxy(body.AccountID); ok && realProxy != "" && src != "direct" {
				proxy = realProxy
			} else if _, st, rErr := rt.ReadAccountStorageState(body.AccountID); rErr == nil && st != nil && st.Metadata.Proxy != "" {
				proxy = st.Metadata.Proxy
			} else {
				proxy = p.AppConfig().ProxyURL
			}
		}
		res, err := chromeauth.RunIncognitoLogin(p.baseContext(), p.buildIsolatedLoginRequest(rt, proxy, body.AccountID, body.Browser))
		if err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		stateBytes, err := json.MarshalIndent(res.StorageState, "", "  ")
		if err != nil {
			return jsonManagementResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()}), nil
		}
		importedID, err := rt.Accounts.ImportState(stateBytes)
		if err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		p.serviceStopped.Store(false)
		if rt.Accounts != nil {
			rt.Accounts.Resume(boolOrDefault(p.Config().GuestEnabled, true))
		}
		_ = p.SyncAccountIDToHostAuth(req.HostCallbackID, importedID)
		return jsonManagementResponse(http.StatusCreated, map[string]any{
			"account": map[string]any{
				"id":    importedID,
				"email": res.Email,
			},
			"browser": map[string]any{
				"engine":              res.BrowserEngine,
				"binary":              res.BrowserBinary,
				"fallback_from":       res.FallbackFrom,
				"fallback_reason":     res.FallbackReason,
				"fingerprint_applied": res.FingerprintApplied,
				"fingerprint_reused":  res.FingerprintReused,
				"profile_reused":      res.ProfileReused,
			},
		}), nil

	case method == http.MethodPost && subpath == "/accounts/relogin":
		if !p.chromeLogin.TryLock() {
			return jsonManagementResponse(http.StatusConflict, map[string]any{"error": "An isolated browser login window is already open; finish signing in or close it and try again"}), nil
		}
		defer p.chromeLogin.Unlock()
		var body struct {
			AccountID string `json:"account_id"`
			Proxy     string `json:"proxy"`
			Browser   string `json:"browser"`
		}
		if len(req.Body) > 0 {
			_ = json.Unmarshal(req.Body, &body)
		}
		targetAccountID := strings.TrimSpace(body.AccountID)
		explicitProxy, unchanged := resolveSubmittedProxy(rt, targetAccountID, body.Proxy)
		if isRedactedProxyString(explicitProxy) {
			explicitProxy = ""
		}
		loginProxy := explicitProxy
		if loginProxy == "" && targetAccountID != "" {
			if realProxy, src, ok := rt.Pool.AccountProxy(targetAccountID); ok && realProxy != "" && src != "direct" {
				loginProxy = realProxy
			} else if _, existingState, readErr := rt.ReadAccountStorageState(targetAccountID); readErr == nil && existingState != nil {
				savedProxy := strings.TrimSpace(existingState.Metadata.Proxy)
				if !strings.EqualFold(savedProxy, "direct") {
					loginProxy = savedProxy
				}
			}
		}
		if loginProxy == "" {
			loginProxy = p.AppConfig().ProxyURL
		}
		if strings.EqualFold(loginProxy, "direct") {
			loginProxy = ""
		}
		res, err := chromeauth.RunIncognitoLogin(p.baseContext(), p.buildIsolatedLoginRequest(rt, loginProxy, targetAccountID, body.Browser))
		if err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		// Preserve existing account proxy/disabled metadata via auth.Inherit unless an explicit new proxy was provided.
		if explicitProxy == "" || unchanged {
			res.StorageState.Metadata.Proxy = ""
		} else {
			res.StorageState.Metadata.Proxy = explicitProxy
		}
		stateBytes, err := json.MarshalIndent(res.StorageState, "", "  ")
		if err != nil {
			return jsonManagementResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()}), nil
		}
		importedID, err := rt.Accounts.ImportState(stateBytes)
		if err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		_ = rt.Pool.ClearCooldown(importedID, "")
		p.notifyHostCooldownReset(req.HostCallbackID, "", importedID, "")
		p.serviceStopped.Store(false)
		if rt.Accounts != nil {
			rt.Accounts.Resume(boolOrDefault(p.Config().GuestEnabled, true))
		}
		_ = p.SyncAccountIDToHostAuth(req.HostCallbackID, importedID)
		return jsonManagementResponse(http.StatusOK, map[string]any{
			"account": map[string]any{
				"id":    importedID,
				"email": res.Email,
			},
			"browser": map[string]any{
				"engine":              res.BrowserEngine,
				"binary":              res.BrowserBinary,
				"fallback_from":       res.FallbackFrom,
				"fallback_reason":     res.FallbackReason,
				"fingerprint_applied": res.FingerprintApplied,
				"fingerprint_reused":  res.FingerprintReused,
				"profile_reused":      res.ProfileReused,
			},
		}), nil

	case method == http.MethodPost && subpath == "/accounts":
		var body struct {
			Label        string             `json:"label"`
			Email        string             `json:"email"`
			ID           string             `json:"id"`
			AuthUser     int                `json:"auth_user"`
			Proxy        string             `json:"proxy"`
			Cookies      string             `json:"cookies"`
			StorageState *auth.StorageState `json:"storage_state"`
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "invalid JSON body: " + err.Error()}), nil
		}
		accID := strings.TrimSpace(body.ID)
		if accID == "" {
			accID = strings.TrimSpace(body.Label)
		}
		if accID == "" {
			accID = strings.TrimSpace(body.Email)
		}

		var importedID string
		var err error
		if body.StorageState != nil && len(body.StorageState.Cookies) > 0 {
			st := *body.StorageState
			if st.Metadata.ID == "" {
				st.Metadata.ID = accID
			}
			if st.Metadata.Proxy == "" && strings.TrimSpace(body.Proxy) != "" {
				st.Metadata.Proxy = strings.TrimSpace(body.Proxy)
			}
			rawState, _ := json.MarshalIndent(st, "", "  ")
			importedID, err = rt.Accounts.ImportState(rawState)
		} else if strings.TrimSpace(body.Cookies) != "" {
			importedID, err = rt.Accounts.ImportCookie(p.baseContext(), body.Cookies, accID, strings.TrimSpace(body.Proxy), body.AuthUser)
		} else {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "cookies or storage_state is required"}), nil
		}
		if err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		_ = rt.Pool.ClearCooldown(importedID, "")
		p.notifyHostCooldownReset(req.HostCallbackID, "", importedID, "")
		p.serviceStopped.Store(false)
		if rt.Accounts != nil {
			rt.Accounts.Resume(boolOrDefault(p.Config().GuestEnabled, true))
		}
		_ = p.SyncAccountIDToHostAuth(req.HostCallbackID, importedID)
		return jsonManagementResponse(http.StatusCreated, map[string]any{
			"account": map[string]any{"id": importedID},
		}), nil

	case method == http.MethodPost && subpath == "/accounts/refresh":
		var body struct {
			AccountID string `json:"account_id"`
		}
		_ = json.Unmarshal(req.Body, &body)
		accID := strings.TrimSpace(body.AccountID)
		if accID == "" {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "account_id is required"}), nil
		}
		if err := rt.Accounts.Verify(accID); err != nil {
			return jsonManagementResponse(http.StatusBadGateway, map[string]any{"error": err.Error()}), nil
		}
		_ = p.SyncAccountIDToHostAuth(req.HostCallbackID, accID)
		models := p.collectCatalogModelsForAccount(accID)
		return jsonManagementResponse(http.StatusOK, map[string]any{"models_count": len(models), "models": models}), nil

	case method == http.MethodPost && subpath == "/accounts/update":
		var body struct {
			AccountID string  `json:"account_id"`
			Enabled   *bool   `json:"enabled"`
			Proxy     *string `json:"proxy"`
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		accID := strings.TrimSpace(body.AccountID)
		if accID == "" {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "account_id is required"}), nil
		}
		if body.Proxy != nil {
			resolvedProxy, unchanged := resolveSubmittedProxy(rt, accID, *body.Proxy)
			if !unchanged {
				if isRedactedProxyString(resolvedProxy) {
					return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "Detected redacted proxy password (xxxxx); enter the complete proxy password or leave blank to use the proxy pool"}), nil
				}
				if err := rt.Accounts.SetProxy(accID, resolvedProxy); err != nil {
					return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
				}
			}
		}
		if body.Enabled != nil {
			if err := rt.Accounts.SetEnabled(accID, *body.Enabled); err != nil {
				return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
			}
		}
		_ = p.SyncAccountIDToHostAuth(req.HostCallbackID, accID)
		return jsonManagementResponse(http.StatusOK, map[string]any{"account": map[string]any{"id": accID}}), nil

	case method == http.MethodPost && subpath == "/accounts/delete":
		var body struct {
			AccountID string `json:"account_id"`
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		accID := strings.TrimSpace(body.AccountID)
		if err := rt.Accounts.Remove(accID); err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
		}
		p.RemoveAccountFromHostAuth(accID)
		return jsonManagementResponse(http.StatusOK, map[string]any{"deleted": accID}), nil

	case method == http.MethodPost && subpath == "/accounts/sync-auth":
		poolStatus := rt.Pool.Status()
		synced := 0
		var syncErrors []string
		for _, acc := range poolStatus.Accounts {
			if err := p.SyncAccountIDToHostAuth(req.HostCallbackID, acc.AccountID); err != nil {
				syncErrors = append(syncErrors, fmt.Sprintf("%s: %v", acc.AccountID, err))
			} else {
				synced++
			}
		}
		return jsonManagementResponse(http.StatusOK, map[string]any{
			"synced": synced,
			"errors": syncErrors,
		}), nil

	case method == http.MethodPost && subpath == "/cooldowns/clear":
		var body struct {
			AccountID string `json:"account_id"`
			Scope     string `json:"scope"`
		}
		_ = json.Unmarshal(req.Body, &body)
		accountID := strings.TrimSpace(body.AccountID)
		scope := strings.TrimSpace(body.Scope)
		if accountID == "" {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "Please specify the account ID (account_id) whose cooldown should be cleared"}), nil
		}
		if scope == "*" {
			scope = ""
		}
		if scope != "" {
			if err := rt.Pool.ClearCooldown(accountID, scope); err != nil {
				return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": err.Error()}), nil
			}
		} else {
			_ = rt.Pool.ClearCooldown(accountID, "")
			if st := findPoolAccountStatus(rt, accountID); st != nil {
				for _, mc := range st.ModelCooldowns {
					_ = rt.Pool.ClearCooldown(accountID, mc.Model)
				}
			}
		}
		p.notifyHostCooldownReset(req.HostCallbackID, "", accountID, scope)
		return jsonManagementResponse(http.StatusOK, map[string]any{"cleared": true, "account_id": accountID}), nil

	case method == http.MethodPost && subpath == "/accounts/usage-refresh":
		refreshCtx, cancel := context.WithTimeout(p.ctx, 15*time.Second)
		defer cancel()
		usage := rt.Pool.Usage(refreshCtx, true)
		return jsonManagementResponse(http.StatusOK, map[string]any{
			"usage": usage,
		}), nil

	case method == http.MethodPost && subpath == "/proxies/probe":
		var body struct {
			AccountID string `json:"account_id"`
			Proxy     string `json:"proxy"`
		}
		if len(req.Body) > 0 {
			_ = json.Unmarshal(req.Body, &body)
		}
		probeTarget := strings.TrimSpace(body.Proxy)
		if strings.Contains(probeTarget, "*****") {
			probeTarget = ""
		}
		accID := strings.TrimSpace(body.AccountID)
		if probeTarget == "" && accID != "" {
			if _, existingState, readErr := rt.ReadAccountStorageState(accID); readErr == nil && existingState != nil {
				probeTarget = strings.TrimSpace(existingState.Metadata.Proxy)
			}
			if probeTarget == "" {
				if st := findPoolAccountStatus(rt, accID); st != nil && st.FixedProxy != "" {
					probeTarget = strings.TrimSpace(st.FixedProxy)
				}
			}
		}
		if probeTarget == "" {
			probeTarget = strings.TrimSpace(p.appCfg.ProxyURL)
			if idx := strings.IndexByte(probeTarget, ','); idx >= 0 {
				probeTarget = strings.TrimSpace(probeTarget[:idx])
			}
		}
		if strings.EqualFold(probeTarget, "direct") {
			probeTarget = ""
		}
		probeCtx, cancel := context.WithTimeout(p.ctx, 15*time.Second)
		defer cancel()
		latency, exitIP, err := gemini.ProbeProxyWithIP(probeCtx, probeTarget)
		displayProxy := redactProxyURLString(probeTarget)
		if displayProxy == "" {
			displayProxy = "direct"
		}
		if err != nil {
			return jsonManagementResponse(http.StatusOK, map[string]any{
				"ok":      false,
				"proxy":   displayProxy,
				"captcha": errors.Is(err, gemini.ErrCaptcha),
				"error":   err.Error(),
			}), nil
		}
		return jsonManagementResponse(http.StatusOK, map[string]any{
			"ok":         true,
			"proxy":      displayProxy,
			"latency_ms": latency.Milliseconds(),
			"exit_ip":    exitIP,
			"captcha":    false,
		}), nil

	case method == http.MethodGet && subpath == "/stats":
		return p.buildStatsManagementResponse(rt), nil

	case method == http.MethodGet && subpath == "/request-detail":
		reqID := ""
		if parsed, err := url.Parse(rawPath); err == nil {
			reqID = strings.TrimSpace(parsed.Query().Get("id"))
		}
		if reqID == "" {
			if vals := req.Query["id"]; len(vals) > 0 {
				reqID = strings.TrimSpace(vals[0])
			}
		}
		return p.buildRequestDetailResponse(rt, reqID), nil

	case method == http.MethodGet && subpath == "/request-download":
		reqID, part := "", "response"
		if parsed, err := url.Parse(rawPath); err == nil {
			reqID = strings.TrimSpace(parsed.Query().Get("id"))
			if v := strings.TrimSpace(parsed.Query().Get("part")); v != "" {
				part = v
			}
		}
		if reqID == "" {
			if vals := req.Query["id"]; len(vals) > 0 {
				reqID = strings.TrimSpace(vals[0])
			}
		}
		if vals := req.Query["part"]; len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			part = strings.TrimSpace(vals[0])
		}
		return p.buildRequestDownloadResponse(rt, reqID, part), nil

	case subpath == "/mcp":
		if p.serviceStopped.Load() {
			return jsonManagementResponse(http.StatusServiceUnavailable, map[string]any{
				"jsonrpc": "2.0",
				"error":   map[string]any{"code": -32000, "message": "gemini-web2api-plus service is stopped"},
			}), nil
		}
		mcpReq, err := http.NewRequestWithContext(p.baseContext(), method, "http://gemini-web2api-plus.local/mcp", bytes.NewReader(req.Body))
		if err != nil {
			return jsonManagementResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()}), nil
		}
		mcpReq.RemoteAddr = "127.0.0.1:0"
		for k, vals := range req.Headers {
			for _, v := range vals {
				mcpReq.Header.Add(k, v)
			}
		}
		if mcpReq.Header.Get("Content-Type") == "" && len(req.Body) > 0 {
			mcpReq.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		rt.Handler.ServeHTTP(rec, mcpReq)
		respHeaders := make(http.Header, len(rec.Header()))
		for k, vals := range rec.Header() {
			respHeaders[k] = append([]string(nil), vals...)
		}
		return pluginapi.ManagementResponse{
			StatusCode: rec.Code,
			Headers:    respHeaders,
			Body:       rec.Body.Bytes(),
		}, nil

	case method == http.MethodGet && subpath == "/models":
		models := p.collectCatalogModelsForAccount("")
		return jsonManagementResponse(http.StatusOK, map[string]any{"models": models}), nil

	case method == http.MethodGet && subpath == "/logs":
		logs, _, cancel := logging.Subscribe(500)
		cancel()
		return jsonManagementResponse(http.StatusOK, map[string]any{"logs": logs}), nil
	default:
		return jsonManagementResponse(http.StatusNotFound, map[string]any{
			"error": fmt.Sprintf("route %s %s not found", method, path),
		}), nil
	}
}

func redactProxyURLString(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User == nil {
		return trimmed
	}
	return parsed.Redacted()
}

// resolveSubmittedProxy recognizes redacted proxy strings echoed by the UI so masked passwords (xxxxx)
// do not overwrite existing fixed proxies or pool bindings.
func resolveSubmittedProxy(rt *app.PluginRuntime, accountID string, submitted string) (proxy string, unchanged bool) {
	trimmed := strings.TrimSpace(submitted)
	if trimmed == "" || rt == nil || strings.TrimSpace(accountID) == "" {
		return trimmed, false
	}
	if _, st, err := rt.ReadAccountStorageState(accountID); err == nil && st != nil && st.Metadata.Proxy != "" {
		if trimmed == st.Metadata.Proxy || trimmed == redactProxyURLString(st.Metadata.Proxy) {
			return st.Metadata.Proxy, true
		}
	}
	if realProxy, src, ok := rt.Pool.AccountProxy(accountID); ok && realProxy != "" && src != "direct" {
		if trimmed == redactProxyURLString(realProxy) {
			return realProxy, true
		}
	}
	return trimmed, false
}

func (p *Plugin) buildAccountsAndCooldowns(rt *app.PluginRuntime) ([]adminAccountView, []adminCooldownItemView) {
	poolStatus := rt.Pool.Status()
	views := make([]adminAccountView, 0, len(poolStatus.Accounts))
	var allCooldowns []adminCooldownItemView

	for _, acc := range poolStatus.Accounts {
		email := acc.AccountID
		if client := rt.Pool.Client(acc.AccountID); client != nil && client.Email() != "" {
			email = client.Email()
		}
		var accCooldowns []adminCooldownItemView
		if acc.CooldownUntil != nil && !acc.CooldownUntil.IsZero() {
			cd := adminCooldownItemView{
				AccountID:    acc.AccountID,
				AccountLabel: email,
				Channel:      "all",
				ModelID:      "*",
				Scope:        "*",
				Until:        *acc.CooldownUntil,
				Reason:       acc.CooldownReason,
			}
			accCooldowns = append(accCooldowns, cd)
			allCooldowns = append(allCooldowns, cd)
		}
		for _, mc := range acc.ModelCooldowns {
			cd := adminCooldownItemView{
				AccountID:    acc.AccountID,
				AccountLabel: email,
				Channel:      "web",
				ModelID:      mc.Model,
				Scope:        mc.Model,
				Until:        mc.Until,
				Reason:       mc.Reason,
			}
			accCooldowns = append(accCooldowns, cd)
			allCooldowns = append(allCooldowns, cd)
		}
		tier := formatTierDisplay(acc.Tier)
		if tier == "" {
			tier = "Free"
		}
		fpIsolated := strings.EqualFold(acc.Source, chromeauth.BrowserSourceCamoufox)
		if !fpIsolated && rt != nil && rt.AuthDir != "" {
			if _, statErr := os.Stat(filepath.Join(rt.AuthDir, acc.AccountID, chromeauth.CamoufoxFingerprintFileName)); statErr == nil {
				fpIsolated = true
			}
		}
		views = append(views, adminAccountView{
			ID:                  acc.AccountID,
			Email:               email,
			State:               acc.State,
			Enabled:             acc.Enabled,
			Source:              acc.Source,
			Profile:             acc.Profile,
			FingerprintIsolated: fpIsolated,
			Proxy:               redactProxyURLString(acc.Proxy),
			ProxySource:   acc.ProxySource,
			BenefitTier:   tier,
			ContextWindow: acc.ContextWindow,
			Models:        acc.Models,
			Pending:       acc.Pending,
			Message:       acc.LastError,
			Usage:         acc.Usage,
			AvoidedModels: acc.AvoidedModels,
			Cooldowns:     accCooldowns,
		})
	}
	return views, allCooldowns
}

func (p *Plugin) buildStatusManagementResponse(rt *app.PluginRuntime) pluginapi.ManagementResponse {
	poolStatus := rt.Pool.Status()
	accounts, cooldowns := p.buildAccountsAndCooldowns(rt)
	models := p.collectCatalogModelsForAccount("")
	browserStatus := p.detectLoginBrowser("")
	isStopped := p.serviceStopped.Load()
	stateStr := "RUNNING"
	if isStopped {
		stateStr = "STOPPED"
	}
	guestState := "disabled"
	busyCount := 0
	for _, acc := range poolStatus.Accounts {
		if acc.Pending > 0 {
			busyCount++
		}
	}
	if poolStatus.Guest != nil {
		guestState = poolStatus.Guest.State
	}

	var reqSummary *requestdb.UsageStats
	if rt.Store != nil {
		now := time.Now()
		statsCtx, cancel := context.WithTimeout(p.baseContext(), 2*time.Second)
		if report, err := rt.Store.Usage(statsCtx, requestdb.UsageQuery{
			From:     now.Add(-24 * time.Hour),
			To:       now,
			Bucket:   time.Hour,
			Location: time.Local,
		}); err == nil {
			totals := report.Totals
			reqSummary = &totals
		}
		cancel()
	}

	mcpEndpoint, mcpListening, mcpErr := p.mcpSrv.Status()
	pluginCfg := p.Config()
	appCfg := p.AppConfig()
	var residentStatus any
	if rt != nil && rt.Accounts != nil {
		residentStatus = rt.Accounts.ResidentStatus()
	}

	return jsonManagementResponse(http.StatusOK, map[string]any{
		"status": map[string]any{
			"state":                    stateStr,
			"running":                  !isStopped,
			"ready":                    poolStatus.Ready() && !isStopped,
			"guest_state":              guestState,
			"routing_strategy":         appCfg.RoutingStrategy,
			"client_profile":           appCfg.ClientProfile,
			"resident_worker":          appCfg.ResidentWorker,
			"warm_workers":             appCfg.WarmWorkers,
			"max_active_workers":       appCfg.MaxActiveWorkers,
			"warm_startup_concurrency": appCfg.WarmStartupConcurrency,
			"waa_shards":               appCfg.WAAShards,
			"resident_browser":         appCfg.ResidentBrowser,
			"mcp_endpoint":             mcpEndpoint,
			"mcp_listening":            mcpListening,
			"mcp_error":                mcpErr,
			"accounts": map[string]any{
				"total":         poolStatus.Total,
				"ready":         poolStatus.Available,
				"busy":          busyCount,
				"cooldown":      poolStatus.CoolingDown,
				"initializing":  poolStatus.Initializing,
				"auth_required": poolStatus.AuthRequired,
				"unavailable":   poolStatus.Unavailable,
				"disabled":      poolStatus.Disabled,
			},
			"resident": residentStatus,
		},
		"resident": residentStatus,
		"accounts":           accounts,
		"guest":              poolStatus.Guest,
		"cooldowns":          cooldowns,
		"request_stats":      reqSummary,
		"active_requests":    logging.ActiveRequests(),
		"models_count":       len(models),
		"data_dir":           pluginCfg.DataDir,
		"accounts_dir":       pluginCfg.AccountsDir,
		"camoufox_available": browserStatus.CamoufoxAvailable,
		"camoufox_binary":    browserStatus.CamoufoxBinary,
		"camoufox_version":   browserStatus.CamoufoxVersion,
		"chrome_available":   browserStatus.ChromeAvailable,
		"chrome_binary":      browserStatus.ChromeBinary,
		"browser":            browserStatus,
	})
}

func (p *Plugin) buildStatsManagementResponse(rt *app.PluginRuntime) pluginapi.ManagementResponse {
	if rt == nil || rt.Store == nil {
		return jsonManagementResponse(http.StatusOK, map[string]any{
			"window_hours": 24,
			"totals":       requestdb.UsageStats{},
			"recent":       requestdb.UsageRecent{Minutes: 5},
			"records":      []requestdb.UsageRecord{},
		})
	}
	now := time.Now()
	from := now.Add(-24 * time.Hour)
	ctx, cancel := context.WithTimeout(p.ctx, 3*time.Second)
	defer cancel()

	report, err := rt.Store.Usage(ctx, requestdb.UsageQuery{
		From:     from,
		To:       now,
		Bucket:   time.Hour,
		Location: time.Local,
	})
	if err != nil {
		return jsonManagementResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
	page, err := rt.Store.Records(ctx, requestdb.UsageRecordQuery{
		From:  from,
		To:    now,
		Limit: 25,
	})
	if err != nil {
		return jsonManagementResponse(http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
	return jsonManagementResponse(http.StatusOK, map[string]any{
		"window_hours": 24,
		"totals":       report.Totals,
		"recent":       report.Recent,
		"records":      page.Items,
		"body_capture": rt.Store.BodyCapture(),
	})
}

func (p *Plugin) buildRequestDetailResponse(rt *app.PluginRuntime, reqID string) pluginapi.ManagementResponse {
	if reqID == "" {
		return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "missing request id"})
	}
	result := map[string]any{
		"id":                   reqID,
		"body_capture_enabled": false,
		"logs":                 []logging.Event{},
	}
	if rt != nil && rt.Store != nil {
		result["body_capture_enabled"] = rt.Store.BodyCapture()
		ctx, cancel := context.WithTimeout(p.ctx, 3*time.Second)
		defer cancel()
		if body, err := rt.Store.RequestBody(ctx, reqID); err == nil {
			result["body"] = body
		} else {
			result["body_error"] = err.Error()
		}
		if page, err := rt.Store.Logs(ctx, requestdb.LogQuery{
			RequestID: reqID,
			Limit:     100,
		}); err == nil && len(page.Items) > 0 {
			events := make([]logging.Event, 0, len(page.Items))
			for _, item := range page.Items {
				events = append(events, item.Event)
			}
			result["logs"] = events
		}
	}
	liveLogs, _, cancel := logging.Subscribe(500)
	cancel()
	var matchedLive []logging.Event
	for _, ev := range liveLogs {
		if ev.Request != nil && ev.Request.ID == reqID {
			matchedLive = append(matchedLive, ev)
		}
	}
	if len(matchedLive) > 0 {
		result["live_logs"] = matchedLive
	}
	return jsonManagementResponse(http.StatusOK, result)
}

func (p *Plugin) buildRequestDownloadResponse(rt *app.PluginRuntime, reqID, part string) pluginapi.ManagementResponse {
	if reqID == "" {
		return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "missing request id"})
	}
	part = strings.ToLower(strings.TrimSpace(part))
	switch part {
	case "request", "response", "logs":
	default:
		return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "invalid part (use request, response, or logs)"})
	}

	var content string
	if rt != nil && rt.Store != nil {
		ctx, cancel := context.WithTimeout(p.ctx, 5*time.Second)
		defer cancel()
		if part == "logs" {
			var b strings.Builder
			if page, err := rt.Store.Logs(ctx, requestdb.LogQuery{
				RequestID: reqID,
				Limit:     200,
			}); err == nil {
				for _, item := range page.Items {
					ev := item.Event
					fmt.Fprintf(&b, "%s %s %s\n", ev.Time.Format(time.RFC3339), ev.Level, ev.Event)
				}
			}
			liveLogs, _, cancelLive := logging.Subscribe(500)
			cancelLive()
			for _, ev := range liveLogs {
				if ev.Request != nil && ev.Request.ID == reqID {
					fmt.Fprintf(&b, "%s %s %s\n", ev.Time.Format(time.RFC3339), ev.Level, ev.Event)
				}
			}
			content = b.String()
		} else {
			if body, err := rt.Store.RequestBody(ctx, reqID); err == nil {
				if part == "request" {
					content = body.Request
				} else {
					content = body.Response
				}
			}
		}
	}
	if content == "" {
		return pluginapi.ManagementResponse{
			StatusCode: http.StatusNotFound,
			Headers: http.Header{
				"Content-Type": []string{"text/plain; charset=utf-8"},
			},
			Body: []byte("No captured " + part + " body found for request " + reqID + "\n"),
		}
	}

	safeID := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, reqID)
	filename := safeID + "-" + part + ".txt"
	return pluginapi.ManagementResponse{
		StatusCode: http.StatusOK,
		Headers: http.Header{
			"Content-Type":        []string{"text/plain; charset=utf-8"},
			"Content-Disposition": []string{fmt.Sprintf(`attachment; filename="%s"`, filename)},
			"Cache-Control":       []string{"no-store"},
		},
		Body: []byte(content),
	}
}

func jsonManagementResponse(status int, payload any) pluginapi.ManagementResponse {
	raw, _ := json.Marshal(payload)
	return pluginapi.ManagementResponse{
		StatusCode: status,
		Headers: http.Header{
			"Content-Type": []string{"application/json; charset=utf-8"},
		},
		Body: raw,
	}
}
