package mcp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/gin-gonic/gin"
)

// mcpRouter registers /mcp with api serving tool calls.
func mcpRouter(api http.Handler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	handler := Handler(api, balancer.NewAccountPool(time.Minute, time.Minute), "test")
	router.POST("/mcp", handler)
	router.GET("/mcp", handler)
	router.DELETE("/mcp", handler)
	return router
}

// mcpPost sends a /mcp request and returns the response and decoded JSON body.
func mcpPost(t *testing.T, router http.Handler, method string, body string) (*httptest.ResponseRecorder, any) {
	t.Helper()
	request := httptest.NewRequest(method, "/mcp", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	request.Header.Set("Authorization", "Bearer key")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	var decoded any
	if response.Body.Len() > 0 {
		if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("%s %s: %v", method, response.Body.String(), err)
		}
	}
	return response, decoded
}

// rpcErrorCode returns the JSON-RPC error code, or 0 if no error is present.
func rpcErrorCode(reply any) float64 {
	object, _ := reply.(map[string]any)
	failure, _ := object["error"].(map[string]any)
	code, _ := failure["code"].(float64)
	return code
}

// TestMCPInitialize verifies initialize negotiates protocol versions per the MCP lifecycle spec: supported versions are echoed, unsupported versions fall back to the server's latest version, tools capability and serverInfo are declared, and the response uses the same id and application/json.
func TestMCPInitialize(t *testing.T) {
	router := mcpRouter(http.NotFoundHandler())
	for requested, want := range map[string]string{"2025-06-18": "2025-06-18", "2025-03-26": "2025-03-26", "2024-11-05": "2024-11-05", "2099-01-01": "2025-06-18"} {
		response, reply := mcpPost(t, router, http.MethodPost, `{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":"`+requested+`","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
		object := reply.(map[string]any)
		result, _ := object["result"].(map[string]any)
		capabilities, _ := result["capabilities"].(map[string]any)
		info, _ := result["serverInfo"].(map[string]any)
		if response.Code != http.StatusOK || !strings.HasPrefix(response.Header().Get("Content-Type"), "application/json") || object["jsonrpc"] != "2.0" || object["id"] != "init" ||
			result["protocolVersion"] != want || capabilities["tools"] == nil || info["name"] == nil || info["version"] == nil {
			t.Fatalf("initialize %s = %d %v", requested, response.Code, reply)
		}
	}
}

// TestMCPStreamableHTTP verifies Streamable HTTP transport: notifications/client responses return empty 202, GET and DELETE return 405 with Allow when SSE/sessions are unsupported, and 2025-03-26 batches reply to requests only.
func TestMCPStreamableHTTP(t *testing.T) {
	router := mcpRouter(http.NotFoundHandler())
	for _, body := range []string{
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":7,"result":{}}`,
		`[{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"x"}}]`,
	} {
		if response, _ := mcpPost(t, router, http.MethodPost, body); response.Code != http.StatusAccepted || response.Body.Len() != 0 {
			t.Fatalf("%s = %d %q", body, response.Code, response.Body.String())
		}
	}
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		if response, _ := mcpPost(t, router, method, ""); response.Code != http.StatusMethodNotAllowed || !strings.Contains(response.Header().Get("Allow"), http.MethodPost) {
			t.Fatalf("%s = %d Allow %q", method, response.Code, response.Header().Get("Allow"))
		}
	}
	response, reply := mcpPost(t, router, http.MethodPost, `[{"jsonrpc":"2.0","id":"a","method":"ping"},{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"x"}},{"jsonrpc":"2.0","id":"b","method":"ping"}]`)
	batch, _ := reply.([]any)
	if response.Code != http.StatusOK || len(batch) != 2 {
		t.Fatalf("batch = %d %v", response.Code, reply)
	}
	for index, id := range []string{"a", "b"} {
		if item := batch[index].(map[string]any); item["id"] != id || item["result"] == nil {
			t.Fatalf("batch item %d = %v", index, item)
		}
	}
}

// TestMCPErrors verifies JSON-RPC and MCP spec error codes: -32700 for parse error, -32601 for unknown method, -32602 for unknown tool or invalid tools/call params.
func TestMCPErrors(t *testing.T) {
	router := mcpRouter(http.NotFoundHandler())
	for body, want := range map[string]float64{
		`{"jsonrpc":`: -32700,
		`{"jsonrpc":"2.0","id":1,"method":"resources/list"}`:                                     -32601,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nope","arguments":{}}}`: -32602,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":"x"}`:                            -32602,
	} {
		if _, reply := mcpPost(t, router, http.MethodPost, body); rpcErrorCode(reply) != want {
			t.Fatalf("%s = %v", body, reply)
		}
	}
}

// TestMCPToolsList verifies tools/list exposes each tool's name, description, and object inputSchema with all required params in properties, matching the seven tools listed in README.
func TestMCPToolsList(t *testing.T) {
	_, reply := mcpPost(t, mcpRouter(http.NotFoundHandler()), http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	tools := reply.(map[string]any)["result"].(map[string]any)["tools"].([]any)
	var names []string
	for _, item := range tools {
		tool := item.(map[string]any)
		schema, _ := tool["inputSchema"].(map[string]any)
		properties, _ := schema["properties"].(map[string]any)
		if schema["type"] != "object" || tool["description"] == "" {
			t.Fatalf("tool definition = %v", tool)
		}
		required, _ := schema["required"].([]any)
		for _, name := range required {
			if properties[name.(string)] == nil {
				t.Fatalf("required param %v of %s missing from properties", name, tool["name"])
			}
		}
		names = append(names, tool["name"].(string))
	}
	if strings.Join(names, ",") != "web_search,generate_image,generate_music,create_video_task,get_video_status,start_deep_research,get_deep_research" {
		t.Fatalf("tools = %v", names)
	}
}

func TestMCPRejectsLocalModelWithThinkingSuffix(t *testing.T) {
	s := &server{pool: balancer.NewAccountPool(time.Minute, time.Minute)}
	for _, model := range []string{
		"gemini-helium-local",
		"gemini-helium-local(high)",
		"gemini-helium-local@think=high",
		"gemini-helium-local(2048)",
	} {
		raw, _ := json.Marshal(model)
		if _, err := s.model(arguments{"model": raw}, 0); err == nil {
			t.Fatalf("expected local model %q to be rejected by built-in MCP tool", model)
		}
	}
}
