// Package mcp exposes web search, image, music, video, and Deep Research tools over MCP Streamable HTTP at /mcp, translating tool calls into in-process requests to the public API.
package mcp

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/gin-gonic/gin"
)

// protocolVersions lists supported MCP protocol versions, newest first.
var protocolVersions = []string{"2025-06-18", "2025-03-26", "2024-11-05"}

// bodyLimit is the maximum byte size of a single JSON-RPC request body.
const bodyLimit = 64 << 20

// request is a JSON-RPC 2.0 request or notification.
type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// response is a JSON-RPC 2.0 response.
type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// rpcError is a JSON-RPC error object.
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// server handles MCP requests, dispatching tool calls to the public API via api.
type server struct {
	api     http.Handler
	pool    *balancer.AccountPool
	version string
}

// Handler returns the /mcp handler: POST accepts single or batch JSON-RPC messages and replies with application/json (or 202 when only notifications/responses are sent); GET and DELETE return 405 (no server-push streams or sessions).
func Handler(api http.Handler, pool *balancer.AccountPool, version string) gin.HandlerFunc {
	s := &server{api: api, pool: pool, version: version}
	return func(c *gin.Context) {
		if c.Request.Method != http.MethodPost {
			c.Header("Allow", http.MethodPost)
			c.Status(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(c.Request.Body, bodyLimit))
		if err != nil {
			c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: err.Error()}})
			return
		}
		body = bytes.TrimSpace(body)
		if len(body) > 0 && body[0] == '[' {
			var batch []request
			if err := json.Unmarshal(body, &batch); err != nil || len(batch) == 0 {
				c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "invalid JSON-RPC batch"}})
				return
			}
			var replies []response
			for index := range batch {
				if reply := s.dispatch(c, &batch[index]); reply != nil {
					replies = append(replies, *reply)
				}
			}
			if len(replies) == 0 {
				c.Status(http.StatusAccepted)
				return
			}
			c.JSON(http.StatusOK, replies)
			return
		}
		var message request
		if err := json.Unmarshal(body, &message); err != nil {
			c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "invalid JSON-RPC message"}})
			return
		}
		reply := s.dispatch(c, &message)
		if reply == nil {
			c.Status(http.StatusAccepted)
			return
		}
		c.JSON(http.StatusOK, reply)
	}
}

// dispatch processes a single message, returning nil for notifications and client responses.
func (s *server) dispatch(c *gin.Context, message *request) *response {
	if len(message.ID) == 0 || message.Method == "" {
		return nil
	}
	reply := &response{JSONRPC: "2.0", ID: message.ID}
	switch message.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(message.Params, &params)
		version := protocolVersions[0]
		if slices.Contains(protocolVersions, params.ProtocolVersion) {
			version = params.ProtocolVersion
		}
		reply.Result = gin.H{
			"protocolVersion": version,
			"capabilities":    gin.H{"tools": gin.H{"listChanged": false}},
			"serverInfo":      gin.H{"name": "gemini-web2api", "title": "Gemini-Web2API", "version": s.version},
		}
	case "ping":
		reply.Result = gin.H{}
	case "tools/list":
		reply.Result = gin.H{"tools": s.tools()}
	case "tools/call":
		var params struct {
			Name      string                     `json:"name"`
			Arguments map[string]json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(message.Params, &params); err != nil {
			reply.Error = &rpcError{Code: -32602, Message: "invalid tools/call params: " + err.Error()}
			break
		}
		tool, ok := toolByName(params.Name)
		if !ok {
			reply.Error = &rpcError{Code: -32602, Message: "unknown tool: " + params.Name}
			break
		}
		reply.Result = tool.call(s, c, arguments(params.Arguments))
	default:
		reply.Error = &rpcError{Code: -32601, Message: "method not found: " + message.Method}
	}
	return reply
}
