// Package mcp serves web search, image, music, video, and Deep Research tools over MCP Streamable HTTP at /mcp, dispatching tool calls in-process to the public API.
package mcp

import (
	"encoding/json"
	"net/http"
	"slices"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/jsonrpc"
	"github.com/gin-gonic/gin"
)

// protocolVersions lists supported MCP protocol versions, newest first.
var protocolVersions = []string{"2025-06-18", "2025-03-26", "2024-11-05"}

type request = jsonrpc.Request
type response = jsonrpc.Response
type rpcError = jsonrpc.Error

// server handles MCP requests, invoking the service's public API via api.
type server struct {
	api     http.Handler
	pool    *balancer.AccountPool
	version string
}

// Handler returns the /mcp handler: POST accepts single or batched JSON-RPC messages and replies with application/json (or text/event-stream for Deep Research calls carrying a progressToken), returning 202 for notification/response-only payloads and 405 for GET/DELETE (no standalone server push stream or session).
func Handler(api http.Handler, pool *balancer.AccountPool, version string) gin.HandlerFunc {
	s := &server{api: api, pool: pool, version: version}
	return func(c *gin.Context) {
		if c.Request.Method != http.MethodPost {
			c.Header("Allow", http.MethodPost)
			c.Status(http.StatusMethodNotAllowed)
			return
		}
		messages, isBatch, decErr := jsonrpc.DecodeBody(c.Request.Body)
		if decErr != nil {
			c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", Error: decErr})
			return
		}
		if isBatch {
			var replies []response
			for index := range messages {
				if reply := s.dispatch(c, &messages[index]); reply != nil {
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
		message := messages[0]
		if s.streamResearch(c, &message) {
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

// dispatch handles one message, returning nil for notifications and client-sent responses.
func (s *server) dispatch(c *gin.Context, message *request) *response {
	if message.IsNotification() {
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
			"serverInfo":      gin.H{"name": "gemini-web2api-plus", "title": "Gemini-Web2API Plus", "version": s.version},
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
