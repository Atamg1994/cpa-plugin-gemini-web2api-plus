package mcp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// researchProgressInterval is the polling and progress-notification interval for Deep Research calls carrying a progressToken.
var researchProgressInterval = 10 * time.Second

// notification represents a JSON-RPC 2.0 notification.
type notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// streamResearch handles start_deep_research and get_deep_research calls carrying _meta.progressToken, replying with text/event-stream, emitting notifications/progress every researchProgressInterval while in progress, and sending the final tool result on completion; returns false for other messages.
func (s *server) streamResearch(c *gin.Context, message *request) bool {
	if len(message.ID) == 0 || message.Method != "tools/call" {
		return false
	}
	var params struct {
		Name      string                     `json:"name"`
		Arguments map[string]json.RawMessage `json:"arguments"`
		Meta      struct {
			ProgressToken json.RawMessage `json:"progressToken"`
		} `json:"_meta"`
	}
	if json.Unmarshal(message.Params, &params) != nil || len(params.Meta.ProgressToken) == 0 || params.Name != "start_deep_research" && params.Name != "get_deep_research" {
		return false
	}
	tool, _ := toolByName(params.Name)
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache")
	c.Status(http.StatusOK)
	send := func(value any) {
		encoded, _ := json.Marshal(value)
		fmt.Fprintf(c.Writer, "event: message\ndata: %s\n\n", encoded)
		c.Writer.Flush()
	}
	started := time.Now()
	result := tool.call(s, c, arguments(params.Arguments))
	for progress := 1; ; progress++ {
		summary, _ := result["structuredContent"].(gin.H)
		status, _ := summary["status"].(string)
		id, _ := summary["id"].(string)
		if status != "queued" && status != "in_progress" {
			break
		}
		message := fmt.Sprintf("Deep Research %s, %s elapsed", status, time.Since(started).Round(time.Second))
		if id != "" {
			message = fmt.Sprintf("Deep Research %s (id: %s), %s elapsed", status, id, time.Since(started).Round(time.Second))
		}
		send(notification{JSONRPC: "2.0", Method: "notifications/progress", Params: gin.H{
			"progressToken": params.Meta.ProgressToken, "progress": progress,
			"message": message,
		}})
		select {
		case <-c.Request.Context().Done():
			return true
		case <-time.After(researchProgressInterval):
		}
		encoded, _ := json.Marshal(id)
		result = researchStatus(s, c, arguments{"id": encoded})
	}
	send(response{JSONRPC: "2.0", ID: message.ID, Result: result})
	return true
}
