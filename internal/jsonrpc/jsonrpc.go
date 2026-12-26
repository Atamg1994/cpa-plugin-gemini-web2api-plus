// Package jsonrpc provides shared JSON-RPC 2.0 message types and decoding for Streamable HTTP MCP servers.
package jsonrpc

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
)

// MaxBodyBytes is the maximum size in bytes for a single JSON-RPC request body.
const MaxBodyBytes = 64 << 20

// Request represents a JSON-RPC 2.0 request or notification.
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Response represents a JSON-RPC 2.0 response.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *Error          `json:"error,omitempty"`
}

// Error represents a JSON-RPC error object.
type Error struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// IsNotification reports whether the message is a notification or client-sent response requiring no reply.
func (r *Request) IsNotification() bool {
	trimmed := bytes.TrimSpace(r.ID)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || r.Method == ""
}

// DecodeBody reads and parses a single or batched JSON-RPC request, returning the messages and whether the payload was a batch.
func DecodeBody(body io.Reader) ([]Request, bool, *Error) {
	raw, err := io.ReadAll(io.LimitReader(body, MaxBodyBytes))
	if err != nil {
		return nil, false, &Error{Code: -32700, Message: err.Error()}
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) > 0 && raw[0] == '[' {
		var batch []Request
		if err := json.Unmarshal(raw, &batch); err != nil || len(batch) == 0 {
			return nil, true, &Error{Code: -32700, Message: "invalid JSON-RPC batch"}
		}
		return batch, true, nil
	}
	var msg Request
	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, false, &Error{Code: -32700, Message: "invalid JSON-RPC message"}
	}
	return []Request{msg}, false, nil
}

// WriteJSON writes payload as application/json with the given HTTP status code.
func WriteJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
