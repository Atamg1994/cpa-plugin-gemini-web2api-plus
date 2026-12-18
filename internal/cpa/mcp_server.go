package cpa

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

type mcpServer struct {
	mu       sync.Mutex
	addr     string
	token    string
	bound    string
	listener net.Listener
	server   *http.Server
	lastErr  string
}

func (m *mcpServer) Configure(addr, token string, handler http.Handler) {
	addr = strings.TrimSpace(addr)
	token = strings.TrimSpace(token)

	m.mu.Lock()
	if m.addr == addr && m.token == token && (addr == "" || m.server != nil) {
		m.mu.Unlock()
		return
	}
	prevSrv := m.server
	prevLn := m.listener
	m.server = nil
	m.listener = nil
	m.bound = ""
	m.addr = addr
	m.token = token
	m.lastErr = ""
	m.mu.Unlock()

	if prevSrv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = prevSrv.Shutdown(shutdownCtx)
		cancel()
	} else if prevLn != nil {
		_ = prevLn.Close()
	}

	if addr == "" || handler == nil {
		return
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		m.mu.Lock()
		m.lastErr = err.Error()
		m.mu.Unlock()
		logging.Warn(logging.SourceService, "failed to start embedded MCP server", "addr", addr, "error", err)
		return
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
	}

	m.mu.Lock()
	m.listener = ln
	m.server = srv
	m.bound = ln.Addr().String()
	m.mu.Unlock()

	logging.Info(logging.SourceService, "embedded MCP Streamable HTTP server listening", "url", "http://"+ln.Addr().String()+"/mcp")
	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && serveErr != http.ErrServerClosed {
			m.mu.Lock()
			if m.server == srv {
				m.lastErr = serveErr.Error()
				m.server = nil
				m.listener = nil
				m.bound = ""
			}
			m.mu.Unlock()
			logging.Warn(logging.SourceService, "embedded MCP server stopped with error", "addr", addr, "error", serveErr)
		}
	}()
}

func (m *mcpServer) Close() {
	m.Configure("", "", nil)
}

func (m *mcpServer) Status() (endpoint string, listening bool, errMsg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bound != "" && m.server != nil {
		return "http://" + m.bound + "/mcp", true, ""
	}
	return "", false, m.lastErr
}

func (p *Plugin) newMCPHTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "POST, GET, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, Accept, Mcp-Session-Id, MCP-Protocol-Version")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if r.URL.Path == "/healthz" {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":      !p.serviceStopped.Load(),
				"service": PluginID,
				"mcp":     "/mcp",
			})
			return
		}

		if r.URL.Path != "/mcp" && r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}

		if token := strings.TrimSpace(p.Config().MCPToken); token != "" {
			if !matchBearerToken(r, token) {
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","error":{"code":-32001,"message":"unauthorized: invalid or missing MCP bearer token"}}`))
				return
			}
		}

		if p.serviceStopped.Load() {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","error":{"code":-32000,"message":"gemini-web2api-plus service is stopped"}}`))
			return
		}

		rt, err := p.Runtime()
		if err != nil || rt == nil || rt.Handler == nil {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","error":{"code":-32000,"message":"gemini-web2api-plus runtime is not ready"}}`))
			return
		}

		if r.URL.Path != "/mcp" {
			clone := r.Clone(r.Context())
			clone.URL.Path = "/mcp"
			r = clone
		}
		rt.Handler.ServeHTTP(w, r)
	})
}

func matchBearerToken(r *http.Request, expected string) bool {
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
		got := strings.TrimSpace(authHeader[7:])
		if subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1 {
			return true
		}
	}
	if apiKey := strings.TrimSpace(r.Header.Get("X-API-Key")); apiKey != "" {
		if subtle.ConstantTimeCompare([]byte(apiKey), []byte(expected)) == 1 {
			return true
		}
	}
	if q := strings.TrimSpace(r.URL.Query().Get("token")); q != "" {
		if subtle.ConstantTimeCompare([]byte(q), []byte(expected)) == 1 {
			return true
		}
	}
	return false
}
