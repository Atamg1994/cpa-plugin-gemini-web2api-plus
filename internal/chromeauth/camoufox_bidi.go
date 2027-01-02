package chromeauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/auth"
	"github.com/gorilla/websocket"
)

const bidiDefaultCommandTimeout = 20 * time.Second

type bidiClient struct {
	conn      *websocket.Conn
	writeMu   sync.Mutex
	mu        sync.Mutex
	nextID    int
	pending   map[int]chan bidiReply
	readErr   error
	doneCh    chan struct{}
	closeOnce sync.Once
}

type bidiReply struct {
	result map[string]any
	err    error
}

type bidiContextInfo struct {
	ID  string
	URL string
}

func newBiDiClient(conn *websocket.Conn) *bidiClient {
	c := &bidiClient{
		conn:    conn,
		pending: make(map[int]chan bidiReply),
		doneCh:  make(chan struct{}),
	}
	go c.readLoop()
	return c
}

func (c *bidiClient) done() <-chan struct{} {
	return c.doneCh
}

func (c *bidiClient) close() {
	c.closeOnce.Do(func() {
		_ = c.conn.Close()
	})
}

func (c *bidiClient) readLoop() {
	for {
		var msg map[string]any
		if err := c.conn.ReadJSON(&msg); err != nil {
			c.failAll(err)
			return
		}
		rawID, hasID := msg["id"]
		if !hasID {
			continue
		}
		id, ok := jsonNumberToInt(rawID)
		if !ok {
			continue
		}
		c.mu.Lock()
		ch := c.pending[id]
		delete(c.pending, id)
		c.mu.Unlock()
		if ch == nil {
			continue
		}
		if msgType, _ := msg["type"].(string); msgType != "success" {
			errCode, _ := msg["error"].(string)
			errMsg, _ := msg["message"].(string)
			ch <- bidiReply{err: fmt.Errorf("BiDi %s: %s", errCode, errMsg)}
			continue
		}
		res, _ := msg["result"].(map[string]any)
		ch <- bidiReply{result: res}
	}
}

func (c *bidiClient) failAll(err error) {
	c.mu.Lock()
	c.readErr = err
	pending := c.pending
	c.pending = make(map[int]chan bidiReply)
	c.mu.Unlock()
	close(c.doneCh)
	for _, ch := range pending {
		ch <- bidiReply{err: err}
	}
}

func (c *bidiClient) command(ctx context.Context, method string, params map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, bidiDefaultCommandTimeout)
	defer cancel()

	replyCh := make(chan bidiReply, 1)
	c.mu.Lock()
	if c.readErr != nil {
		err := c.readErr
		c.mu.Unlock()
		return nil, err
	}
	c.nextID++
	id := c.nextID
	c.pending[id] = replyCh
	c.mu.Unlock()

	c.writeMu.Lock()
	if deadline, ok := callCtx.Deadline(); ok {
		_ = c.conn.SetWriteDeadline(deadline)
	}
	writeErr := c.conn.WriteJSON(map[string]any{
		"id":     id,
		"method": method,
		"params": params,
	})
	c.writeMu.Unlock()
	if writeErr != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, writeErr
	}

	select {
	case rep := <-replyCh:
		return rep.result, rep.err
	case <-callCtx.Done():
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, callCtx.Err()
	}
}

func (c *bidiClient) sessionNew(ctx context.Context) error {
	_, err := c.command(ctx, "session.new", map[string]any{
		"capabilities": map[string]any{},
	})
	return err
}

func (c *bidiClient) sessionEnd(ctx context.Context) error {
	_, err := c.command(ctx, "session.end", map[string]any{})
	return err
}

func (c *bidiClient) listTopContexts(ctx context.Context) ([]bidiContextInfo, error) {
	res, err := c.command(ctx, "browsingContext.getTree", map[string]any{"maxDepth": 0})
	if err != nil {
		return nil, err
	}
	rawContexts, _ := res["contexts"].([]any)
	out := make([]bidiContextInfo, 0, len(rawContexts))
	for _, raw := range rawContexts {
		m, _ := raw.(map[string]any)
		ctxID, _ := m["context"].(string)
		ctxURL, _ := m["url"].(string)
		if ctxID != "" {
			out = append(out, bidiContextInfo{ID: ctxID, URL: ctxURL})
		}
	}
	return out, nil
}

func (c *bidiClient) navigate(ctx context.Context, contextID string, targetURL string) error {
	_, err := c.command(ctx, "browsingContext.navigate", map[string]any{
		"context": contextID,
		"url":     targetURL,
		"wait":    "none",
	})
	if err != nil && strings.Contains(err.Error(), "NS_ERROR_ABORT") {
		return nil
	}
	return err
}

func (c *bidiClient) evaluateString(ctx context.Context, contextID string, expression string) (string, error) {
	res, err := c.command(ctx, "script.evaluate", map[string]any{
		"expression":   expression,
		"target":       map[string]any{"context": contextID},
		"awaitPromise": true,
	})
	if err != nil {
		return "", err
	}
	if res["type"] == "exception" {
		raw, _ := json.Marshal(res)
		return "", fmt.Errorf("BiDi script exception: %s", string(raw))
	}
	remote, _ := res["result"].(map[string]any)
	val, _ := remote["value"].(string)
	return val, nil
}

func (c *bidiClient) getGoogleCookies(ctx context.Context) ([]auth.StateCookie, error) {
	res, err := c.command(ctx, "storage.getCookies", map[string]any{})
	if err != nil {
		return nil, err
	}
	rawCookies, _ := res["cookies"].([]any)
	out := make([]auth.StateCookie, 0, len(rawCookies))
	for _, raw := range rawCookies {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		cookie, valid := decodeBiDiCookie(item)
		if !valid || !googleDomain(cookie.Domain) {
			continue
		}
		out = append(out, cookie)
	}
	return out, nil
}

// setCookies pre-injects existing Google cookies via Firefox WebDriver BiDi storage.setCookie (skipping expired entries when migrating an older account to a persistent Camoufox profile).
func (c *bidiClient) setCookies(ctx context.Context, cookies []auth.StateCookie) int {
	nowSec := float64(time.Now().Unix())
	applied := 0
	for _, item := range cookies {
		if item.Name == "" || item.Value == "" || item.Domain == "" || !googleDomain(item.Domain) {
			continue
		}
		if item.Expires > 0 && item.Expires <= nowSec {
			continue
		}
		path := item.Path
		if path == "" {
			path = "/"
		}
		cookie := map[string]any{
			"name":     item.Name,
			"value":    map[string]any{"type": "string", "value": item.Value},
			"domain":   item.Domain,
			"path":     path,
			"httpOnly": item.HTTPOnly,
			"secure":   item.Secure,
		}
		if item.Expires > 0 {
			cookie["expiry"] = int64(math.Floor(item.Expires))
		}
		sameSite := strings.ToLower(strings.TrimSpace(item.SameSite))
		if sameSite == "strict" || sameSite == "lax" || (sameSite == "none" && item.Secure) {
			cookie["sameSite"] = sameSite
		}
		params := map[string]any{"cookie": cookie}
		if _, err := c.command(ctx, "storage.setCookie", params); err == nil {
			applied++
		}
	}
	return applied
}

func decodeBiDiCookie(item map[string]any) (auth.StateCookie, bool) {
	name, _ := item["name"].(string)
	domain, _ := item["domain"].(string)
	path, _ := item["path"].(string)
	value := extractBiDiBytesValue(item["value"])
	if name == "" || value == "" || domain == "" {
		return auth.StateCookie{}, false
	}
	if path == "" {
		path = "/"
	}
	expires := float64(-1)
	if rawExp, ok := item["expiry"]; ok && rawExp != nil {
		if f, ok := jsonNumberToFloat(rawExp); ok {
			expires = f
		}
	}
	httpOnly, _ := item["httpOnly"].(bool)
	secure, _ := item["secure"].(bool)
	sameSite, _ := item["sameSite"].(string)
	return auth.StateCookie{
		Name:     name,
		Value:    value,
		Domain:   domain,
		Path:     path,
		Expires:  expires,
		HTTPOnly: httpOnly,
		Secure:   secure,
		SameSite: sameSiteName(sameSite),
	}, true
}

func extractBiDiBytesValue(raw any) string {
	switch v := raw.(type) {
	case string:
		return v
	case map[string]any:
		s, _ := v["value"].(string)
		return s
	default:
		return ""
	}
}

func jsonNumberToInt(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil
	default:
		return 0, false
	}
}

func jsonNumberToFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func pickPreferredBiDiContext(contexts []bidiContextInfo) (bidiContextInfo, error) {
	if len(contexts) == 0 {
		return bidiContextInfo{}, errors.New("no BiDi browsing context available")
	}
	for _, ctx := range contexts {
		if strings.HasPrefix(ctx.URL, geminiBaseURL) {
			return ctx, nil
		}
	}
	for _, ctx := range contexts {
		if strings.Contains(ctx.URL, "accounts.google.com") {
			return ctx, nil
		}
	}
	return contexts[0], nil
}
