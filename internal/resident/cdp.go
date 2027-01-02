package resident

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

var errCDPClosed = errors.New("resident cdp connection closed")

type cdpRequest struct {
	ID        int64  `json:"id"`
	SessionID string `json:"sessionId,omitempty"`
	Method    string `json:"method"`
	Params    any    `json:"params,omitempty"`
}

type cdpWireMessage struct {
	ID        int64           `json:"id,omitempty"`
	SessionID string          `json:"sessionId,omitempty"`
	Method    string          `json:"method,omitempty"`
	Params    json.RawMessage `json:"params,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *cdpError       `json:"error,omitempty"`
}

type cdpError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *cdpError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("cdp error %d: %s", e.Code, e.Message)
}

type cdpCallResult struct {
	result json.RawMessage
	err    error
}

type cdpEventHandler func(method string, params json.RawMessage)

type cdpSubscriber struct {
	id uint64
	fn cdpEventHandler
}

// cdpClient 是复用单一浏览器级 WebSocket 的多路复用 CDP 客户端（支持扁平 sessionId 隔离路由）。
type cdpClient struct {
	conn *websocket.Conn

	writeMu sync.Mutex
	nextID  atomic.Int64
	subSeq  atomic.Uint64

	mu      sync.Mutex
	pending map[int64]chan cdpCallResult
	subs    map[string][]cdpSubscriber
	closed  bool

	done      chan struct{}
	closeOnce sync.Once
}

func dialCDP(ctx context.Context, wsURL string) (*cdpClient, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   64 * 1024,
		WriteBufferSize:  64 * 1024,
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(64 * 1024 * 1024)
	client := &cdpClient{
		conn:    conn,
		pending: make(map[int64]chan cdpCallResult),
		subs:    make(map[string][]cdpSubscriber),
		done:    make(chan struct{}),
	}
	go client.readLoop()
	return client, nil
}

func (c *cdpClient) Done() <-chan struct{} {
	return c.done
}

func (c *cdpClient) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		pending := c.pending
		c.pending = make(map[int64]chan cdpCallResult)
		c.subs = make(map[string][]cdpSubscriber)
		c.mu.Unlock()

		for _, ch := range pending {
			select {
			case ch <- cdpCallResult{err: errCDPClosed}:
			default:
			}
		}
		err = c.conn.Close()
		close(c.done)
	})
	return err
}

func (c *cdpClient) Subscribe(sessionID string, fn cdpEventHandler) func() {
	if fn == nil {
		return func() {}
	}
	id := c.subSeq.Add(1)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return func() {}
	}
	c.subs[sessionID] = append(c.subs[sessionID], cdpSubscriber{id: id, fn: fn})
	c.mu.Unlock()

	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		list := c.subs[sessionID]
		for i, sub := range list {
			if sub.id == id {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(c.subs, sessionID)
		} else {
			c.subs[sessionID] = list
		}
	}
}

func (c *cdpClient) Call(ctx context.Context, sessionID, method string, params any, out any) error {
	id := c.nextID.Add(1)
	respCh := make(chan cdpCallResult, 1)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errCDPClosed
	}
	c.pending[id] = respCh
	c.mu.Unlock()

	req := cdpRequest{
		ID:        id,
		SessionID: sessionID,
		Method:    method,
		Params:    params,
	}

	c.writeMu.Lock()
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetWriteDeadline(deadline)
	} else {
		_ = c.conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
	}
	writeErr := c.conn.WriteJSON(req)
	c.writeMu.Unlock()

	if writeErr != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return writeErr
	}

	select {
	case res := <-respCh:
		if res.err != nil {
			return res.err
		}
		if out != nil && len(res.result) > 0 {
			if err := json.Unmarshal(res.result, out); err != nil {
				return fmt.Errorf("decode cdp %s result: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return ctx.Err()
	case <-c.done:
		return errCDPClosed
	}
}

func (c *cdpClient) readLoop() {
	defer func() { _ = c.Close() }()
	for {
		var msg cdpWireMessage
		if err := c.conn.ReadJSON(&msg); err != nil {
			return
		}
		if msg.ID > 0 {
			c.mu.Lock()
			ch := c.pending[msg.ID]
			delete(c.pending, msg.ID)
			c.mu.Unlock()
			if ch != nil {
				res := cdpCallResult{result: msg.Result}
				if msg.Error != nil {
					res.err = msg.Error
				}
				select {
				case ch <- res:
				default:
				}
			}
			continue
		}
		if msg.Method != "" {
			c.dispatchEvent(msg.SessionID, msg.Method, msg.Params)
		}
	}
}

func (c *cdpClient) dispatchEvent(sessionID, method string, params json.RawMessage) {
	c.mu.Lock()
	list := c.subs[sessionID]
	var handlers []cdpEventHandler
	if len(list) > 0 {
		handlers = make([]cdpEventHandler, len(list))
		for i, sub := range list {
			handlers[i] = sub.fn
		}
	}
	c.mu.Unlock()

	for _, fn := range handlers {
		fn(method, params)
	}
}
