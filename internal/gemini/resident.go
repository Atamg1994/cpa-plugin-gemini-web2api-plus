package gemini

import (
	"context"
	"io"
)

// BotGuardToken 保存常驻真实浏览器页面现场签发的一对匹配 BotGuard 证明与盐值（对应协议 inner[3] 与 inner[4]）
type BotGuardToken struct {
	Response string
	Salt     string
}

// ResidentChannelOpenResult 是常驻浏览器内执行 processSession 握手（count=0）的响应
type ResidentChannelOpenResult struct {
	Status     int
	GSessionID string
	Body       string
}

// ResidentChannelStream 是常驻浏览器内 processSession 下行 ReadableStream 推送给 Go 解码器的实时流
type ResidentChannelStream interface {
	ReadChunk(ctx context.Context) (string, error)
	Close()
}

// ResidentChannelTransport 允许将 processSession 握手、上行发送与下行流直接委托给常驻浏览器执行（走真实 Chromium HTTP/3 QUIC 与原生 Cookie）
type ResidentChannelTransport interface {
	Open(ctx context.Context, query string) (ResidentChannelOpenResult, error)
	Send(ctx context.Context, query string, body string) (int, error)
	Stream(ctx context.Context, query string) (ResidentChannelStream, error)
	Terminate(ctx context.Context, query string) error
}

// ResidentRuntime 表示与当前账号绑定的常驻模拟客户端会话（独立 BrowserContext + gemini.google.com/app 常驻页）
type ResidentRuntime interface {
	SignBotGuard(ctx context.Context, prompt, cid, parentRID, parentRCID string) (BotGuardToken, error)
	ChannelTransport() ResidentChannelTransport
	SyncCookies(cookies []Cookie)
}

// SetResident 绑定或解绑当前账号的常驻模拟客户端会话（支持热加载与热卸载）
func (c *Client) SetResident(r ResidentRuntime) {
	c.residentMu.Lock()
	c.resident = r
	c.residentMu.Unlock()
}

// Resident 返回当前绑定的常驻模拟客户端会话，未启用或尚未就绪时返回 nil
func (c *Client) Resident() ResidentRuntime {
	c.residentMu.RLock()
	r := c.resident
	c.residentMu.RUnlock()
	return r
}

func (c *Client) residentTransport() ResidentChannelTransport {
	r := c.Resident()
	if r == nil {
		return nil
	}
	return r.ChannelTransport()
}

// residentStreamReader 将 ResidentChannelStream 的分块字符串适配为标准 io.Reader，零拷贝送入 channel.readFrames
type residentStreamReader struct {
	ctx    context.Context
	stream ResidentChannelStream
	buf    []byte
}

func (r *residentStreamReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		chunk, err := r.stream.ReadChunk(r.ctx)
		if err != nil {
			if err == io.EOF && chunk != "" {
				r.buf = []byte(chunk)
				break
			}
			return 0, err
		}
		if chunk != "" {
			r.buf = []byte(chunk)
		}
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}
