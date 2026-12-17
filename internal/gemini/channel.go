package gemini

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	http "github.com/bogdanfinn/fhttp"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// channelURL is the processSession WebChannel endpoint used by Gemini Web for generation.
const channelURL = "https://geminiweb-pa.clients6.google.com/v1/processSession"

// channelHeaderOrder is the header order used by Chrome stable for processSession page requests.
var channelHeaderOrder = []string{
	"content-length", "sec-ch-ua-full-version-list", "sec-ch-ua-platform", "sec-ch-ua",
	"sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "sec-ch-ua-form-factors",
	"sec-ch-ua-wow64", "sec-ch-ua-arch", "sec-ch-ua-full-version", "user-agent", "content-type",
	"sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// channelSessionPattern matches the session SID in the handshake response.
var channelSessionPattern = regexp.MustCompile(`\["c","([^"]+)"`)

// channelEndMessage is the end-of-turn message sent by the web frontend when a response finishes or stops.
var channelEndMessage = []any{nil, nil, nil, []any{1}}

// channelCommitted is the status value in payload[25] indicating the response is committed; Task and similar turns emit completed candidates and the closing frame only after this.
const channelCommitted = "response_committed"

// channel represents a processSession session for a single generation.
type channel struct {
	client     *Client
	gsessionid string
	sid        string

	mu sync.Mutex
	// rid is the next uplink request sequence number, ofs is the count of sent messages, and aid is the last received downlink array ID.
	rid   int
	ofs   int
	aid   int
	ended bool
	// responded indicates that the response headers for the first long-poll have been received.
	responded bool
}

// streamRecord is a single record in the generation stream: generation payload, Bard error code, upstream status error, or turn completion.
type streamRecord struct {
	payload  []any
	bardCode int
	err      *ProtocolError
	end      bool
}

// channelHeaders returns the session-bound $httpHeaders for the handshake: signed-in sessions include SAPISIDHASH authorization and authuser index, extension headers are base64-encoded protobuf, and messages are JSPB-encoded.
func (c *Client) channelHeaders(bootstrap Bootstrap, modelHeader []byte, requestID string) string {
	var lines []string
	if !c.guest {
		lines = append(lines, "Authorization:"+c.sapisidHash(time.Now()), "X-Goog-AuthUser:"+strconv.Itoa(c.authUser))
	}
	encode := base64.StdEncoding.EncodeToString
	lines = append(lines,
		"X-Goog-Api-Key:"+bootstrap.APIKey,
		"X-Server-Token:"+bootstrap.ServerToken,
		"x-goog-ext-525001261-bin:"+encode(modelHeader),
		"x-goog-ext-73010989-bin:"+encode(encodeJSPB([]any{0})),
		"x-goog-ext-525005358-bin:"+encode(encodeJSPB([]any{requestID, 1})),
		"x-goog-ext-73010990-bin:"+encode(encodeJSPB([]any{0, 0, 0})),
		"X-WebChannel-Content-Type:application/json+protobuf",
	)
	return strings.Join(lines, "\r\n") + "\r\n"
}

// sapisidHash computes the Authorization header from SAPISID, __Secure-1PAPISID, and __Secure-3PAPISID just like the Gemini Web page.
func (c *Client) sapisidHash(now time.Time) string {
	stamp := strconv.FormatInt(now.Unix(), 10)
	hash := func(name string) string {
		c.cookieMu.Lock()
		value := c.cookies[cookieKey(Cookie{Domain: ".google.com", Path: "/", Name: name})].Value
		c.cookieMu.Unlock()
		sum := sha1.Sum([]byte(stamp + " " + value + " " + geminiOrigin))
		return stamp + "_" + hex.EncodeToString(sum[:])
	}
	return "SAPISIDHASH " + hash("SAPISID") + " SAPISID1PHASH " + hash("__Secure-1PAPISID") + " SAPISID3PHASH " + hash("__Secure-3PAPISID")
}

// encodeJSPB encodes a JSPB array into protobuf where index n maps to field n+1: nulls are omitted, integers are varints, strings are length-delimited, int slices are packed, and nested slices are nested messages.
func encodeJSPB(values []any) []byte {
	var out []byte
	for index, value := range values {
		number := protowire.Number(index + 1)
		switch item := value.(type) {
		case nil:
		case int:
			out = protowire.AppendVarint(protowire.AppendTag(out, number, protowire.VarintType), uint64(item))
		case int64:
			out = protowire.AppendVarint(protowire.AppendTag(out, number, protowire.VarintType), uint64(item))
		case string:
			out = protowire.AppendString(protowire.AppendTag(out, number, protowire.BytesType), item)
		case []int:
			var packed []byte
			for _, element := range item {
				packed = protowire.AppendVarint(packed, uint64(element))
			}
			out = protowire.AppendBytes(protowire.AppendTag(out, number, protowire.BytesType), packed)
		case []string:
			nested := make([]any, len(item))
			for position, element := range item {
				nested[position] = element
			}
			out = protowire.AppendBytes(protowire.AppendTag(out, number, protowire.BytesType), encodeJSPB(nested))
		case []any:
			out = protowire.AppendBytes(protowire.AppendTag(out, number, protowire.BytesType), encodeJSPB(item))
		default:
			panic(fmt.Sprintf("encodeJSPB: unsupported %T at field %d", value, number))
		}
	}
	return out
}

// channelZX generates the zx parameter like goog.string.getRandomString: two base-36 numbers from integers < 2^31 concatenated, with the second 32-bit XORed with the current millisecond timestamp and made non-negative.
func channelZX() string {
	const limit = 1 << 31
	mixed := int64(int32(rand.Int64N(limit)) ^ int32(time.Now().UnixMilli()))
	if mixed < 0 {
		mixed = -mixed
	}
	return strconv.FormatInt(rand.Int64N(limit), 36) + strconv.FormatInt(mixed, 36)
}

// channelEscape encodes query parameters and form values using encodeURIComponent semantics.
func channelEscape(value string) string {
	return formEscaper.Replace(url.QueryEscape(value))
}

// channelRequest sends a processSession request with Chrome headers and absorbs response cookies; beacon=true sends a terminate request via sendBeacon semantics.
func (c *Client) channelRequest(ctx context.Context, method, query, body string, beacon bool) (*http.Response, error) {
	var reader io.Reader
	if method == http.MethodPost {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, channelURL+"?"+query, reader)
	if err != nil {
		return nil, err
	}
	c.applyChromeHeaders(req, true)
	req.Header.Set("accept", "*/*")
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("origin", geminiOrigin)
	req.Header.Set("referer", geminiOrigin+"/")
	req.Header.Set("sec-fetch-site", "same-site")
	req.Header.Set("sec-fetch-dest", "empty")
	switch {
	case beacon:
		req.Header.Set("content-type", "text/plain;charset=UTF-8")
		req.Header.Set("sec-fetch-mode", "no-cors")
		req.Header.Set("priority", "u=4, i")
	case method == http.MethodPost:
		req.Header.Set("content-type", "application/x-www-form-urlencoded")
		fallthrough
	default:
		req.Header.Set("sec-fetch-mode", "cors")
		req.Header.Set("priority", "u=1, i")
	}
	req.Header[http.HeaderOrderKey] = channelHeaderOrder
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, transportProtocolError("connecting to generate session", err)
	}
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		resp.Body.Close()
		return nil, err
	}
	return resp, nil
}

// openChannel establishes a processSession session via handshake, with session-bound $httpHeaders.
func (c *Client) openChannel(ctx context.Context, headers string) (*channel, error) {
	rid := rand.IntN(100000)
	query := "VER=8&RID=" + strconv.Itoa(rid) + "&CVER=22&X-HTTP-Session-Id=gsessionid&%24httpHeaders=" + channelEscape(headers) + "&zx=" + channelZX() + "&t=1"
	resp, err := c.channelRequest(ctx, http.MethodPost, query, "count=0", false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, responseStatusError(resp, "opening generate session")
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, transportProtocolError("opening generate session", err)
	}
	match := channelSessionPattern.FindSubmatch(body)
	gsessionid := resp.Header.Get("X-HTTP-Session-Id")
	if match == nil || gsessionid == "" {
		return nil, retryableProtocolError(fmt.Sprintf("Gemini Web did not return a session when opening generate session: %s", body), nil)
	}
	return &channel{client: c, gsessionid: gsessionid, sid: string(match[1]), rid: rid + 1}, nil
}

// send transmits JSPB-encoded messages sequentially in a single uplink request.
func (ch *channel) send(ctx context.Context, messages ...any) error {
	ch.mu.Lock()
	var body strings.Builder
	body.WriteString("count=" + strconv.Itoa(len(messages)) + "&ofs=" + strconv.Itoa(ch.ofs))
	for index, message := range messages {
		encoded, err := pageJSON(message)
		if err != nil {
			ch.mu.Unlock()
			return fmt.Errorf("encode processSession message: %w", err)
		}
		body.WriteString("&req" + strconv.Itoa(index) + "___data__=" + channelEscape(encoded))
	}
	query := "VER=8&gsessionid=" + channelEscape(ch.gsessionid) + "&SID=" + channelEscape(ch.sid) + "&RID=" + strconv.Itoa(ch.rid) + "&AID=" + strconv.Itoa(ch.aid) + "&zx=" + channelZX() + "&t=1"
	ch.rid++
	ch.ofs += len(messages)
	ch.mu.Unlock()
	resp, err := ch.client.channelRequest(ctx, http.MethodPost, query, body.String(), false)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return responseStatusError(resp, "sending generate request")
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

// end sends a single end-of-turn message so the server flushes remaining frames and the closing frame.
func (ch *channel) end(ctx context.Context) error {
	ch.mu.Lock()
	ended := ch.ended
	ch.ended = true
	ch.mu.Unlock()
	if ended {
		return nil
	}
	return ch.send(ctx, channelEndMessage)
}

// close sends the end-of-turn message and terminates the session in the same order as the web frontend.
func (ch *channel) close() {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	if err := ch.end(ctx); err != nil {
		logging.Warn(ch.client.accountID, "failed to close generate session", "reason", err)
	}
	ch.terminate()
}

// terminate closes the session using page sendBeacon semantics.
func (ch *channel) terminate() {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	ch.mu.Lock()
	query := "VER=8&gsessionid=" + channelEscape(ch.gsessionid) + "&SID=" + channelEscape(ch.sid) + "&RID=" + strconv.Itoa(ch.rid) + "&TYPE=terminate&zx=" + channelZX()
	ch.rid++
	ch.mu.Unlock()
	resp, err := ch.client.channelRequest(ctx, http.MethodPost, query, "", true)
	if err != nil {
		logging.Warn(ch.client.accountID, "failed to close generate session", "reason", err)
		return
	}
	resp.Body.Close()
}

// records long-polls downlink frames and passes generation payloads, errors, and completion markers to yield; the turn ends on a continuation token frame, a closing frame, or server-side close.
func (ch *channel) records(ctx context.Context, trace *logging.Request, yield func(streamRecord) error) error {
	for {
		ch.mu.Lock()
		query := "gsessionid=" + channelEscape(ch.gsessionid) + "&VER=8&RID=rpc&SID=" + channelEscape(ch.sid) + "&AID=" + strconv.Itoa(ch.aid) + "&CI=0&TYPE=xmlhttp&zx=" + channelZX() + "&t=1"
		ch.mu.Unlock()
		resp, err := ch.client.channelRequest(ctx, http.MethodGet, query, "", false)
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return responseStatusError(resp, "receiving response")
		}
		if !ch.responded {
			ch.responded = true
			trace.UpstreamResponse(resp.StatusCode)
		}
		done, err := ch.readFrames(ctx, tracedReader{reader: resp.Body, trace: trace}, trace, yield)
		resp.Body.Close()
		if done || err != nil {
			return err
		}
	}
}

// readFrames reads all frames from a single long-poll response ("length\nJSON" concatenated, where length counts UTF-16 code units, so frames are split by JSON value boundaries); done indicates the turn ended or the session closed.
func (ch *channel) readFrames(ctx context.Context, reader io.Reader, trace *logging.Request, yield func(streamRecord) error) (bool, error) {
	decoder := json.NewDecoder(reader)
	for {
		var length json.Number
		if err := decoder.Decode(&length); err != nil {
			if errors.Is(err, io.EOF) {
				return false, nil
			}
			return false, transportProtocolError("receiving response", err)
		}
		var items [][]json.RawMessage
		if err := decoder.Decode(&items); err != nil {
			return false, transportProtocolError("receiving response", err)
		}
		for _, item := range items {
			id, _ := strconv.Atoi(string(item[0]))
			ch.mu.Lock()
			ch.aid = max(ch.aid, id)
			ch.mu.Unlock()
			done, err := ch.frame(ctx, item[1], trace, yield)
			if done || err != nil {
				return done, err
			}
		}
	}
}

// frame processes one downlink entry: noop is keep-alive, close ends the session, __sm__ is upstream status, [null,null,null,[]] is the closing frame, and others are generation messages; when payload[25] is a continuation token the turn ends, and when it is response_committed an end message is sent before reading until the closing frame.
func (ch *channel) frame(ctx context.Context, raw json.RawMessage, trace *logging.Request, yield func(streamRecord) error) (bool, error) {
	var content any
	if err := json.Unmarshal(raw, &content); err != nil {
		return false, fmt.Errorf("failed to parse upstream response: %w", err)
	}
	if envelope, ok := content.(map[string]any); ok {
		status, _ := envelope["__sm__"].(map[string]any)
		return false, yield(channelStatus(status["status"]))
	}
	values, _ := content.([]any)
	switch tag, _ := stringAt(values, 0); tag {
	case "noop":
		trace.UpstreamHeartbeat()
		return false, nil
	case "close":
		return true, nil
	}
	message, _ := arrayAt(values, 0)
	if len(message) == 4 && message[1] == nil {
		if _, ok := message[3].([]any); ok {
			return true, yield(streamRecord{end: true})
		}
	}
	items, _ := valueAt(message, 1, 6)
	list, _ := items.([]any)
	for _, item := range list {
		payload, ok := valueAt(item, 3, 3)
		root, _ := payload.([]any)
		if ok && root != nil {
			if err := yield(streamRecord{payload: root}); err != nil {
				return false, err
			}
		}
		switch token, ok := jspbString(root, 25); {
		case ok && token == channelCommitted:
			if err := ch.end(ctx); err != nil {
				return false, err
			}
		case ok:
			return true, yield(streamRecord{end: true})
		}
	}
	return false, nil
}

// channelStatus converts google.rpc.Status inside a __sm__ frame to a streamRecord: uses BardErrorInfo code if present; status 16 indicates session authentication failure.
func channelStatus(status any) streamRecord {
	if code, ok := intAt(status, 0, 0, 2, 0, 1, 0); ok {
		return streamRecord{bardCode: code}
	}
	code, _ := intAt(status, 0, 0, 0)
	message, _ := stringAt(status, 0, 0, 1)
	if code == 16 {
		return streamRecord{err: &ProtocolError{
			HTTPStatus: http.StatusUnauthorized, Code: http.StatusUnauthorized, Retryable: true, Cause: ErrSignedOut,
			Message: fmt.Sprintf("generate session indicates signed out (status 16): %s", message),
		}}
	}
	encoded, _ := json.Marshal(status)
	return streamRecord{err: retryableProtocolError(fmt.Sprintf("generate session returned error status %s", encoded), nil)}
}
