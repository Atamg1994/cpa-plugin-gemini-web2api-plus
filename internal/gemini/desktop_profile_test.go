package gemini

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/url"
	"strings"
	"sync"
	"testing"

	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"google.golang.org/protobuf/encoding/protowire"
)

type desktopStubClient struct {
	tls_client.HttpClient
	mu        sync.Mutex
	requests  []recordedTelemetryReq
	sendDone  chan struct{}
	sendOnce  sync.Once
	tosDone   bool
	otCalls   int
	f6Payload string
	uvPayload string
}

func (s *desktopStubClient) Do(req *http.Request) (*http.Response, error) {
	return s.handle(req, true)
}

func (s *desktopStubClient) DoNoCookie(req *http.Request) (*http.Response, error) {
	return s.handle(req, false)
}

func (s *desktopStubClient) handle(req *http.Request, withCookies bool) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		body, _ = io.ReadAll(req.Body)
		req.Body.Close()
	}
	s.mu.Lock()
	s.requests = append(s.requests, recordedTelemetryReq{
		Method:      req.Method,
		URL:         req.URL.String(),
		Headers:     req.Header.Clone(),
		HeaderOrder: append([]string(nil), req.Header[http.HeaderOrderKey]...),
		Body:        body,
		WithCookies: withCookies,
	})
	s.mu.Unlock()

	host := req.URL.Hostname()
	status, respBody := http.StatusOK, ""
	hdr := make(http.Header)
	switch {
	case host == "gemini.google.com" && req.URL.Path == "/app":
		respBody = `<script src="https://gemini.gstatic.com/_/mss/boq-gemini-web-uiserver/_/js/k=boq-gemini-web-uiserver.BardChatUi.zh_CN.test.O/am=x"></script>` +
			`window.WIZ_global_data = {"SNlM0e":"AT_DESKTOP","cfb2h":"boq_gemini-web-uiserver_20261218.13_p0","FdrFJe":"987654","TuX5cc":"zh-CN","thykhd":"DESKTOP_TERMS_TOK","hZcZ2":true,"h1eoVe":"https://push.clients6.google.com/upload/","qKIAYe":"feeds/test","Ylro7b":"pctx","45725082":15552000,"d2zJAe":"AIzaSyDesktopKey","PI9WOb":"CAMS_DESKTOP_SERVER","TSDtV":"{\"token\":\"EXP_DESKTOP\"}","S6lZl":103135050,"eVVd6e":"d56663c17d933da5795aa3492d36a4b25cf2d7b285cadc3456c0d9b8ce500a0f"};`
	case strings.Contains(req.URL.Path, "/batchexecute"):
		rpc := req.URL.Query().Get("rpcids")
		form, _ := url.ParseQuery(string(body))
		var outer [][][]any
		_ = json.Unmarshal([]byte(form.Get("f.req")), &outer)
		innerArg := ""
		if len(outer) > 0 && len(outer[0]) > 0 && len(outer[0][0]) > 1 {
			innerArg, _ = outer[0][0][1].(string)
		}
		switch rpc {
		case "otAQ7b":
			s.mu.Lock()
			s.otCalls++
			accepted := s.tosDone
			s.mu.Unlock()
			row := make([]any, 18)
			row[0], row[4], row[11], row[17] = "e6fa609c3fa255c0", 3, "Neon", 1
			cat := make([]any, 16)
			cat[0], cat[15] = 3, []any{row}
			if !accepted {
				cat[14] = 1040
			}
			enc, _ := json.Marshal(cat)
			frame, _ := json.Marshal([]any{[]any{"wrb.fr", "otAQ7b", string(enc)}})
			respBody = ")]}'\n\n" + string(frame) + "\n"
		case "F6qrid":
			s.mu.Lock()
			s.f6Payload = innerArg
			s.mu.Unlock()
			frame, _ := json.Marshal([]any{[]any{"wrb.fr", "F6qrid", "[31]"}})
			respBody = ")]}'\n\n" + string(frame) + "\n"
		case "UVb0T":
			s.mu.Lock()
			s.uvPayload = innerArg
			s.tosDone = true
			s.mu.Unlock()
			frame, _ := json.Marshal([]any{[]any{"wrb.fr", "UVb0T", "[]"}})
			respBody = ")]}'\n\n" + string(frame) + "\n"
		case "ESY5D":
			frame, _ := json.Marshal([]any{[]any{"wrb.fr", "ESY5D", "[[null,true]]"}})
			respBody = ")]}'\n\n" + string(frame) + "\n"
		default:
			frame, _ := json.Marshal([]any{[]any{"wrb.fr", rpc, "[]"}})
			respBody = ")]}'\n\n" + string(frame) + "\n"
		}
	case host == "geminiweb-pa.clients6.google.com":
		q := req.URL.Query()
		switch {
		case q.Has("CVER"):
			hdr.Set("X-HTTP-Session-Id", "gsess-desktop")
			respBody = "59\n[[0,[\"c\",\"sid-desktop\",\"\",8,14,30000]]]\n"
		case q.Get("TYPE") == "terminate":
			status = http.StatusOK
		case q.Get("TYPE") == "xmlhttp":
			<-s.sendDone
			root := make([]any, 43)
			root[1] = []any{"c_desk1", "r_desk1"}
			root[4] = []any{[]any{"rc_1", []any{"Desktop OK"}, nil, nil, nil, nil, nil, nil, []any{2}}}
			root[39] = "e6fa609c3fa255c0"
			root[42] = "Neon"
			item := []any{nil, nil, nil, []any{nil, nil, nil, root}}
			msg := []any{nil, []any{nil, nil, nil, nil, nil, nil, []any{item}}}
			frame1, _ := json.Marshal([]any{[]any{1, []any{msg}}, []any{2, []any{[]any{nil, nil, nil, []any{}}}}})
			respBody = strconvItoa(len(frame1)) + "\n" + string(frame1) + "\n"
		default:
			s.sendOnce.Do(func() { close(s.sendDone) })
			respBody = "8\n[1,1,0]\n"
		}
	case host == "play.google.com":
		respBody = `["1",null,[[[null,null,null,null,null,null,null,null,null,1]],1]]`
	case host == "www.google.com" && req.URL.Path == "/g/collect", host == "analytics.google.com":
		status = http.StatusNoContent
	}
	return &http.Response{
		StatusCode: status,
		Header:     hdr,
		Body:       io.NopCloser(strings.NewReader(respBody)),
		Request:    req,
	}, nil
}

func firstProtoVarintField1(raw []byte) (uint64, bool) {
	num, typ, n := protowire.ConsumeTag(raw)
	if n < 0 || num != 1 || typ != protowire.VarintType {
		return 0, false
	}
	v, m := protowire.ConsumeVarint(raw[n:])
	return v, m > 0
}

func secondProtoVarintField2(raw []byte) (uint64, bool) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return 0, false
		}
		raw = raw[n:]
		switch typ {
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return 0, false
			}
			if num == 2 {
				return v, true
			}
			raw = raw[m:]
		case protowire.BytesType:
			_, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return 0, false
			}
			raw = raw[m:]
		default:
			return 0, false
		}
	}
	return 0, false
}

func TestDesktopClientProfileProtocolAndTerms(t *testing.T) {
	c, err := NewClient(AccountSource{
		ID:            "desktop-acc",
		Language:      "zh-CN,zh;q=0.9",
		Chrome:        158, // Must be overridden to 156 by ClientProfileDesktop
		ClientProfile: "windows",
		Cookies: []Cookie{
			{Name: "SAPISID", Value: "JUPVaDtut3FHc_Eq/Ar9GlsEsMYoAR-H3z", Domain: ".google.com", Path: "/"},
			{Name: "__Secure-1PAPISID", Value: "JUPVaDtut3FHc_Eq/Ar9GlsEsMYoAR-H3z", Domain: ".google.com", Path: "/"},
			{Name: "__Secure-3PAPISID", Value: "JUPVaDtut3FHc_Eq/Ar9GlsEsMYoAR-H3z", Domain: ".google.com", Path: "/"},
		},
	}, "", false)
	if err != nil {
		t.Fatalf("NewClient desktop failed: %v", err)
	}
	if c.ClientProfile() != ClientProfileDesktop || c.ChromeVersion() != 156 {
		t.Fatalf("expected desktop profile on Chromium 156, got profile=%q chrome=%d", c.ClientProfile(), c.ChromeVersion())
	}

	stub := &desktopStubClient{HttpClient: c.httpClient, sendDone: make(chan struct{})}
	c.httpClient = stub
	ctx := context.Background()
	if err := c.Init(ctx); err != nil {
		t.Fatalf("Init desktop failed: %v", err)
	}

	stub.mu.Lock()
	otCalls := stub.otCalls
	f6Payload := stub.f6Payload
	uvPayload := stub.uvPayload
	stub.mu.Unlock()

	if otCalls < 2 {
		t.Fatalf("expected otAQ7b retry after Desktop ToS 1040 acceptance, got %d calls", otCalls)
	}
	if f6Payload != "[null,13]" {
		t.Fatalf("expected Desktop F6qrid payload [null,13], got %q", f6Payload)
	}
	var uvArgs []any
	if err := json.Unmarshal([]byte(uvPayload), &uvArgs); err != nil {
		t.Fatalf("invalid UVb0T JSON %q: %v", uvPayload, err)
	}
	if len(uvArgs) != 14 || int(uvArgs[0].(float64)) != 31 || uvArgs[2] != "DESKTOP_TERMS_TOK" || int(uvArgs[13].(float64)) != 13 {
		t.Fatalf("unexpected Desktop UVb0T args: %#v", uvArgs)
	}

	var gotText string
	if err := c.Stream(ctx, GenerateRequest{Prompt: "ping"}, func(ev Event) error {
		if ev.Kind == EventText {
			gotText = ev.Snapshot
		}
		return nil
	}); err != nil {
		t.Fatalf("Stream desktop failed: %v", err)
	}
	if gotText != "Desktop OK" {
		t.Fatalf("unexpected reply %q", gotText)
	}
	if err := c.waitTelemetry(ctx); err != nil {
		t.Fatal(err)
	}

	stub.mu.Lock()
	reqs := append([]recordedTelemetryReq(nil), stub.requests...)
	stub.mu.Unlock()

	var checkedNav, checkedBatch, checkedHandshake, checkedSend, sawSourceJXP bool
	for _, r := range reqs {
		u, _ := url.Parse(r.URL)
		if u.Hostname() == "gemini.google.com" && u.Path == "/app" {
			checkedNav = true
			if ua := r.Headers.Get("user-agent"); !strings.Contains(ua, "GeminiWindowsApp/1.29.3 (prod)") {
				t.Fatalf("unexpected desktop UA: %q", ua)
			}
			if ch := r.Headers.Get("sec-ch-ua"); strings.Contains(ch, "Google Chrome") || !strings.Contains(ch, `"Chromium";v="156"`) {
				t.Fatalf("unexpected desktop sec-ch-ua: %q", ch)
			}
			for _, forbidden := range []string{"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-sec-ch-ua-not-a-border"} {
				if v := r.Headers.Get(forbidden); v != "" {
					t.Fatalf("desktop client must omit %s, got %q", forbidden, v)
				}
			}
		}
		if strings.Contains(u.Path, "/batchexecute") && u.Query().Get("rpcids") == "otAQ7b" {
			checkedBatch = true
			var ext []any
			if err := json.Unmarshal([]byte(r.Headers.Get("x-goog-ext-525001261-jspb")), &ext); err != nil || len(ext) == 0 || int(ext[0].(float64)) != 40 {
				t.Fatalf("expected requestSource=40 in x-goog-ext-525001261-jspb, got %s", r.Headers.Get("x-goog-ext-525001261-jspb"))
			}
			form, _ := url.ParseQuery(string(r.Body))
			if !strings.Contains(form.Get("f.req"), `"[40]"`) {
				t.Fatalf("expected otAQ7b payload [40], got %s", form.Get("f.req"))
			}
		}
		if u.Hostname() == "geminiweb-pa.clients6.google.com" && u.Query().Has("CVER") {
			checkedHandshake = true
			hh := u.Query().Get("$httpHeaders")
			for _, line := range strings.Split(hh, "\r\n") {
				if b64, ok := strings.CutPrefix(line, "x-goog-ext-525001261-bin:"); ok {
					raw, _ := base64.StdEncoding.DecodeString(b64)
					if src, ok := firstProtoVarintField1(raw); !ok || src != 40 {
						t.Fatalf("expected field 1 = 40 in 525001261-bin, got %d (ok=%v)", src, ok)
					}
				}
				if b64, ok := strings.CutPrefix(line, "x-goog-ext-525005358-bin:"); ok {
					raw, _ := base64.StdEncoding.DecodeString(b64)
					if src, ok := secondProtoVarintField2(raw); !ok || src != 40 {
						t.Fatalf("expected field 2 = 40 in 525005358-bin, got %d (ok=%v)", src, ok)
					}
				}
			}
		}
		if u.Hostname() == "geminiweb-pa.clients6.google.com" && r.Method == http.MethodPost && !u.Query().Has("CVER") && u.Query().Get("TYPE") != "terminate" {
			form, _ := url.ParseQuery(string(r.Body))
			if form.Get("ofs") == "0" && form.Get("req0___data__") != "" {
				checkedSend = true
				var msg0 any
				if err := json.Unmarshal([]byte(form.Get("req0___data__")), &msg0); err != nil {
					t.Fatal(err)
				}
				if src, ok := intAt(msg0, 0, 0, 0); !ok || src != 40 {
					t.Fatalf("expected req0[0][0][0] = 40, got %d (ok=%v)", src, ok)
				}
				if innerSrc, ok := intAt(msg0, 0, 7, 4, 0, 10); !ok || innerSrc != 40 {
					t.Fatalf("expected inner[10] = 40, got %d (ok=%v)", innerSrc, ok)
				}
				if bgSalt, ok := valueAt(msg0, 0, 7, 4, 0, 4); ok && bgSalt != nil {
					t.Fatalf("expected unpaired botguardSalt inner[4] to be nil when inner[3] is nil, got %#v", bgSalt)
				}
			}
		}
		if u.Hostname() == "play.google.com" && u.Path == "/log" {
			raw := r.Body
			if r.Headers.Get("content-encoding") == "gzip" {
				gr, _ := gzip.NewReader(strings.NewReader(string(raw)))
				raw, _ = io.ReadAll(gr)
				gr.Close()
			}
			if strings.Contains(string(raw), "SOURCE_JXP") {
				sawSourceJXP = true
			}
		}
	}
	if !checkedNav || !checkedBatch || !checkedHandshake || !checkedSend || !sawSourceJXP {
		t.Fatalf("missing protocol checks: nav=%v batch=%v hs=%v send=%v streamzJXP=%v",
			checkedNav, checkedBatch, checkedHandshake, checkedSend, sawSourceJXP)
	}
}

func protoStringField(raw []byte, target protowire.Number) (string, bool) {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return "", false
		}
		raw = raw[n:]
		switch typ {
		case protowire.VarintType:
			_, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				return "", false
			}
			raw = raw[m:]
		case protowire.BytesType:
			b, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return "", false
			}
			if num == target {
				return string(b), true
			}
			raw = raw[m:]
		default:
			return "", false
		}
	}
	return "", false
}

func TestPolicyRoutingVariantAndHeaderField26(t *testing.T) {
	payload := make([]any, 25)
	payload[0] = float64(3)
	row := make([]any, 20)
	row[0] = "e6fa609c3fa255c0"
	row[1] = "Neon"
	row[11] = "Neon"
	row[12] = "Deeper analysis"
	row[17] = float64(3)
	payload[15] = []any{row}

	makeOpt := func(level float64, label, rv string) []any {
		opt := make([]any, 14)
		opt[0] = level
		opt[1] = label
		if rv != "" {
			opt[13] = rv
		}
		return opt
	}
	header := make([]any, 16)
	header[1] = float64(3)
	header[4] = "Neon"
	header[12] = "Deeper analysis"
	payload[24] = []any{
		"neon_policy",
		[]any{
			[]any{
				header,
				[]any{
					makeOpt(float64(ThinkingLow), "Low", "rv-neon-low"),
					makeOpt(float64(ThinkingMedium), "Medium", "rv-neon-med"),
					makeOpt(float64(ThinkingHigh), "High", "rv-neon-high"),
				},
				nil,
				[]any{float64(1)},
			},
		},
	}

	catalog, err := parseModelCatalog(payload)
	if err != nil {
		t.Fatalf("parseModelCatalog failed: %v", err)
	}
	neon, err := catalog.Resolve("gemini-neon")
	if err != nil {
		t.Fatalf("Resolve gemini-neon failed: %v", err)
	}
	for lv, want := range map[ThinkingLevel]string{
		ThinkingLow:    "rv-neon-low",
		ThinkingMedium: "rv-neon-med",
		ThinkingHigh:   "rv-neon-high",
	} {
		raw := buildAccountModelHeaderWithSource(requestSourceJXP, clientFeatures, neon, "zh-CN", 0, 2, 0, lv, "cid", "boq_test", nil)
		got, ok := protoStringField(raw, 26)
		if !ok || got != want {
			t.Fatalf("level=%s expected proto field 26 = %q, got %q (ok=%v)", lv.String(), want, got, ok)
		}
	}
}

func TestStructuredThoughtStepsFallbackDecoding(t *testing.T) {
	cand := make([]any, 40)
	cand[0] = "rc_structured_1"
	cand[1] = []any{"Final answer"}
	cand[8] = []any{float64(PhaseComplete)}
	step1 := []any{[]any{"Analyzing zero-copy syscall path."}, nil, nil, nil, nil, "Inspecting kernel path"}
	step2 := []any{nil, nil, nil, nil, []any{"Comparing sendfile and splice."}, "Evaluating DMA"}
	cand[37] = []any{nil, []any{step1, step2}}

	payload := make([]any, 10)
	payload[1] = []any{"c_test", "r_test"}
	payload[4] = []any{cand}

	dec := NewFrameDecoder()
	st := NewConversationState()
	var gotThought, gotText string
	if err := dec.decodePayload(payload, st, func(ev Event) error {
		switch ev.Kind {
		case EventThought:
			gotThought = ev.Snapshot
		case EventText:
			gotText = ev.Snapshot
		}
		return nil
	}); err != nil {
		t.Fatalf("decodePayload failed: %v", err)
	}
	if !strings.Contains(gotThought, "Inspecting kernel path\nAnalyzing zero-copy syscall path.") ||
		!strings.Contains(gotThought, "Evaluating DMA\nComparing sendfile and splice.") {
		t.Fatalf("unexpected structured thought snapshot: %q", gotThought)
	}
	if gotText != "Final answer" {
		t.Fatalf("unexpected text snapshot: %q", gotText)
	}
}
