package gemini

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	http "github.com/bogdanfinn/fhttp"
)

const (
	pathProcessFile = "/_/BardChatUi/data/assistant.lamda.BardFrontendService/ProcessFile"
	uploadTenantID  = "bard-storage"
)

// uploadStartHeaderOrder is the header order used by Chrome stable when starting a resumable upload.
var uploadStartHeaderOrder = []string{
	"content-length", "sec-ch-ua-full-version-list", "sec-ch-ua-platform", "sec-ch-ua",
	"sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "sec-ch-ua-form-factors",
	"sec-ch-ua-wow64", "x-goog-upload-protocol", "sec-ch-ua-arch", "sec-ch-ua-full-version",
	"content-type", "x-goog-upload-header-content-length", "push-id", "x-client-pctx",
	"x-goog-upload-command", "user-agent", "x-tenant-id", "sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// uploadFinalizeHeaderOrder is the header order used by Chrome stable when writing file data and finalizing an upload.
var uploadFinalizeHeaderOrder = []string{
	"content-length", "sec-ch-ua-full-version-list", "sec-ch-ua-platform", "sec-ch-ua",
	"sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "sec-ch-ua-form-factors",
	"sec-ch-ua-wow64", "sec-ch-ua-arch", "sec-ch-ua-full-version", "content-type",
	"push-id", "x-client-pctx", "x-goog-upload-command", "x-goog-upload-offset", "x-tenant-id",
	"user-agent", "sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// processFileHeaderOrder is the header order used by Chrome stable for ProcessFile XHR requests.
var processFileHeaderOrder = []string{
	"content-length", "sec-ch-ua-full-version-list", "sec-ch-ua-platform", "x-goog-ext-525001261-jspb",
	"sec-ch-ua", "sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "x-same-domain",
	"sec-ch-ua-wow64", "sec-ch-ua-form-factors", "sec-ch-ua-arch", "sec-ch-ua-full-version",
	"user-agent", "content-type", "sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// acceptUploadTerms records the upload terms acceptance timestamp in account preferences when the previous acceptance has exceeded the validity window.
func (c *Client) acceptUploadTerms(ctx context.Context, bootstrap *Bootstrap, model Model, level ThinkingLevel) error {
	acceptedAt, _ := bootstrap.Preferences.Field(preferenceUploadTerms).(float64)
	now := time.Now()
	if bootstrap.UploadTermsWindow == 0 || time.Unix(int64(acceptedAt), 0).Add(bootstrap.UploadTermsWindow).After(now) {
		return nil
	}
	message := make([]any, preferenceUploadTerms)
	message[preferenceUploadTerms-1] = now.Unix()
	request, err := json.Marshal([]any{message, nil, []int{preferenceUploadTerms}})
	if err != nil {
		return err
	}
	if _, err := c.batchExecute(ctx, *bootstrap, batchRequest{
		rpcID: "L5adhe", payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: model.Mode, variant: model.Variant, level: level,
	}); err != nil {
		return err
	}
	updatedPrefs := bootstrap.Preferences.with(preferenceUploadTerms, float64(now.Unix()))
	bootstrap.Preferences = updatedPrefs
	c.bootstrapMu.Lock()
	if c.bootstrap != nil {
		c.bootstrap.Preferences = c.bootstrap.Preferences.with(preferenceUploadTerms, float64(now.Unix()))
	}
	c.bootstrapMu.Unlock()
	return nil
}

// uploadLimit is the maximum number of attachments uploaded per request, matching the Gemini Web limit.
const uploadLimit = 10

// uploadFile uploads attachment content via the web resumable upload protocol and returns FileData with upload path and MIME type.
func (c *Client) uploadFile(ctx context.Context, bootstrap Bootstrap, file FileData) (FileData, error) {
	data, filename := file.Data, file.FileName
	mimeType := uploadMIME(file.MimeType, data)

	startURL := bootstrap.UploadURL
	if c.authUser > 0 {
		if parsed, parseErr := url.Parse(startURL); parseErr == nil {
			q := parsed.Query()
			q.Set("authuser", strconv.Itoa(c.authUser))
			parsed.RawQuery = q.Encode()
			startURL = parsed.String()
		} else {
			sep := "?"
			if strings.Contains(startURL, "?") {
				sep = "&"
			}
			startURL += fmt.Sprintf("%sauthuser=%d", sep, c.authUser)
		}
	}
	start, err := http.NewRequestWithContext(ctx, http.MethodPost, startURL, strings.NewReader("File name: "+filename))
	if err != nil {
		return FileData{}, err
	}
	c.applyUploadHeaders(start, bootstrap, uploadStartHeaderOrder)
	start.Header.Set("content-type", "application/x-www-form-urlencoded;charset=UTF-8")
	start.Header.Set("x-goog-upload-protocol", "resumable")
	start.Header.Set("x-goog-upload-command", "start")
	start.Header.Set("x-goog-upload-header-content-length", fmt.Sprintf("%d", len(data)))
	resp, err := c.doUpload(start)
	if err != nil {
		return FileData{}, err
	}
	resp.Body.Close()
	uploadURL := resp.Header.Get("x-goog-upload-url")
	if uploadURL == "" {
		return FileData{}, retryableProtocolError("Gemini Web did not return an upload URL", nil)
	}

	finalize, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, bytes.NewReader(data))
	if err != nil {
		return FileData{}, err
	}
	c.applyUploadHeaders(finalize, bootstrap, uploadFinalizeHeaderOrder)
	finalize.Header.Set("content-type", "application/x-www-form-urlencoded;charset=utf-8")
	finalize.Header.Set("x-goog-upload-command", "upload, finalize")
	finalize.Header.Set("x-goog-upload-offset", "0")
	resp, err = c.doUpload(finalize)
	if err != nil {
		return FileData{}, err
	}
	defer resp.Body.Close()
	path, err := io.ReadAll(resp.Body)
	if err != nil {
		return FileData{}, retryableProtocolError("failed to read attachment upload response", err)
	}
	return FileData{URL: strings.TrimSpace(string(path)), FileName: filename, MimeType: mimeType}, nil
}

// audioMIMEAliases maps legacy and sniffed audio MIME types to the standard values Chrome reports when selecting files.
var audioMIMEAliases = map[string]string{"audio/wave": "audio/wav", "audio/x-wav": "audio/wav", "audio/x-flac": "audio/flac", "audio/x-aac": "audio/aac", "audio/mp3": "audio/mpeg"}

// uploadMIME returns the MIME type for registering an attachment: sniffs content if undeclared, normalizes legacy audio MIME types, and falls back to text/plain for text content whose type is neither text/* nor application/json.
func uploadMIME(declared string, data []byte) string {
	mimeType, _, _ := strings.Cut(cmp.Or(declared, http.DetectContentType(data)), ";")
	mimeType = cmp.Or(audioMIMEAliases[mimeType], mimeType)
	if strings.HasPrefix(mimeType, "text/") || mimeType == "application/json" || !textContent(data) {
		return mimeType
	}
	return "text/plain"
}

// textContent reports whether the first 512 bytes are valid UTF-8 text without binary control bytes, ignoring an incomplete trailing rune at the 512-byte boundary.
func textContent(data []byte) bool {
	head := data[:min(len(data), 512)]
	valid := utf8.Valid(head)
	for cut := 1; !valid && len(head) == 512 && cut < utf8.UTFMax; cut++ {
		valid = utf8.Valid(head[:len(head)-cut])
	}
	return valid && strings.HasPrefix(http.DetectContentType(head), "text/")
}

// applyUploadHeaders sets cross-site XHR headers and upload tenant identifier for requests to the upload service.
func (c *Client) applyUploadHeaders(req *http.Request, bootstrap Bootstrap, order []string) {
	c.applyChromeHeaders(req, true)
	req.Header.Set("accept", "*/*")
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("origin", "https://gemini.google.com")
	req.Header.Set("referer", "https://gemini.google.com/")
	req.Header.Set("sec-fetch-site", "same-site")
	req.Header.Set("sec-fetch-mode", "cors")
	req.Header.Set("sec-fetch-dest", "empty")
	req.Header.Set("priority", "u=1, i")
	req.Header.Set("push-id", bootstrap.UploadPushID)
	req.Header.Set("x-client-pctx", bootstrap.UploadClientContext)
	req.Header.Set("x-tenant-id", uploadTenantID)
	req.Header[http.HeaderOrderKey] = order
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
}

// doUpload sends a single upload step request and absorbs cookies, returning a protocol error on non-200 status.
func (c *Client) doUpload(req *http.Request) (*http.Response, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, transportProtocolError("uploading attachment", err)
	}
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		resp.Body.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, responseStatusError(resp, "uploading attachment")
	}
	return resp, nil
}

// processFile registers an uploaded attachment via ProcessFile and returns the file ID referenced by generate requests.
func (c *Client) processFile(ctx context.Context, bootstrap Bootstrap, model Model, level ThinkingLevel, file FileData) (string, error) {
	src := c.requestSource()
	inner, err := pageJSON([]any{
		[]any{[]any{file.URL, nil, 1, file.MimeType}, file.FileName, nil, nil, nil, nil, nil, nil, []any{0}},
		nil, src, []any{bootstrap.Language},
	})
	if err != nil {
		return "", err
	}
	outer, err := pageJSON([]any{nil, inner})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.pageURL(pathProcessFile), strings.NewReader(protocolForm(outer, bootstrap.SNlM0e)))
	if err != nil {
		return "", err
	}
	req.URL.RawQuery = c.frontendQuery(bootstrap, bootstrap.Language)
	c.applyXHRHeaders(req)
	req.Header[http.HeaderOrderKey] = processFileHeaderOrder
	header, err := json.Marshal(withVariantAndTimezone([]any{
		src, nil, nil, nil, model.Hash, nil, bootstrap.Language, nil, c.features(), nil, nil, nil, nil, nil, model.Mode, int(level), c.clientID,
		[]string{bootstrap.BL},
	}, model.Variant))
	if err != nil {
		return "", err
	}
	req.Header.Set("x-goog-ext-525001261-jspb", string(header))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", transportProtocolError("processing attachment", err)
	}
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		resp.Body.Close()
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", responseStatusError(resp, "processing attachment")
	}
	missing := retryableProtocolError("Gemini Web did not return an attachment ID from ProcessFile", nil)
	payload, err := rpcPayload(resp.Body, "", func(record []any) error {
		if record == nil {
			return missing
		}
		return rpcStatusError("processing attachment", record)
	})
	if err != nil {
		return "", err
	}
	fileID, _ := stringAt(payload, 3, 0)
	if fileID == "" {
		return "", missing
	}
	return fileID, nil
}
