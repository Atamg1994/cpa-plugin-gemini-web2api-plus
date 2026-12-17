package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	http "github.com/bogdanfinn/fhttp"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// endpointRotateCookies is the cookie rotation API called by the rotation page script.
	endpointRotateCookies = "https://accounts.google.com/RotateCookies"
	// endpointRotateCookiesPage is the cookie rotation page embedded in the Gemini Web home page.
	endpointRotateCookiesPage = "https://accounts.google.com/RotateCookiesPage?og_pid=658&rot=3&origin=https%3A%2F%2Fgemini.google.com&exp_id=0"
	// defaultRotationInterval is the rotation interval used before parameters are fetched from the rotation page.
	defaultRotationInterval = 600 * time.Second
	// minRotationInterval is the minimum rotation interval accepted from the rotation page.
	minRotationInterval = 60 * time.Second
	// endpointListAccounts is the endpoint used by Chrome to read account sign-in state from cookies.
	endpointListAccounts = "https://accounts.google.com/ListAccounts?gpsia=1&source=ChromiumBrowser&json=standard&laf=b64bin"
)

// rotationInitPattern matches init(sessionValue, og_pid, field3, field4, intervalSeconds) in the rotation page script.
var rotationInitPattern = regexp.MustCompile(`init\('(-?\d+)',\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)\s*\)`)

// rotationPageHeaderOrder is the header order used by Chrome stable to load the rotation page iframe.
var rotationPageHeaderOrder = []string{
	"sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-full-version", "sec-ch-ua-arch",
	"sec-ch-ua-platform", "sec-ch-ua-platform-version", "sec-ch-ua-model", "sec-ch-ua-bitness",
	"sec-ch-ua-wow64", "sec-ch-ua-full-version-list", "sec-ch-ua-form-factors",
	"upgrade-insecure-requests", "user-agent", "accept",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// rotateHeaderOrder is the header order used by Chrome stable for RotateCookies requests from the rotation page.
var rotateHeaderOrder = []string{
	"content-length", "pragma", "cache-control", "sec-ch-ua-full-version-list", "sec-ch-ua-platform",
	"sec-ch-ua", "sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "sec-ch-ua-form-factors",
	"sec-ch-ua-wow64", "sec-ch-ua-arch", "sec-ch-ua-full-version", "user-agent", "content-type",
	"sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// listAccountsHeaderOrder is the header order used by Chrome stable for ListAccounts requests.
var listAccountsHeaderOrder = []string{
	"content-length", "origin", "content-type", "sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest",
	"user-agent", "accept-encoding", "accept-language", "cookie", "priority",
}

// cookieRotation holds the RotateCookies request body and current rotation interval from rotation page init().
type cookieRotation struct {
	body     string
	interval time.Duration
}

// CookieRotator rotates cookies for an account using the Gemini Web rotation page; intended for single-caller use at a time.
type CookieRotator struct {
	client       *Client
	rotation     *cookieRotation
	nextRotateAt time.Time
	// rotated indicates at least one rotation has run; the first cycle immediately follows startup/recovery initialization, so account state is not reloaded if the session is valid.
	rotated bool
}

// NewCookieRotator creates a CookieRotator for an account.
func NewCookieRotator(client *Client) *CookieRotator {
	return &CookieRotator{client: client}
}

// Rotate rotates __Secure-1PSIDTS, verifies session validity via ListAccounts, reloads account state after releasing the request slot, and returns the wait duration until the next rotation; if the session expired and refresh materials exist, it refreshes and reloads within the request slot.
func (r *CookieRotator) Rotate(ctx context.Context) (time.Duration, error) {
	reload, wait, err := r.rotateSession(ctx)
	if err == nil && reload {
		err = r.client.reload(ctx)
	}
	return wait, err
}

// rotateSession refreshes device-bound and rotation-page cookies according to their respective expirations inside the account request slot, renewing and reloading if the session expired, and returns whether account state should be reloaded plus the next wait duration.
func (r *CookieRotator) rotateSession(ctx context.Context) (bool, time.Duration, error) {
	c := r.client
	release, err := c.AcquireRequest(ctx)
	if err != nil {
		return false, r.interval(), err
	}
	defer release()

	var boundWait time.Duration
	if c.rotateBound != nil {
		if boundWait, err = c.rotateBound(ctx, c.cookieSnapshot, c.sendBound); err != nil {
			return false, max(boundWait, minRotationInterval), err
		}
	}
	now := time.Now()
	if !r.nextRotateAt.IsZero() && now.Before(r.nextRotateAt) {
		wait := r.nextRotateAt.Sub(now)
		if boundWait > 0 && boundWait < wait {
			wait = boundWait
		}
		return false, max(wait, minRotationInterval), nil
	}

	first := !r.rotated
	r.rotated = true
	version := c.cookieVersion.Load()
	err = r.rotate(ctx)
	if err == nil {
		wait := r.scheduleNext(time.Now(), boundWait)
		listed, signedIn, err := c.listAccountsSignedIn(ctx)
		if err != nil {
			return false, wait, err
		}
		if signedIn || !listed {
			return !first, wait, nil
		}
		if c.refresh == nil {
			return false, wait, retryableProtocolError(ErrSignedOut.Error(), ErrSignedOut)
		}
	} else if !isAuthenticationError(err) || c.refresh == nil {
		return false, r.scheduleNext(time.Now(), boundWait), err
	}
	if err := c.refreshCookies(ctx, version); err != nil {
		return false, r.scheduleNext(time.Now(), boundWait), err
	}
	r.rotation = nil
	return false, r.scheduleNext(time.Now(), boundWait), c.reload(ctx)
}

// scheduleNext returns the wait duration before the next rotation; when the device-bound cookie expires before the rotation-page interval, it records the rotation-page due time and returns the bound-cookie wait.
func (r *CookieRotator) scheduleNext(now time.Time, boundWait time.Duration) time.Duration {
	interval := r.interval()
	if boundWait > 0 && boundWait < interval {
		r.nextRotateAt = now.Add(interval)
		return max(boundWait, minRotationInterval)
	}
	r.nextRotateAt = time.Time{}
	return interval
}

// reload refreshes the home page, model catalog, preferences, and usage so catalog, preferences, and context window track account changes, preserving the previous bootstrap on failure.
func (c *Client) reload(ctx context.Context) error {
	if err := c.init(ctx, false); err != nil {
		return err
	}
	if _, err := c.FetchUsage(ctx); err != nil && !errors.Is(err, ErrUsageUnavailable) {
		return err
	}
	return nil
}

// interval returns the current rotation interval, or the default interval before rotation page parameters have been loaded.
func (r *CookieRotator) interval() time.Duration {
	if r.rotation == nil {
		return defaultRotationInterval
	}
	return r.rotation.interval
}

// rotate loads the rotation page on the first rotation or after renewal, then sends RotateCookies and updates the interval from the response.
func (r *CookieRotator) rotate(ctx context.Context) error {
	c := r.client
	if r.rotation == nil {
		rotation, err := c.loadRotationPage(ctx)
		if err != nil {
			return err
		}
		r.rotation = &rotation
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointRotateCookies, strings.NewReader(r.rotation.body))
	if err != nil {
		return err
	}
	c.applyChromeHeaders(req, true)
	req.Header.Set("pragma", "no-cache")
	req.Header.Set("cache-control", "no-cache")
	req.Header.Set("content-type", "application/json")
	req.Header.Set("accept", "*/*")
	req.Header.Set("origin", "https://accounts.google.com")
	req.Header.Set("sec-fetch-site", "same-origin")
	req.Header.Set("sec-fetch-mode", "same-origin")
	req.Header.Set("sec-fetch-dest", "empty")
	req.Header.Set("referer", endpointRotateCookiesPage)
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("priority", "u=1, i")
	req.Header[http.HeaderOrderKey] = rotateHeaderOrder
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
	body, err := c.doRotationRequest(req, "refreshing sign-in cookies")
	if err != nil {
		return err
	}
	if interval, ok := rotationInterval(body); ok {
		r.rotation.interval = interval
	}
	return nil
}

// loadRotationPage loads the rotation page as an iframe navigation and parses init parameters.
func (c *Client) loadRotationPage(ctx context.Context) (cookieRotation, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpointRotateCookiesPage, nil)
	if err != nil {
		return cookieRotation{}, err
	}
	c.applyChromeHeaders(req, true)
	req.Header.Set("upgrade-insecure-requests", "1")
	req.Header.Set("accept", c.chromeBuild().accept)
	req.Header.Set("sec-fetch-site", "same-site")
	req.Header.Set("sec-fetch-mode", "navigate")
	req.Header.Set("sec-fetch-dest", "iframe")
	req.Header.Set("referer", "https://gemini.google.com/")
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("priority", "u=0, i")
	req.Header[http.HeaderOrderKey] = rotationPageHeaderOrder
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
	body, err := c.doRotationRequest(req, "opening cookie rotation page")
	if err != nil {
		return cookieRotation{}, err
	}
	match := rotationInitPattern.FindSubmatch(body)
	if match == nil {
		return cookieRotation{}, retryableProtocolError("cookie rotation page is missing init parameters", nil)
	}
	fields := make([]any, 4)
	fields[1] = string(match[1])
	for index, slot := range []int{0, 2, 3} {
		value, _ := strconv.ParseFloat(string(match[index+2]), 64)
		if value != 0 {
			fields[slot] = int64(value)
		}
	}
	for len(fields) > 0 && fields[len(fields)-1] == nil {
		fields = fields[:len(fields)-1]
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return cookieRotation{}, err
	}
	seconds, _ := strconv.ParseFloat(string(match[5]), 64)
	return cookieRotation{body: string(encoded), interval: max(time.Duration(seconds)*time.Second, minRotationInterval)}, nil
}

// doRotationRequest sends a rotation or ListAccounts request, absorbs response cookies, and returns the HTTP 200 body.
func (c *Client) doRotationRequest(req *http.Request, operation string) ([]byte, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, transportProtocolError(operation, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, transportProtocolError(operation, err)
	}
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, responseStatusError(resp, operation)
	}
	return body, nil
}

// sendBound sends a device-bound session refresh request using the account's client, persists response cookies, and returns status code and headers; returns ErrCaptcha on captcha redirect.
func (c *Client) sendBound(req *http.Request) (int, http.Header, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, transportProtocolError("refreshing device-bound session", err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0, nil, transportProtocolError("refreshing device-bound session", err)
	}
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		return resp.StatusCode, resp.Header, err
	}
	if resp.StatusCode >= http.StatusMultipleChoices && resp.StatusCode < http.StatusBadRequest {
		if statusErr := responseStatusError(resp, "refreshing device-bound session"); errors.Is(statusErr, ErrCaptcha) {
			return resp.StatusCode, resp.Header, statusErr
		}
	}
	return resp.StatusCode, resp.Header, nil
}

// listAccountsSignedIn queries ListAccounts like Chrome to report whether accounts are listed and whether the target account's cookie session is valid.
func (c *Client) listAccountsSignedIn(ctx context.Context) (bool, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointListAccounts, strings.NewReader(" "))
	if err != nil {
		return false, false, err
	}
	req.Header.Set("origin", "https://www.google.com")
	req.Header.Set("content-type", "application/x-www-form-urlencoded")
	req.Header.Set("sec-fetch-site", "none")
	req.Header.Set("sec-fetch-mode", "no-cors")
	req.Header.Set("sec-fetch-dest", "empty")
	req.Header.Set("user-agent", ChromeUserAgent(c.chromeBuild().major))
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("accept-language", c.language)
	req.Header.Set("priority", "u=4, i")
	req.Header[http.HeaderOrderKey] = listAccountsHeaderOrder
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
	body, err := c.doRotationRequest(req, "listing accounts from cookies")
	if err != nil {
		return false, false, err
	}
	return parseListAccounts(body, c.authUser)
}

// parseListAccounts decodes the b64bin ListAccounts response and reports whether any account is listed and whether the index-th account session is valid (field 9 == 1 and field 14 != 1).
func parseListAccounts(body []byte, index int) (bool, bool, error) {
	data, err := base64.StdEncoding.DecodeString(string(bytes.TrimSpace(body)))
	if err != nil {
		return false, false, fmt.Errorf("parse account list from cookies: %w", err)
	}
	var account []byte
	for position := 0; len(data) > 0; {
		number, kind, size := protowire.ConsumeTag(data)
		if size < 0 {
			return false, false, fmt.Errorf("parse account list from cookies: %w", protowire.ParseError(size))
		}
		data = data[size:]
		size = protowire.ConsumeFieldValue(number, kind, data)
		if size < 0 {
			return false, false, fmt.Errorf("parse account list from cookies: %w", protowire.ParseError(size))
		}
		if number == 1 && kind == protowire.BytesType {
			if position == index {
				account, _ = protowire.ConsumeBytes(data)
				break
			}
			position++
		}
		data = data[size:]
	}
	if account == nil {
		return false, false, nil
	}
	fields, err := protoFields(account)
	if err != nil {
		return false, false, fmt.Errorf("parse account from cookies: %w", err)
	}
	return true, fields[9] == uint64(1) && fields[14] != uint64(1), nil
}

// protoFields returns the first value for each protobuf field number (uint64 for varints, raw bytes for length-delimited fields).
func protoFields(data []byte) (map[protowire.Number]any, error) {
	fields := map[protowire.Number]any{}
	for len(data) > 0 {
		number, kind, size := protowire.ConsumeTag(data)
		if size < 0 {
			return nil, protowire.ParseError(size)
		}
		data = data[size:]
		size = protowire.ConsumeFieldValue(number, kind, data)
		if size < 0 {
			return nil, protowire.ParseError(size)
		}
		if _, seen := fields[number]; !seen {
			switch kind {
			case protowire.VarintType:
				fields[number], _ = protowire.ConsumeVarint(data)
			case protowire.BytesType:
				fields[number], _ = protowire.ConsumeBytes(data)
			}
		}
		data = data[size:]
	}
	return fields, nil
}

// rotationInterval extracts the identity.hfcr seconds value from the RotateCookies response.
func rotationInterval(body []byte) (time.Duration, bool) {
	body = bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(body), []byte(")]}'")))
	var entries [][]any
	if err := json.Unmarshal(body, &entries); err != nil {
		return 0, false
	}
	for _, entry := range entries {
		if len(entry) == 2 && entry[0] == "identity.hfcr" {
			if seconds, ok := entry[1].(float64); ok {
				return max(time.Duration(seconds)*time.Second, minRotationInterval), true
			}
		}
	}
	return 0, false
}
