package gemini

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	http "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

const (
	geminiOrigin = "https://gemini.google.com"
	pathInit     = "/app"
	pathBatch    = "/_/BardChatUi/data/batchexecute"
)

// Client is a Gemini Web protocol client bound to a single account identity.
type Client struct {
	httpClient tls_client.HttpClient
	// mediaClient fetches remote media URLs in requests using the account's request identity and proxy without account cookies.
	mediaClient tls_client.HttpClient
	accountID   string
	language    string
	// chrome is the Chrome build bound to the account.
	chrome      *chromeBuild
	clientID    string
	saveHistory bool
	// guest indicates an unauthenticated guest session.
	guest bool
	// reqSeq is the allocated _reqid sequence number, and reqBase is the local seconds-of-day when the first request was created.
	reqSeq      atomic.Int64
	reqBaseOnce sync.Once
	reqBase     int64
	// timer tracks page timing for slot 19 of the model extension header.
	timer       pageTimer
	requestSlot *semaphore.Weighted
	// yieldSlot limits how many requests on the same account may yield their request slot concurrently.
	yieldSlot *semaphore.Weighted
	// concurrency is the number of request slots.
	concurrency int
	busy        atomic.Int32
	// releaseHook is invoked after a request slot is released, set by the account pool.
	releaseHook atomic.Pointer[func()]
	usage       atomic.Pointer[UsageInfo]
	// abuse holds the account restriction status read during the most recent initialization.
	abuse atomic.Pointer[AbuseStatus]
	// authUser is the account index in multi-account cookies, and pathPrefix is its /u/N prefix in web paths (0 and empty for the default account).
	authUser   int
	pathPrefix string

	bootstrapMu sync.RWMutex
	bootstrap   *Bootstrap

	cookieMu    sync.Mutex
	cookies     map[string]Cookie
	save        func([]Cookie) error
	refresh     func(context.Context) ([]Cookie, error)
	rotateBound func(context.Context, func() []Cookie, func(*http.Request) (int, http.Header, error)) (time.Duration, error)
	refreshSlot *semaphore.Weighted
	// cookieVersion counts successful refreshes; read before issuing a request and compared on refresh to reuse a concurrent refresh.
	cookieVersion atomic.Uint64
}

// ContextWindow returns the web input context window for the account's plan tier.
func (c *Client) ContextWindow() int {
	if c.guest {
		return guestContextWindow
	}
	return usageContextWindow(c.Tier())
}

// Busy reports whether all request slots for this account are occupied.
func (c *Client) Busy() bool {
	return int(c.busy.Load()) >= c.concurrency
}

// Pending returns the number of requests holding or waiting for an account request slot.
func (c *Client) Pending() int {
	return int(c.busy.Load())
}

// CachedUsage returns the most recently fetched Gemini Web usage, or nil if not yet fetched.
func (c *Client) CachedUsage() *UsageInfo {
	return c.usage.Load()
}

// slotYieldContextKey is the context key for the request slot yield coordinator.
type slotYieldContextKey struct{}

// SlotYieldController coordinates outer timeout slot yielding with inner background polling yielding to prevent double-releasing a slot.
type SlotYieldController func() (restore func(), alreadyReleased bool)

// WithSlotYieldController binds a slot yield controller to ctx.
func WithSlotYieldController(ctx context.Context, ctrl SlotYieldController) context.Context {
	return context.WithValue(ctx, slotYieldContextKey{}, ctrl)
}

// AcquireRequest acquires a request slot until the full upstream request chain finishes, yielding during background generation polling.
func (c *Client) AcquireRequest(ctx context.Context) (func(), error) {
	c.busy.Add(1)
	if err := c.requestSlot.Acquire(ctx, 1); err != nil {
		c.busy.Add(-1)
		return nil, err
	}
	return c.releaseRequest, nil
}

// TryAcquireRequest acquires an idle request slot if available and returns a release function.
func (c *Client) TryAcquireRequest() (func(), bool) {
	if !c.requestSlot.TryAcquire(1) {
		return nil, false
	}
	c.busy.Add(1)
	return c.releaseRequest, true
}

// YieldRequest acquires the single slot-yield token for this account (at most one request may yield at a time) and returns a release function.
func (c *Client) YieldRequest() (func(), bool) {
	if !c.yieldSlot.TryAcquire(1) {
		return nil, false
	}
	return func() { c.yieldSlot.Release(1) }, true
}

// SetReleaseHook sets the callback invoked when a request slot is released.
func (c *Client) SetReleaseHook(hook func()) {
	c.releaseHook.Store(&hook)
}

// releaseRequest releases one request slot.
func (c *Client) releaseRequest() {
	c.requestSlot.Release(1)
	c.busy.Add(-1)
	c.notifyRelease()
}

// notifyRelease invokes the release hook set by the account pool.
func (c *Client) notifyRelease() {
	if hook := c.releaseHook.Load(); hook != nil {
		(*hook)()
	}
}

// NewClient creates an account client with fixed cookies, proxy, and language.
func NewClient(source AccountSource, proxyURL string, saveHistory bool) (*Client, error) {
	language := strings.TrimSpace(source.Language)
	if language == "" {
		language = defaultLanguage
	}
	concurrency := max(source.Concurrency, 1)
	chrome, err := chromeBuildFor(source.Chrome)
	if err != nil {
		return nil, err
	}
	httpClient, err := chrome.httpClient(upstreamIdleTimeout, tls_client.WithProxyUrl(proxyURL))
	if err != nil {
		return nil, fmt.Errorf("create HTTP client: %w", err)
	}
	mediaClient, err := newMediaClient(upstreamIdleTimeout, proxyURL, chrome.major)
	if err != nil {
		return nil, fmt.Errorf("create media HTTP client: %w", err)
	}
	clientID, err := newProtocolID()
	if err != nil {
		return nil, err
	}
	client := &Client{
		httpClient:  httpClient,
		mediaClient: mediaClient,
		accountID:   source.ID,
		language:    language,
		chrome:      chrome,
		clientID:    clientID,
		saveHistory: saveHistory,
		requestSlot: semaphore.NewWeighted(int64(concurrency)),
		yieldSlot:   semaphore.NewWeighted(1),
		concurrency: concurrency,
		refreshSlot: semaphore.NewWeighted(1),
		cookies:     make(map[string]Cookie, len(source.Cookies)),
		save:        source.Save,
		refresh:     source.Refresh,
		rotateBound: source.RotateBound,
		timer:       pageTimer{origin: time.Now()},
	}
	if source.AuthUser > 0 {
		client.authUser = source.AuthUser
		client.pathPrefix = fmt.Sprintf("/u/%d", source.AuthUser)
	}
	if err := client.replaceCookies(source.Cookies); err != nil {
		return nil, err
	}
	return client, nil
}

// GuestID is the ID used for guest sessions in the account pool, logs, and ledger.
const GuestID = "guest"

// MaxPromptLength is the character limit of the web input box in advanced mode; upstream returns no candidates for longer prompts.
const MaxPromptLength = 1_000_000

// LongPromptInstruction is the prompt text used when an oversized prompt is attached as message.txt.
const LongPromptInstruction = "The complete input for this turn is in the attached message.txt. Treat its content as the user's message and respond to it directly."

// ErrGuestAttachments indicates a request with attachments landed on a guest session, where all web upload entry points are disabled.
var ErrGuestAttachments = &ProtocolError{HTTPStatus: 503, Message: "guest sessions cannot upload attachments; a signed-in account is required"}

// guestContextWindow is the web input window for guest sessions, matching the free tier.
const guestContextWindow = 32 * 1024

// NewGuestClient creates a client that accesses Gemini Web as an unauthenticated guest session.
func NewGuestClient(proxyURL string, concurrency int) (*Client, error) {
	client, err := NewClient(AccountSource{ID: GuestID, Concurrency: concurrency}, proxyURL, false)
	if err != nil {
		return nil, err
	}
	client.guest = true
	return client, nil
}

// Guest reports whether the client is an unauthenticated guest session.
func (c *Client) Guest() bool {
	return c.guest
}

// features returns the feature IDs declared in slot 8 of the extension header for this session type.
func (c *Client) features() []int {
	if c.guest {
		return guestClientFeatures
	}
	return clientFeatures
}

// tierCode returns the account tier code for the generate request model header: preferring the usage endpoint, falling back to otAQ7b catalog tier, or 1 (free) for guests.
func (c *Client) tierCode() int {
	if c.guest {
		return 1
	}
	if usage := c.usage.Load(); usage != nil {
		return usage.TierCode
	}
	if bootstrap, err := c.bootstrapSnapshot(); err == nil {
		return bootstrap.AccountTier.TierCode
	}
	return 0
}

// maxNavigationHops is the redirect limit for home page navigation, matching Chrome.
const maxNavigationHops = 20

// navigate opens target with Chrome address-bar navigation and follows redirects per followsRedirect, returning the final response while persisting Set-Cookie headers along the way; other redirects are returned verbatim.
func (c *Client) navigate(ctx context.Context, target string) (*http.Response, error) {
	for hop := 0; ; hop++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, err
		}
		c.applyNavigationHeaders(req)
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, transportProtocolError("opening Gemini page", err)
		}
		location, err := resp.Location()
		if err != nil || hop == maxNavigationHops || !followsRedirect(req.URL, location) {
			return resp, nil
		}
		resp.Body.Close()
		if err := c.absorbResponseCookies(req.URL, resp); err != nil {
			return nil, err
		}
		target = location.String()
	}
}

// followsRedirect determines whether home page navigation follows a redirect from from to to: OSID round-trips between Gemini and accounts.google.com and intra-Gemini redirects preserving the /u/N prefix are followed;
// redirects to accounts.google.com sign-in pages, /u/N redirects dropping the prefix, and other hosts (including /sorry captcha pages) are not followed.
func followsRedirect(from *url.URL, to *url.URL) bool {
	gemini := strings.TrimPrefix(geminiOrigin, "https://")
	switch {
	case from.Hostname() == gemini && to.Hostname() == gemini:
		index, _, _ := strings.Cut(strings.TrimPrefix(from.Path, "/u/"), "/")
		return !strings.HasPrefix(from.Path, "/u/") || strings.HasPrefix(to.Path, "/u/"+index+"/")
	case from.Hostname() == gemini:
		return to.Hostname() == "accounts.google.com"
	case from.Hostname() == "accounts.google.com":
		return to.Hostname() == gemini
	}
	return false
}

// Init refreshes dynamic home page parameters and fetches the account's model catalog and preferences.
func (c *Client) Init(ctx context.Context) error {
	return c.init(ctx, true)
}

func (c *Client) init(ctx context.Context, allowRefresh bool) error {
	version := c.cookieVersion.Load()
	resp, err := c.navigate(ctx, c.pageURL(pathInit))
	if err != nil {
		return err
	}
	req := resp.Request
	if resp.StatusCode != http.StatusOK {
		protocolErr := responseStatusError(resp, "opening Gemini page")
		if allowRefresh && renewable(protocolErr) && c.refresh != nil {
			resp.Body.Close()
			if err := c.refreshCookies(ctx, version); err != nil {
				return err
			}
			return c.init(ctx, false)
		}
		resp.Body.Close()
		return protocolErr
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return transportProtocolError("opening Gemini page", err)
	}
	bootstrap, err := parseBootstrap(string(body))
	if err == nil && bootstrap.SNlM0e == "" && !c.guest {
		err = errBootstrapSignedOut
	}
	if err != nil {
		if errors.Is(err, errBootstrapSignedOut) {
			if allowRefresh && c.refresh != nil {
				if err := c.refreshCookies(ctx, version); err != nil {
					return err
				}
				return c.init(ctx, false)
			}
			return retryableProtocolError(ErrSignedOut.Error(), ErrSignedOut)
		}
		return retryableProtocolError(fmt.Sprintf("bootstrap: %v", err), err)
	}
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		return err
	}
	catalog, accountTier, err := c.fetchModelCatalog(ctx, bootstrap)
	var preferences Preferences
	if err == nil && !c.guest {
		preferences, err = c.fetchPreferences(ctx, bootstrap)
	}
	if err != nil {
		if allowRefresh && renewable(err) && c.refresh != nil {
			if err := c.refreshCookies(ctx, version); err != nil {
				return err
			}
			return c.init(ctx, false)
		}
		return retryableProtocolError(err.Error(), err)
	}
	if !c.guest {
		if status, err := c.fetchAbuseStatus(ctx, bootstrap); err != nil {
			logging.Warn(c.accountID, "failed to read account restriction status", "reason", err)
		} else {
			c.abuse.Store(&status)
			if status.Restricted {
				logging.Warn(c.accountID, "Google flagged this account as restricted; open Gemini in a browser to check", "code", status.Code, "signal", status.Signal)
			}
		}
	}
	if c.guest {
		catalog.removeTools()
	} else if gems, err := c.fetchGems(ctx, bootstrap); err != nil {
		logging.Warn(c.accountID, "failed to read Gem list", "reason", err)
		if previous, err := c.bootstrapSnapshot(); err == nil {
			catalog.addGems(previous.Catalog.gems())
		}
	} else {
		catalog.addGems(gems)
	}
	bootstrap.Catalog = catalog
	bootstrap.AccountTier = accountTier
	bootstrap.Preferences = preferences
	c.bootstrapMu.Lock()
	c.bootstrap = &bootstrap
	c.bootstrapMu.Unlock()
	return nil
}

// Stream executes a single generation and emits normalized events only; Deep Research runs the web plan, confirm, and report flow.
func (c *Client) Stream(ctx context.Context, request GenerateRequest, emit func(Event) error) error {
	if bootstrap, err := c.bootstrapSnapshot(); err == nil {
		if model, err := c.resolveRequestModel(bootstrap.Catalog, request.Model); err == nil && model.Feature == FeatureDeepResearch {
			return c.deepResearch(ctx, request, model, emit)
		}
	}
	return c.stream(ctx, request, emit, true)
}

func (c *Client) stream(ctx context.Context, request GenerateRequest, emit func(Event) error, allowRefresh bool) error {
	version := c.cookieVersion.Load()
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return err
	}
	model, err := c.resolveRequestModel(bootstrap.Catalog, request.Model)
	if err != nil {
		return err
	}
	request.ModelMode = model.Mode
	request.ThinkingLevel = model.thinkingLevel(request.ThinkingLevel)
	if model.Feature != 0 {
		request.Feature = model.Feature
	}
	request.Gem = model.Gem
	request.tools = bootstrap.Catalog.toolSelection(request.Feature, request.AspectRatio)
	request.personalIntelligence = bootstrap.Catalog.personalIntelligence
	temporaryChat := c.TemporaryChats() && !request.Feature.savedChatOnly() && !request.ClientTools
	if request.Conversation.Snapshot().Saved {
		temporaryChat = false
	}
	if allowRefresh && c.freeTier() {
		if listed, signedIn, err := c.listAccountsSignedIn(ctx); err == nil && listed && !signedIn {
			return c.restream(ctx, version, request, emit)
		}
	}
	taskTerms := false
	if request.Feature == FeatureTask {
		if taskTerms, err = c.onboardTask(ctx, bootstrap, model, request.ThinkingLevel); err != nil {
			return err
		}
	}
	request.Files = append([]FileData(nil), request.Files...)
	if utf8.RuneCountInString(request.Prompt) > MaxPromptLength {
		request.Files = append(request.Files, FileData{Data: []byte(request.Prompt), FileName: "message.txt", MimeType: "text/plain"})
		request.Prompt = LongPromptInstruction
	}
	if c.guest && len(request.Files) > 0 {
		return ErrGuestAttachments
	}
	trace := logging.FromContext(ctx)
	trace.SetThinking(request.ThinkingLevel.String())
	uploads, uploadBytes := 0, 0
	for _, file := range request.Files {
		if file.URL == "" {
			uploads++
			uploadBytes += len(file.Data)
		}
	}
	uploadStarted := time.Now()
	uploadFailed := func(err error) error {
		if allowRefresh && renewable(err) && c.refresh != nil {
			return c.restream(ctx, version, request, emit)
		}
		return err
	}
	if uploads > 0 {
		trace.SetStage("accepting upload terms")
		if err := c.acceptUploadTerms(ctx, &bootstrap, model, request.ThinkingLevel); err != nil {
			return uploadFailed(err)
		}
		trace.SetStage("uploading attachments")
	}
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(uploadLimit)
	for index := range request.Files {
		file := &request.Files[index]
		group.Go(func() error {
			if file.URL == "" {
				uploaded, err := c.uploadFile(groupCtx, bootstrap, *file)
				if err != nil {
					return err
				}
				*file = uploaded
			}
			if file.FileID == "" {
				fileID, err := c.processFile(groupCtx, bootstrap, model, request.ThinkingLevel, *file)
				if err != nil {
					return err
				}
				file.FileID = fileID
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return uploadFailed(err)
	}
	if uploads > 0 {
		trace.Stage("attachment upload complete", "count", uploads, "size", formatBytes(uploadBytes), "elapsed", time.Since(uploadStarted))
	}
	streamRequestID, err := newProtocolID()
	if err != nil {
		return err
	}
	contextID, err := newContextID()
	if err != nil {
		return err
	}
	previousMode := request.Conversation.Snapshot().ModelMode
	if previousMode == 0 {
		previousMode = selectedModelMode(bootstrap.Catalog, bootstrap.Preferences)
	}
	inner := buildGeneratePayload(request, bootstrap.Language, bootstrap.Preferences, streamRequestID, contextID, temporaryChat, model.Mode != previousMode)
	streamCtx, stopWatch := watchStreamIdle(ctx)
	defer stopWatch()
	chatMode := any(0)
	if temporaryChat {
		chatMode = 1
	}
	if request.researchConfirm {
		chatMode = nil
	}
	tier, enterprise := c.headerTier(bootstrap)
	modelHeader := buildAccountModelHeader(c.features(), model, bootstrap.Language, chatMode, tier, enterprise, request.ThinkingLevel, c.clientID, bootstrap.BL, c.pageTiming())

	failed := func(err error) error {
		if idle := streamIdleError(streamCtx); idle != nil {
			return idle
		}
		if allowRefresh && renewable(err) && c.refresh != nil {
			return c.restream(ctx, version, request, emit)
		}
		var protocolErr *ProtocolError
		if errors.As(err, &protocolErr) && !errors.Is(err, ErrTransport) {
			if err := emit(Event{Kind: EventError, Err: protocolErr, FinishReason: FinishError}); err != nil {
				return err
			}
		}
		return err
	}
	trace.SetStage("waiting for Gemini Web response")
	session, err := c.openChannel(streamCtx, c.channelHeaders(bootstrap, modelHeader, streamRequestID))
	if err != nil {
		return failed(err)
	}
	pollCtx, stopPoll := context.WithCancelCause(streamCtx)
	defer stopPoll(nil)
	go func() {
		err := session.send(streamCtx,
			[]any{[]any{[]any{1, model.Hash, bootstrap.Language, streamRequestID}, 0, nil, nil, nil, nil, nil, []any{nil, nil, nil, nil, []any{inner, nil, nil, 1}}}},
			[]any{nil, []any{1, nil, nil, nil, nil, nil, nil, nil, []any{request.Prompt}}},
		)
		if err == nil && taskTerms {
			err = c.acceptTaskTerms(ctx, bootstrap, model, request.ThinkingLevel)
		}
		if err != nil {
			stopPoll(err)
		}
	}()
	next := request.Conversation.Snapshot()
	next.Turns++
	next.Saved = !temporaryChat
	decodeState := NewConversationStateFrom(next)
	if request.OnSession != nil {
		defer func() {
			if snapshot := decodeState.Snapshot(); snapshot.CID != "" {
				snapshot.ModelMode = model.Mode
				request.OnSession(snapshot)
			}
		}()
	}
	withDownload := func(event Event) error {
		if event.Media != nil && event.Media.download != nil {
			event.Media.download.mode, event.Media.download.variant, event.Media.download.level, event.Media.download.temporaryChat = model.Mode, model.Variant, request.ThinkingLevel, temporaryChat
		}
		return emit(event)
	}
	guard := newModelGuard(model, newFailureTextGuard(withDownload).Emit)
	decoder := NewFrameDecoder()
	decoder.heartbeat = trace.UpstreamHeartbeat
	decoder.awaitIncomplete = request.researchPlan != nil
	err = decoder.Decode(func(yield func(streamRecord) error) error {
		return session.records(pollCtx, trace, yield)
	}, decodeState, func(event Event) error {
		progress(streamCtx)
		return guard.Emit(event)
	})
	if cause := context.Cause(pollCtx); cause != nil && streamCtx.Err() == nil {
		go session.terminate()
		return failed(cause)
	}
	if idle := streamIdleError(streamCtx); idle != nil && ctx.Err() == nil {
		snapshot := decodeState.Snapshot()
		go c.cancelGeneration(session, bootstrap, snapshot.CID, snapshot.RID, decoder.metadata.ControlToken, model, request.ThinkingLevel)
		return idle
	}
	if ctx.Err() != nil {
		snapshot := decodeState.Snapshot()
		go c.cancelGeneration(session, bootstrap, snapshot.CID, snapshot.RID, decoder.metadata.ControlToken, model, request.ThinkingLevel)
		return ctx.Err()
	}
	go session.close()
	if request.researchPlan != nil {
		*request.researchPlan = decoder.researchConfirm
	}
	if err == nil && decoder.background && !request.researchConfirm {
		err = c.awaitTurn(ctx, decodeState, decoder, model, request.ThinkingLevel, nil, request.researchPlan, guard.Emit)
	}
	if snapshot := decodeState.Snapshot(); streamInterrupted(err) && !temporaryChat && !c.guest && !request.researchConfirm && snapshot.CID != "" && snapshot.RID != next.RID {
		trace.Stage("stream interrupted, polling conversation for reply", "reason", err)
		err = c.awaitTurn(ctx, decodeState, decoder, model, request.ThinkingLevel, nil, request.researchPlan, guard.Emit)
	}
	if errors.Is(err, ErrModelMismatch) && !guard.Emitted() {
		if listed, signedIn, listErr := c.listAccountsSignedIn(ctx); listErr == nil && listed && !signedIn {
			err = &ProtocolError{
				HTTPStatus: http.StatusUnauthorized, Code: http.StatusUnauthorized, Retryable: true, Cause: ErrSignedOut,
				Message: fmt.Sprintf("%v; ListAccounts indicates session expired", err),
			}
		}
	}
	if err != nil {
		if allowRefresh && !guard.Emitted() && renewable(err) && c.refresh != nil {
			return c.restream(ctx, version, request, emit)
		}
		return err
	}
	if err := guard.Complete(); err != nil {
		return err
	}
	if request.Conversation != nil {
		snapshot := decodeState.Snapshot()
		snapshot.ModelMode = model.Mode
		request.Conversation.Update(snapshot)
	}
	return nil
}

// restream refreshes cookies, re-initializes, and retries the generation request without refreshing again.
func (c *Client) restream(ctx context.Context, version uint64, request GenerateRequest, emit func(Event) error) error {
	if err := c.refreshCookies(ctx, version); err != nil {
		return err
	}
	if err := c.init(ctx, false); err != nil {
		return err
	}
	return c.stream(ctx, request, emit, false)
}

// stopTimeout is the maximum wait to notify upstream to stop generation after client cancellation.
const stopTimeout = 10 * time.Second

// cancelGeneration sends the end message and NkpXw in the web stop-response order after client cancellation or stream stall, then closes the channel.
func (c *Client) cancelGeneration(session *channel, bootstrap Bootstrap, cid string, rid string, token string, model Model, level ThinkingLevel) {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	if err := session.end(ctx); err != nil {
		logging.Warn(c.accountID, "failed to notify upstream to stop generation", "reason", err)
	}
	c.stopGeneration(bootstrap, cid, rid, token, model, level)
	session.terminate()
}

// stopGeneration sends the web "Stop response" NkpXw RPC after client cancellation using conversation ID, response ID, and the first frame's control token.
func (c *Client) stopGeneration(bootstrap Bootstrap, cid string, rid string, token string, model Model, level ThinkingLevel) {
	if cid == "" || rid == "" || token == "" {
		return
	}
	payload, err := json.Marshal([]any{[]any{cid, rid}, []any{token}})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	started := time.Now()
	_, err = c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: "NkpXw", payload: string(payload), sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: model.Mode, variant: model.Variant, level: level,
	})
	if err != nil {
		logging.Warn(c.accountID, "failed to notify upstream to stop generation", "reason", err)
		return
	}
	logging.Info(c.accountID, "notified upstream to stop generation", "elapsed", time.Since(started))
}

// TemporaryChats reports whether generation requests default to Temporary Chat (not saved to web history).
func (c *Client) TemporaryChats() bool {
	return !c.guest && !c.saveHistory
}

// DeleteConversation deletes a conversation from the account's web history following the sidebar deletion flow: calls DeleteConversation (GzXR5e), then GetTasksInConversation (qWymEb) per frontend subscription logic, and deletes any associated tasks via DeleteTask (Q4Gw3c); mode, variant, and level are the model mode, variant key, and thinking level used by the conversation.
func (c *Client) DeleteConversation(ctx context.Context, cid string, mode int, variant string, level ThinkingLevel) error {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return err
	}
	payload, _ := json.Marshal([]string{cid})
	if _, err = c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: "GzXR5e", payload: string(payload), sourcePath: "/app", language: bootstrap.Language, extension: "[0]",
		mode: mode, variant: variant, level: level,
	}); err != nil {
		return err
	}
	tasksPayload, _ := json.Marshal([]any{cid, []any{1, nil, 0, 1}})
	tasks, err := c.batchExecute(ctx, bootstrap, batchRequest{
		rpcID: "qWymEb", payload: string(tasksPayload), sourcePath: "/app", language: bootstrap.Language, extension: "[0]",
		mode: mode, variant: variant, level: level,
	})
	if err != nil {
		logging.Warn(c.accountID, "failed to read tasks for deleted conversation", "cid", cid, "error", err)
		return nil
	}
	for _, taskID := range conversationTaskIDs(tasks) {
		deletePayload, _ := json.Marshal([]any{nil, []string{taskID}})
		if _, err := c.batchExecute(ctx, bootstrap, batchRequest{
			rpcID: "Q4Gw3c", payload: string(deletePayload), sourcePath: "/app", language: bootstrap.Language, extension: "[0]",
			mode: mode, variant: variant, level: level,
		}); err != nil {
			logging.Warn(c.accountID, "failed to delete task for deleted conversation", "cid", cid, "task", taskID, "error", err)
		}
	}
	return nil
}

// conversationTaskIDs extracts async taskIds (item[0]) from payload[0] of a qWymEb (GetTasksInConversation) response, skipping placeholders and deduplicating in order.
func conversationTaskIDs(payload []any) []string {
	if len(payload) == 0 {
		return nil
	}
	items, ok := payload[0].([]any)
	if !ok || len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	var ids []string
	for _, raw := range items {
		item, ok := raw.([]any)
		if !ok {
			continue
		}
		id, _ := stringAt(item, 0)
		if id == "" || id == "agency-placeholder-task-id" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids
}

// Models returns the model catalog discovered during account initialization.
func (c *Client) Models() []Model {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return nil
	}
	return bootstrap.Catalog.List()
}

// Email returns the signed-in email from oPEP7c on the home page, or empty for guests or before initialization.
func (c *Client) Email() string {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return ""
	}
	return bootstrap.Email
}

// ResolveModel resolves a public model ID against the account's current catalog.
func (c *Client) ResolveModel(id string) (Model, error) {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return Model{}, err
	}
	return c.resolve(bootstrap.Catalog, id)
}

// resolve looks up a model in catalog, falling back to the current alternating ID at the same position in the account's catalog if missing.
func (c *Client) resolve(catalog ModelCatalog, id string) (Model, error) {
	model, err := catalog.Resolve(id)
	if err != nil {
		if current, ok := alternateModel(c.accountID, id); ok {
			return catalog.Resolve(current)
		}
	}
	return model, err
}

func (c *Client) fetchModelCatalog(ctx context.Context, bootstrap Bootstrap) (ModelCatalog, AccountTier, error) {
	request := batchRequest{rpcID: "otAQ7b", payload: "[1]", sourcePath: "/app", language: catalogLanguage, extension: "[]"}
	payload, err := c.batchExecute(ctx, bootstrap, request)
	if err != nil {
		return ModelCatalog{}, AccountTier{}, err
	}
	status, ok := intAt(payload, 14)
	if ok && !c.guest && (status == 1040 || status == 1042) {
		mode, _ := intAt(payload, 0)
		if err := c.acceptTerms(ctx, bootstrap, mode); err != nil {
			return ModelCatalog{}, AccountTier{}, fmt.Errorf("%w; failed to accept terms of service: %v", c.accountStatusError(status), err)
		}
		if payload, err = c.batchExecute(ctx, bootstrap, request); err != nil {
			return ModelCatalog{}, AccountTier{}, err
		}
		status, ok = intAt(payload, 14)
	}
	if ok && !c.guest {
		if err := c.accountStatusError(status); err != nil {
			return ModelCatalog{}, AccountTier{}, err
		}
	}
	catalog, err := parseModelCatalog(payload)
	if err != nil {
		return ModelCatalog{}, AccountTier{}, err
	}
	return catalog, parseAccountTier(payload), nil
}

// acceptTerms accepts terms of service when account status indicates unavailable: fetches version via F6qrid (falling back to 0 on failure, matching the page), then sends UVb0T with version, UI language, home page thykhd token, and the catalog default model's mode.
func (c *Client) acceptTerms(ctx context.Context, bootstrap Bootstrap, mode int) error {
	version := 0
	payload, err := c.batchExecute(ctx, bootstrap, batchRequest{rpcID: "F6qrid", payload: "[]", sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: mode})
	if err != nil {
		logging.Warn(c.accountID, "failed to read terms of service version, accepting version 0", "reason", err)
	} else {
		version, _ = intAt(payload, 0)
	}
	request, err := json.Marshal([]any{version, bootstrap.Language, bootstrap.TermsToken})
	if err != nil {
		return err
	}
	if _, err := c.batchExecute(ctx, bootstrap, batchRequest{rpcID: "UVb0T", payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[0]", mode: mode}); err != nil {
		return err
	}
	logging.Info(c.accountID, "accepted terms of service", "version", version)
	return nil
}

// accountStatusReasons maps otAQ7b payload[14] status codes where an account cannot use Gemini to human-readable reasons.
var accountStatusReasons = map[int]string{
	1014: "access temporarily restricted",
	1021: "account access denied",
	1040: "terms of service acceptance required on Gemini Web",
	1042: "terms of service updated; re-acceptance required on Gemini Web",
	1054: "access blocked by parent or guardian",
	1057: "access requires parent or guardian approval",
	1060: "Gemini is not supported in this country or region",
}

// ErrAccountRestricted indicates the model catalog account status code shows the account cannot use Gemini (e.g., pending terms, region, or guardian restriction).
var ErrAccountRestricted = errors.New("Gemini account unavailable")

// accountStatusError converts a signed-in catalog account status code into an error: 1016 means signed out, and accountStatusReasons codes mean unavailable with reason and the account's Gemini home page URL.
func (c *Client) accountStatusError(status int) error {
	if status == 1016 {
		return &ProtocolError{HTTPStatus: http.StatusUnauthorized, Code: status, Retryable: true, Cause: ErrSignedOut, Message: "model catalog indicates session expired (1016)"}
	}
	if reason, ok := accountStatusReasons[status]; ok {
		return &ProtocolError{
			HTTPStatus: http.StatusServiceUnavailable, Code: status, Cause: ErrAccountRestricted,
			Message: fmt.Sprintf("Gemini account unavailable: %s (%d); resolve at %s using this account", reason, status, c.pageURL(pathInit)),
		}
	}
	return nil
}

// rpcActions maps batchexecute RPC IDs to human-readable descriptions used in error messages instead of raw RPC names.
var rpcActions = map[string]string{
	"otAQ7b":       "fetching model catalog",
	preferencesRPC: "fetching account preferences",
	"GPRiHf":       "fetching account restriction status",
	listGemsRPC:    "fetching Gem list",
	"NkpXw":        "stopping upstream generation",
	"GzXR5e":       "deleting web conversation",
	"qWymEb":       "fetching conversation tasks",
	"Q4Gw3c":       "deleting conversation task",
	"F6qrid":       "fetching terms of service version",
	"UVb0T":        "accepting terms of service",
	"L5adhe":       "saving account preferences",
	"c8o8Fe":       "fetching original image download URL",
	"hNvQHb":       "fetching conversation turn",
	speechRPC:      "generating speech audio",
	usageRPC:       "fetching usage",
}

// batchRequest holds parameters for a single batchexecute RPC; mode, variant, and level are the selected model's mode, variant key, and thinking level (zero during page load).
type batchRequest struct {
	rpcID      string
	payload    string
	sourcePath string
	language   string
	extension  string
	mode       int
	variant    string
	level      ThinkingLevel
	// conversation marks an in-conversation request, writing Temporary Chat status to slot 7 and repeating feature IDs twice like generate requests.
	conversation  bool
	temporaryChat bool
}

// batchExecute sends a single batchexecute RPC via page XHR and returns its parsed payload.
func (c *Client) batchExecute(ctx context.Context, bootstrap Bootstrap, call batchRequest) ([]any, error) {
	body, err := c.postBatch(ctx, bootstrap, call)
	if err != nil {
		return nil, err
	}
	return rpcPayload(bytes.NewReader(body), call.rpcID, func(record []any) error {
		if record == nil {
			return retryableProtocolError("upstream returned no data", nil)
		}
		return rpcStatusError(rpcActions[call.rpcID], record)
	})
}

// postBatch sends a single batchexecute RPC via page XHR and returns the HTTP 200 response body.
func (c *Client) postBatch(ctx context.Context, bootstrap Bootstrap, call batchRequest) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	started := time.Now()
	rpcID := call.rpcID
	encodedRequest, err := pageJSON([]any{[]any{[]any{rpcID, call.payload, nil, "generic"}}})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.pageURL(pathBatch), strings.NewReader(protocolForm(encodedRequest, bootstrap.SNlM0e)))
	if err != nil {
		return nil, err
	}
	req.URL.RawQuery = c.batchQuery(bootstrap, rpcID, call.sourcePath, call.language)
	c.applyXHRHeaders(req)
	header := buildGenericHeader(c.features(), call.language, c.clientID, bootstrap.BL, call.mode, call.variant, call.level)
	if call.conversation {
		header = buildConversationHeader(c.features(), call.language, c.clientID, bootstrap.BL, call.temporaryChat, call.mode, call.variant, call.level)
	}
	req.Header.Set("x-goog-ext-525001261-jspb", header)
	req.Header.Set("x-goog-ext-73010989-jspb", call.extension)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		logging.Debug(c.accountID, "upstream RPC failed", "rpc", rpcID, "elapsed", time.Since(started), "error", err)
		return nil, transportProtocolError(rpcActions[rpcID], err)
	}
	logging.Debug(c.accountID, "upstream RPC", "rpc", rpcID, "status", resp.StatusCode, "elapsed", time.Since(started))
	if err := c.absorbResponseCookies(req.URL, resp); err != nil {
		resp.Body.Close()
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, responseStatusError(resp, rpcActions[rpcID])
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, transportProtocolError(rpcActions[rpcID], err)
	}
	return body, nil
}

// rpcPayload extracts the wrb.fr record matching rpcID (or any wrb.fr record when rpcID is empty, as in ProcessFile) and parses its JSON payload;
// calls empty(record) when the record has no payload, or empty(nil) when no matching record exists.
func rpcPayload(reader io.Reader, rpcID string, empty func(record []any) error) ([]any, error) {
	var record []any
	err := scanProtocolRecords(reader, func(item []any) error {
		tag, _ := stringAt(item, 0)
		id, _ := stringAt(item, 1)
		if tag == "wrb.fr" && (rpcID == "" || id == rpcID) {
			record = item
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(record) <= 2 || record[2] == nil {
		return nil, empty(record)
	}
	encoded, ok := record[2].(string)
	if !ok {
		return nil, fmt.Errorf("failed to parse upstream response: %w", errors.New("unexpected payload type"))
	}
	if encoded == "" {
		return nil, empty(record)
	}
	var payload []any
	if err := json.Unmarshal([]byte(encoded), &payload); err != nil {
		return nil, fmt.Errorf("failed to parse upstream response: %w", err)
	}
	return payload, nil
}

func (c *Client) resolveRequestModel(catalog ModelCatalog, id string) (Model, error) {
	if strings.TrimSpace(id) == "" {
		return catalog.Default()
	}
	return c.resolve(catalog, id)
}

func (c *Client) bootstrapSnapshot() (Bootstrap, error) {
	c.bootstrapMu.RLock()
	defer c.bootstrapMu.RUnlock()
	if c.bootstrap == nil {
		return Bootstrap{}, retryableProtocolError("account is not initialized yet", nil)
	}
	return *c.bootstrap, nil
}

// navigationHeaderOrder is the header order used by Chrome stable when opening the home page.
var navigationHeaderOrder = []string{
	"sec-ch-ua", "sec-ch-ua-mobile", "sec-ch-ua-full-version", "sec-ch-ua-arch",
	"sec-ch-ua-platform", "sec-ch-ua-platform-version", "sec-ch-ua-model", "sec-ch-ua-bitness",
	"sec-ch-ua-wow64", "sec-ch-ua-full-version-list", "sec-ch-ua-form-factors",
	"upgrade-insecure-requests", "user-agent", "accept",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-user", "sec-fetch-dest",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// xhrHeaderOrder is the header order used by Chrome stable for batchexecute XHR requests.
var xhrHeaderOrder = []string{
	"content-length", "sec-ch-ua-full-version-list", "sec-ch-ua-platform", "sec-ch-ua",
	"sec-ch-ua-bitness", "sec-ch-ua-model", "sec-ch-ua-mobile", "x-same-domain",
	"sec-ch-ua-wow64", "sec-ch-ua-form-factors", "sec-ch-ua-arch", "x-goog-ext-73010989-jspb",
	"sec-ch-ua-full-version", "content-type", "x-goog-ext-525001261-jspb",
	"x-goog-ext-525005358-jspb", "x-goog-ext-73010990-jspb", "user-agent",
	"sec-ch-ua-platform-version", "accept", "origin",
	"x-browser-channel", "x-browser-year", "x-browser-validation", "x-browser-copyright", "x-client-data", "x-sec-ch-ua-not-a-border",
	"sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "referer",
	"accept-encoding", "accept-language", "cookie", "priority",
}

// pseudoHeaderOrder is Chrome's HTTP/2 pseudo-header order.
var pseudoHeaderOrder = []string{":method", ":authority", ":scheme", ":path"}

func (c *Client) applyNavigationHeaders(req *http.Request) {
	c.applyChromeHeaders(req, true)
	req.Header.Set("accept", c.chromeBuild().accept)
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("sec-fetch-dest", "document")
	req.Header.Set("sec-fetch-mode", "navigate")
	req.Header.Set("sec-fetch-site", "none")
	req.Header.Set("sec-fetch-user", "?1")
	req.Header.Set("upgrade-insecure-requests", "1")
	req.Header.Set("priority", "u=0, i")
	req.Header[http.HeaderOrderKey] = navigationHeaderOrder
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
}

func (c *Client) applyXHRHeaders(req *http.Request) {
	c.applyChromeHeaders(req, true)
	req.Header.Set("accept", "*/*")
	req.Header.Set("accept-encoding", "gzip, deflate, br, zstd")
	req.Header.Set("content-type", "application/x-www-form-urlencoded;charset=utf-8")
	req.Header.Set("origin", "https://gemini.google.com")
	req.Header.Set("referer", "https://gemini.google.com/")
	req.Header.Set("x-same-domain", "1")
	req.Header.Set("sec-fetch-dest", "empty")
	req.Header.Set("sec-fetch-mode", "cors")
	req.Header.Set("sec-fetch-site", "same-origin")
	req.Header.Set("priority", "u=1, i")
	req.Header[http.HeaderOrderKey] = xhrHeaderOrder
	req.Header[http.PHeaderOrderKey] = pseudoHeaderOrder
}

// formEscaper rewrites url.QueryEscape output to match browser encodeURIComponent.
var formEscaper = strings.NewReplacer("+", "%20", "%21", "!", "%27", "'", "%28", "(", "%29", ")", "%2A", "*")

// pageJSON encodes value like JSON.stringify on the page without escaping HTML characters.
func pageJSON(value any) (string, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buffer.String(), "\n"), nil
}

// protocolForm builds the f.req and at form body with trailing &, matching page XHR field order and encoding; at is omitted for guest sessions.
func protocolForm(request string, token string) string {
	form := "f.req=" + formEscaper.Replace(url.QueryEscape(request)) + "&"
	if token == "" {
		return form
	}
	return form + "at=" + formEscaper.Replace(url.QueryEscape(token)) + "&"
}

// nextReqID computes 1 + seconds-of-day (local time when first request was created) + seq * 100000, matching web page scripts.
func (c *Client) nextReqID() int64 {
	c.reqBaseOnce.Do(func() {
		now := time.Now()
		c.reqBase = int64(now.Hour()*3600 + now.Minute()*60 + now.Second())
	})
	return 1 + c.reqBase + (c.reqSeq.Add(1)-1)*100000
}

// frontendQuery builds bl, f.sid, hl, _reqid, and rt query parameters in web page order.
func (c *Client) frontendQuery(bootstrap Bootstrap, language string) string {
	return "bl=" + url.QueryEscape(bootstrap.BL) + "&f.sid=" + url.QueryEscape(bootstrap.FSID) + "&hl=" + url.QueryEscape(language) +
		"&_reqid=" + strconv.FormatInt(c.nextReqID(), 10) + "&rt=c"
}

// batchQuery builds the batchexecute query string in web page order, placing rpcids and source-path before frontendQuery parameters.
func (c *Client) batchQuery(bootstrap Bootstrap, rpcID, sourcePath, language string) string {
	return "rpcids=" + url.QueryEscape(rpcID) + "&source-path=" + url.QueryEscape(c.pathPrefix+sourcePath) + "&" + c.frontendQuery(bootstrap, language)
}

// pageTimer mimics the web page's TimeUsageTracker, accumulating elapsed time at 0.1 ms precision since the previous timed request.
type pageTimer struct {
	mu     sync.Mutex
	origin time.Time
	last   float64
}

// pageTiming returns elapsed time, send timestamp, and host timezone for the trailing model extension header; elapsed is measured since the previous timed request or client creation.
func (c *Client) pageTiming() []any {
	now := time.Now()
	c.timer.mu.Lock()
	performance := float64(now.Sub(c.timer.origin)/(100*time.Microsecond)) / 10
	elapsed := performance - c.timer.last
	c.timer.last = performance
	c.timer.mu.Unlock()
	return requestTiming(elapsed, now)
}

// pageURL returns the Gemini Web page or endpoint URL for this account.
func (c *Client) pageURL(path string) string {
	return geminiOrigin + c.pathPrefix + path
}

// refreshCookies serializes cookie refreshes for the account, reusing a newer refresh if cookieVersion has advanced since the caller's read.
func (c *Client) refreshCookies(ctx context.Context, version uint64) error {
	if err := c.refreshSlot.Acquire(ctx, 1); err != nil {
		return err
	}
	defer c.refreshSlot.Release(1)
	if c.cookieVersion.Load() != version {
		return nil
	}
	if c.refresh == nil {
		return retryableProtocolError(ErrSignedOut.Error(), ErrSignedOut)
	}
	started := time.Now()
	logging.Info(c.accountID, "refreshing account authentication")
	cookies, err := c.refresh(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		logging.Error(c.accountID, "account authentication refresh failed", "elapsed", time.Since(started), "error", err)
		if errors.Is(err, ErrTransport) {
			return retryableProtocolError(fmt.Sprintf("failed to refresh cookies: %v", err), err)
		}
		return retryableProtocolError(fmt.Sprintf("failed to refresh cookies: %v", err), errors.Join(ErrSignedOut, err))
	}
	if len(cookies) == 0 {
		return retryableProtocolError("cookie refresh returned no cookies", ErrSignedOut)
	}
	if err := c.replaceCookies(cookies); err != nil {
		return retryableProtocolError(fmt.Sprintf("failed to install refreshed cookies: %v", err), err)
	}
	c.cookieVersion.Add(1)
	logging.Info(c.accountID, "account authentication refresh complete", "elapsed", time.Since(started))
	c.cookieMu.Lock()
	snapshot := c.cookieSnapshotLocked()
	c.cookieMu.Unlock()
	if c.save != nil {
		if err := c.save(snapshot); err != nil {
			return retryableProtocolError(fmt.Sprintf("failed to save refreshed cookies: %v", err), err)
		}
	}
	return nil
}

// tracedReader accounts upstream response bytes read into the request trace.
type tracedReader struct {
	reader io.Reader
	trace  *logging.Request
}

func (r tracedReader) Read(buffer []byte) (int, error) {
	n, err := r.reader.Read(buffer)
	r.trace.UpstreamRead(n)
	return n, err
}

// formatBytes formats a byte count as B, KB, or MB.
func formatBytes(size int) string {
	switch {
	case size >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(size)/(1<<20))
	case size >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(size)/(1<<10))
	}
	return fmt.Sprintf("%d B", size)
}

// CloseIdleConnections closes idle connections on the protocol HTTP clients.
func (c *Client) CloseIdleConnections() {
	c.httpClient.CloseIdleConnections()
	c.mediaClient.CloseIdleConnections()
}

// ProbeProxy navigates to the Gemini Web home page through proxyURL and returns the elapsed time on HTTP 200.
func ProbeProxy(ctx context.Context, proxyURL string) (time.Duration, error) {
	httpClient, err := NewHTTPClient(upstreamIdleTimeout, proxyURL, 0)
	if err != nil {
		return 0, err
	}
	defer httpClient.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, geminiOrigin+pathInit, nil)
	if err != nil {
		return 0, err
	}
	(&Client{language: defaultLanguage}).applyNavigationHeaders(req)
	started := time.Now()
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, responseStatusError(resp, "probing proxy")
	}
	return time.Since(started), nil
}

// renewable reports whether an error should trigger cookie refresh and retry (401/403 sign-out or captcha block).
func renewable(err error) bool {
	return isAuthenticationError(err) || errors.Is(err, ErrCaptcha)
}

// freeTier reports whether the account is on the free tier, whose replies come from the same model as guest sessions.
func (c *Client) freeTier() bool {
	return !c.guest && c.Tier() == "free"
}

// isAuthenticationError reports whether err is an upstream HTTP 401/403 or batchexecute frame status 7; BardErrorInfo 1060 (mapped to 403) is an egress IP restriction rather than an auth error.
func isAuthenticationError(err error) bool {
	var protocolErr *ProtocolError
	return errors.As(err, &protocolErr) && protocolErr.Code != 1060 && (protocolErr.HTTPStatus == http.StatusUnauthorized || protocolErr.HTTPStatus == http.StatusForbidden)
}

func newProtocolID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("create protocol id: %w", err)
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	return strings.ToUpper(fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		binary.BigEndian.Uint32(value[0:4]),
		binary.BigEndian.Uint16(value[4:6]),
		binary.BigEndian.Uint16(value[6:8]),
		binary.BigEndian.Uint16(value[8:10]),
		value[10:16],
	)), nil
}

// newContextID returns a 32-char hex context ID for generate request inner[4].
func newContextID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("create context id: %w", err)
	}
	return hex.EncodeToString(value[:]), nil
}

// ErrCaptcha indicates Google blocked the request with a /sorry captcha page due to anomalous traffic on the egress IP or session.
var ErrCaptcha = errors.New("request blocked by Google captcha page")

// responseStatusError converts non-200 responses into ProtocolError: /sorry redirects become 429 ErrCaptcha, accounts.google.com redirects indicate ErrSignedOut, and /u/N redirects to other Gemini paths indicate missing account index in cookies.
func responseStatusError(resp *http.Response, operation string) *ProtocolError {
	location, err := resp.Location()
	if err == nil && strings.HasSuffix(location.Hostname(), "google.com") && strings.HasPrefix(location.Path, "/sorry") {
		return &ProtocolError{
			HTTPStatus: http.StatusTooManyRequests, Code: http.StatusTooManyRequests, Retryable: true, Cause: ErrCaptcha,
			Message: fmt.Sprintf("blocked by Google captcha page while %s (HTTP %d redirected to %s%s)", operation, resp.StatusCode, location.Host, location.Path),
		}
	}
	if err == nil && location.Hostname() == "accounts.google.com" {
		return &ProtocolError{
			HTTPStatus: http.StatusUnauthorized, Code: http.StatusUnauthorized, Retryable: true, Cause: ErrSignedOut,
			Message: fmt.Sprintf("redirected to Google sign-in page while %s, account session expired: sign in to Gemini in a browser and re-import this account", operation),
		}
	}
	if err == nil && location.Hostname() == resp.Request.URL.Hostname() && strings.HasPrefix(resp.Request.URL.Path, "/u/") {
		return &ProtocolError{
			HTTPStatus: http.StatusUnauthorized, Code: http.StatusUnauthorized, Retryable: true, Cause: ErrSignedOut,
			Message: fmt.Sprintf("%s redirected to %s while %s, account index not found in cookie session: verify the account is signed in via browser and re-import it", resp.Request.URL.Path, location.Path, operation),
		}
	}
	return httpStatusError(resp.StatusCode, operation)
}

// httpStatusError converts an upstream HTTP status code into a ProtocolError; 401 and 403 indicate expired account session.
func httpStatusError(status int, operation string) *ProtocolError {
	err := &ProtocolError{
		HTTPStatus: status,
		Code:       status,
		Message:    fmt.Sprintf("Gemini Web returned HTTP %d while %s", status, operation),
		Retryable:  status == 401 || status == 403 || status == 429 || status >= 500,
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		err.Cause = ErrSignedOut
	}
	return err
}

// streamInterrupted reports whether the generation stream ended before completion due to network loss or a missing end frame.
func streamInterrupted(err error) bool {
	return errors.Is(err, ErrTransport) || errors.Is(err, errStreamEnded)
}

// ErrTransport indicates a connection, TLS, or proxy network-layer failure unrelated to account state.
var ErrTransport = errors.New("network or temporary upstream failure")

// TransientError reports whether err is a one-off upstream failure unrelated to account state: network errors, interrupted or stalled streams, unattributed 5xx errors (HTTP 5xx, 5xx error records, incomplete candidates), and upstream turn-failure codes 1152 and 1185.
func TransientError(err error) bool {
	var protocolErr *ProtocolError
	return streamInterrupted(err) || errors.Is(err, errStreamIdle) || errors.As(err, &protocolErr) && protocolErr.Cause == nil &&
		(protocolErr.Code >= 500 && protocolErr.Code < 600 || protocolErr.Code == 1152 || protocolErr.Code == 1185)
}

func transportProtocolError(operation string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	cause := err
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		cause = urlErr.Err
	}
	return retryableProtocolError(fmt.Sprintf("network error while %s: %v", operation, cause), errors.Join(ErrTransport, err))
}

// rpcStatusError converts item 5 RPC status on a payloadless wrb.fr record into a ProtocolError; status 7 (PERMISSION_DENIED) maps to HTTP 403, and the message includes only the status code (no RPC name or raw array).
func rpcStatusError(operation string, record []any) *ProtocolError {
	status, _ := arrayAt(record, 5)
	code, ok := intAt(status, 0)
	if code == 7 {
		return httpStatusError(http.StatusForbidden, operation)
	}
	if !ok {
		return retryableProtocolError(fmt.Sprintf("Gemini Web returned no data while %s", operation), nil)
	}
	return retryableProtocolError(fmt.Sprintf("Gemini Web returned no data while %s, status code %d", operation, code), nil)
}

func retryableProtocolError(message string, cause error) *ProtocolError {
	return &ProtocolError{HTTPStatus: http.StatusBadGateway, Code: http.StatusBadGateway, Message: message, Retryable: true, Cause: cause}
}

// IsAuthenticationError reports whether err indicates an expired account session, including HTTP 401/403 and refresh failures.
func IsAuthenticationError(err error) bool {
	return errors.Is(err, ErrSignedOut) || isAuthenticationError(err)
}
