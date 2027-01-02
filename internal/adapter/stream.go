package adapter

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
)

// generationMedia specifies the media generation requirements of a request
type generationMedia struct {
	// requireImage indicates the request must return a generated image
	requireImage bool
	// aspectRatio is the requested aspect ratio for generated media
	aspectRatio string
	// imageCount is the number of images generated per Create image invocation
	imageCount int
	// thinkingExplicit indicates the client explicitly specified a thinking level, allowing -task models to use chat-policy levels
	thinkingExplicit bool
}

type generationResult struct {
	claim          *tipClaim
	Accumulator    *EventAccumulator
	Client         *gemini.Client
	ConversationID string
	ResponseID     string
	Model          string
	ProviderModel  string
	// StopSequence is the stop sequence that truncated the response text
	StopSequence string
	// Truncated indicates the output was truncated after reaching the request's output limit
	Truncated bool
	// FirstEventTokens is retained only for legacy admin log after_first_tokens, not for speed measurement.
	FirstEventTokens int
	ToolTokens       int
	// MCPCalls holds Custom MCP tool calls executed during this turn.
	MCPCalls   []gemini.MCPToolCall
	textSample upstreamTextSample
}

// upstreamTextSample observes only the primary candidate's upstream text for this attempt, not the chunks actually sent to the client.
type upstreamTextSample struct {
	first, last     string
	firstAt, lastAt time.Time
	rewritten       bool
}

func (s *upstreamTextSample) observe(event gemini.Event, acc *EventAccumulator, at time.Time) {
	if event.Kind != gemini.EventText || event.Candidate != 0 || s.rewritten {
		return
	}
	text := acc.Primary().Text
	if text == s.last || s.firstAt.IsZero() && strings.TrimSpace(text) == "" {
		return
	}
	// Append events are already concatenated by Apply. If a snapshot rewrites prior text, earlier chunks are no longer comparable for delta speed measurement.
	if (event.Snapshot != "" || event.Operation != gemini.SnapshotAppend) && !strings.HasPrefix(text, s.last) {
		s.rewritten = true
		return
	}
	if s.firstAt.IsZero() {
		s.first, s.firstAt = text, at
	}
	s.last, s.lastAt = text, at
}

func (s *upstreamTextSample) record(trace *logging.Request) {
	if trace == nil || s.rewritten || s.firstAt.IsZero() {
		return
	}
	// Tokenize only on success using the same local vocabulary at start and end, without mixing upstream usage or failed attempts.
	tokens := 0
	if len(s.last) > len(s.first) {
		tokens = max(0, tokencount.Text(s.last)-tokencount.Text(s.first))
	}
	trace.SetUpstreamText(s.firstAt, s.lastAt, tokens, len(s.last)-len(s.first))
}

type adapterEmitError struct{ err error }

func (e adapterEmitError) Error() string { return e.err.Error() }
func (e adapterEmitError) Unwrap() error { return e.err }

type accountContextError struct {
	err *gemini.ProtocolError
	// tokens is the input token count required by this request, used by the pool to exclude other accounts whose context window is also too small
	tokens int
}

func (e *accountContextError) Error() string { return e.err.Error() }
func (e *accountContextError) Unwrap() error { return e.err }

type sessionAccountChangedError struct {
	err *gemini.ProtocolError
}

func (e *sessionAccountChangedError) Error() string { return e.err.Error() }
func (e *sessionAccountChangedError) Unwrap() error { return e.err }

// outputMismatchError is a retryable error when the reply does not match the requested output form; validation indicates structured output failed parsing/validation, correction indicates the reply must be regenerated with a correction notice, and callError holds the tool call parser error quoted in that notice
type outputMismatchError struct {
	err        *gemini.ProtocolError
	validation bool
	correction toolCorrectionKind
	callError  string
}

// correctableKey is the context key for reporting whether the current reply can be discarded and regenerated with a correction notice
type correctableKey struct{}

func canCorrectBeforeOutput(visible bool, regenerated int, key string, newSession, rebuildable bool) bool {
	return !visible && regenerated < regenerations && (key == "" || newSession || rebuildable)
}

// toolOpeningHoldBytes is the max opening body bytes held when suspicious refusal/quota cues appear.
const toolOpeningHoldBytes = 600

// toolOpeningFastReleaseBytes releases normal non-suspicious openings once past this threshold to reduce TTFT.
const toolOpeningFastReleaseBytes = 96

// toolOpeningClauseReleaseBytes allows early release once a sentence/newline clause boundary appears cleanly.
const toolOpeningClauseReleaseBytes = 48

func (e *outputMismatchError) Error() string { return e.err.Error() }
func (e *outputMismatchError) Unwrap() error { return e.err }

// errSnapshotDiverged indicates upstream rewrote already-emitted content and no continuation point could be aligned
var errSnapshotDiverged = &gemini.ProtocolError{HTTPStatus: 502, Message: "Gemini Web rewrote already-emitted content"}

type streamProjection struct {
	bridge        ToolBridge
	bufferText    bool
	bufferThought bool
	// gateCalls indicates text is streamed live up to any call block while holding text once a call block begins
	gateCalls bool
	// heldText holds the trailing text that may be the prefix of a call block start
	heldText string
	// holdOpening indicates the opening text is still held to detect replies claiming tools are unavailable before emission
	holdOpening bool
	// quotaClaim indicates a quota claim appeared in the held opening, causing text to be held until the end of the reply
	quotaClaim     bool
	includeThought bool
	// sentText records the body text already emitted
	sentText strings.Builder
	// sentThought records the thoughts already emitted
	sentThought strings.Builder
	// textRunes is the rune offset of emitted body text within the current text snapshot
	textRunes int
	// textRewritten indicates upstream rewrote already-emitted body text
	textRewritten bool
	// visibleOutput indicates body text was already emitted to the client; reasoning alone does not count because a malformed reply can still be regenerated
	visibleOutput bool
	// emittedOutput indicates any event including reasoning was already emitted to the client
	emittedOutput bool
	holdLocalText bool
}

func newStreamProjection(bridge ToolBridge, includeThought bool) *streamProjection {
	disallowHostedTools := bridge.disallowsHostedTools()
	// Hold all body text only when RequireWebSearch is active; when web_search is merely optional alongside client tools,
	// stream live past the short opening hold and switch to buffered mode only if EventCitations arrives.
	holdAll := len(bridge.JSONSchema) > 0 || len(bridge.Enum) > 0 || bridge.RequireWebSearch || bridge.RequireImageGeneration || bridge.RequireCodeExecution || bridge.RequireHostedTool || disallowHostedTools || fakeStream.Load()
	return &streamProjection{
		bridge:         bridge,
		bufferText:     len(bridge.Definitions) > 0 || holdAll,
		bufferThought:  bridge.RequireImageGeneration || disallowHostedTools || fakeStream.Load(),
		gateCalls:      len(bridge.Definitions) > 0 && !holdAll,
		holdOpening:    len(bridge.Definitions) > 0 && !holdAll,
		includeThought: includeThought,
	}
}

func (p *streamProjection) holdForLocalMCP() {
	if p == nil {
		return
	}
	p.holdLocalText = true
	p.bufferText = true
	p.gateCalls = false
}

func (p *streamProjection) project(event gemini.Event, emit func(gemini.Event) error) error {
	if usageOnly(event) && !p.emittedOutput {
		holdLocal := p.holdLocalText
		*p = *newStreamProjection(p.bridge, p.includeThought)
		if holdLocal {
			p.holdForLocalMCP()
		}
		return nil
	}
	if event.Candidate != 0 {
		return nil
	}
	if event.Kind == gemini.EventCode || event.Kind == gemini.EventMedia || event.Kind == gemini.EventMCPTool || (event.Kind == gemini.EventCitations && p.bridge.WebSearch) {
		p.bufferText = true
		p.gateCalls = false
		return nil
	}
	if event.Kind != gemini.EventText && event.Kind != gemini.EventThought {
		return nil
	}
	if event.Kind == gemini.EventThought && !p.includeThought {
		return nil
	}
	if event.Operation != gemini.SnapshotAppend {
		var aligned bool
		if event, aligned = p.realign(event); !aligned {
			return errSnapshotDiverged
		}
	}
	if event.Kind == gemini.EventText && p.gateCalls {
		safe, held, call := splitCallGate(p.sentText.String(), p.heldText+event.Delta)
		p.gateCalls = !call
		if opening := safe + held; p.holdOpening && !call && p.shouldHoldOpening(opening) {
			p.heldText = opening
			return nil
		}
		p.holdOpening = false
		p.heldText = held
		if safe == "" {
			return nil
		}
		event.Delta = safe
		return p.send(event, emit)
	}
	buffered := p.bufferText
	if event.Kind == gemini.EventThought {
		buffered = p.bufferThought
	}
	if event.Kind == gemini.EventText && p.sentText.Len() == 0 {
		event.Delta = p.heldText + event.Delta
		if strings.TrimSpace(event.Delta) == "" {
			p.heldText = event.Delta
			return nil
		}
		p.heldText = ""
	}
	if buffered || event.Delta == "" {
		return nil
	}
	return p.send(event, emit)
}

// shouldHoldOpening reports whether a tool-enabled opening should remain held:
// hold indefinitely when a quota/refusal predicate is present, hold up to toolOpeningHoldBytes on suspicious cues,
// or release early once a clean clause boundary appears.
func (p *streamProjection) shouldHoldOpening(opening string) bool {
	if p.quotaClaim || p.excuseOpening(opening) {
		return true
	}
	if len(opening) >= toolOpeningHoldBytes {
		return false
	}
	if (p.bridge.readRequested && bareReadPromise(opening)) || suspiciousToolOpening(opening) {
		return true
	}
	if len(opening) >= toolOpeningFastReleaseBytes {
		return false
	}
	return len(opening) < toolOpeningClauseReleaseBytes || !hasClauseBoundary(opening)
}

func hasClauseBoundary(text string) bool {
	return strings.ContainsAny(text, "\n。！？；") ||
		strings.Contains(text, ". ") ||
		strings.Contains(text, "! ") ||
		strings.Contains(text, "? ")
}

// excuseOpening reports whether the held opening contains a quota claim or a refusal predicate within toolRefusalMaxRunes runes, recording quotaClaim if matched
func (p *streamProjection) excuseOpening(opening string) bool {
	p.quotaClaim = matches(toolQuotaClaims, opening)
	return p.quotaClaim || toolRefusalOpening(opening)
}

// keepSentText replaces the final text with what the client received plus any unemitted suffix when upstream rewrote already-emitted content
func (p *streamProjection) keepSentText(output *CandidateOutput) {
	if !p.textRewritten {
		return
	}
	sent := p.sentText.String()
	text := []rune(output.Text)
	output.Text = sent + string(text[min(p.textRunes, len(text)):])
	p.textRunes = utf8.RuneCountInString(sent)
}

// send emits a delta and records the emitted content
func (p *streamProjection) send(event gemini.Event, emit func(gemini.Event) error) error {
	if err := emit(event); err != nil {
		return err
	}
	if event.Kind == gemini.EventThought {
		p.sentThought.WriteString(event.Delta)
	} else {
		p.sentText.WriteString(event.Delta)
		p.textRunes += len([]rune(event.Delta))
		p.visibleOutput = true
	}
	p.emittedOutput = true
	return nil
}

// realign converts a rewritten snapshot event into an append delta following already-emitted content and updates the emitted offset within the new snapshot, preserving verbatim text sent to the client; sets aligned=false if no tail match is found
func (p *streamProjection) realign(event gemini.Event) (result gemini.Event, aligned bool) {
	sent := p.sentText.String()
	if event.Kind == gemini.EventThought {
		sent = p.sentThought.String()
	}
	snapshot := []rune(event.Snapshot)
	position, aligned := alignedLength([]rune(sent), snapshot)
	if !aligned {
		return event, false
	}
	if event.Kind == gemini.EventText {
		p.textRunes, p.heldText = position, ""
		p.textRewritten = p.textRewritten || !strings.HasPrefix(event.Snapshot, sent)
	}
	event.Delta = string(snapshot[position:])
	event.Operation = gemini.SnapshotAppend
	return event, true
}

const (
	// alignWindow is the maximum number of trailing runes from emitted content compared during realignment
	alignWindow = 200
	// alignMinimum is the minimum number of trailing runes required to treat a match as the same content
	alignMinimum = 8
)

// alignedLength returns the rune position of the end of sent within snapshot: len(sent) if sent is still a prefix, otherwise the match for its tail closest to the original position, or aligned=false if no match exists
func alignedLength(sent, snapshot []rune) (position int, aligned bool) {
	prefix := 0
	for prefix < len(sent) && prefix < len(snapshot) && sent[prefix] == snapshot[prefix] {
		prefix++
	}
	if prefix == len(sent) {
		return prefix, true
	}
	text, expected := string(snapshot), len(string(sent))
	distance := func(end int) int { return max(end-expected, expected-end) }
	searchIn := func(start, limit int, tail string) int {
		best := -1
		for offset := start; offset < limit; {
			index := strings.Index(text[offset:limit], tail)
			if index < 0 {
				break
			}
			if end := offset + index + len(tail); best < 0 || distance(end) < distance(best) {
				best = end
			}
			offset += index + 1
		}
		return best
	}
	const localRadius = 4096
	winStart := max(0, expected-localRadius)
	winEnd := min(len(text), expected+localRadius)
	for size := min(len(sent), alignWindow); size >= alignMinimum; size-- {
		tail := string(sent[len(sent)-size:])
		best := searchIn(winStart, winEnd, tail)
		if best < 0 && (winStart > 0 || winEnd < len(text)) {
			best = searchIn(0, len(text), tail)
		}
		if best >= 0 {
			return utf8.RuneCountInString(text[:best]), true
		}
	}
	return 0, false
}

// assistantTurnStart is the assistant turn opening marker at the end of a transcript
const assistantTurnStart = "<|im_start|>assistant\n"

// correctedPrompt inserts the correction instruction as a system block before the trailing assistant turn in a transcript, or appends it to a single-message prompt
func correctedPrompt(prompt, correction string) string {
	if body, transcript := strings.CutSuffix(prompt, assistantTurnStart); transcript {
		return body + "<|im_start|>system\n" + correction + "\n<|im_end|>\n" + assistantTurnStart
	}
	return prompt + "\n\n" + correction
}

// partialCallPattern matches trailing text that could be a partial prefix of a call block start
var partialCallPattern = regexp.MustCompile(`\\?\[\s*(?:C(?:a(?:l(?:l\s*(?:\\?(?::[^\]\r\n\\]*\\?)?)?)?)?)?)?$|\\$`)

// splitCallGate splits pending text after sent into a safe-to-emit prefix and a held suffix: when a call block start appears outside code, everything from the call block onward is held (reporting call immediately unless preceded by an unclosed backtick span on the same line, which waits for newline); otherwise holds any potential call-start prefix and trailing whitespace
func splitCallGate(sent, text string) (safe string, held string, call bool) {
	cut := len(text)
	if callStartPattern.MatchString(text) {
		all := sent + text
		if location := firstCallStart(all); location != nil {
			_, unclosed := codeSpanAt(all, location[0])
			cut, call = max(location[0]-len(sent), 0), !unclosed || strings.Contains(all[location[1]:], "\n")
		}
	}
	if location := partialCallPattern.FindStringIndex(text); location != nil && !call && location[0] < cut {
		cut = location[0]
	}
	cut = len(strings.TrimRightFunc(text[:cut], unicode.IsSpace))
	return text[:cut], text[cut:], call
}

// sessionPolicy defines how a request with a session key behaves when the session is unregistered or cannot be continued
type sessionPolicy int

const (
	// sessionCreate starts a new session and registers it under the session key when unregistered
	sessionCreate sessionPolicy = iota
	// sessionContinue only continues an already-registered session
	sessionContinue
	// sessionRebuild continues a registered session, or rebuilds a new session from full history before first visible output if unregistered or lost
	sessionRebuild
)

// previousResponsePolicy returns the session policy for ID-based sessions: when previous_response_id is given, only continue registered sessions
func previousResponsePolicy(previousResponseID string) sessionPolicy {
	if previousResponseID != "" {
		return sessionContinue
	}
	return sessionCreate
}

func runGeneration(
	ctx context.Context,
	pool *balancer.AccountPool,
	sessionKey string,
	policy sessionPolicy,
	modelName string,
	responseID string,
	media generationMedia,
	thinkingLevel gemini.ThinkingLevel,
	bridge ToolBridge,
	prepare func(*gemini.Client, bool) (string, []gemini.FileData, error),
	onEvent func(gemini.Event) error,
	projection *streamProjection,
) (generationResult, string, error) {
	trace := logging.FromContext(ctx)
	result, accountID, err := runGenerationAttempts(ctx, pool, sessionKey, policy, modelName, responseID, media, thinkingLevel, bridge, prepare, onEvent, projection)
	err = accountSessionError(cancelledError(ctx, err))
	if err != nil {
		trace.SetFailureSource(gemini.FailureSource(err))
		trace.Fail(upstreamStatus(err), err.Error())
		return result, accountID, err
	}
	if usage := result.Accumulator.Usage; usage != nil {
		trace.SetUsage(usage.PromptTokens, usage.ThoughtTokens, usage.CompletionTokens)
		trace.SetAfterFirstTokens(max(0, usage.ThoughtTokens+usage.CompletionTokens-result.FirstEventTokens))
	}
	trace.SetResult(result.ProviderModel, result.Accumulator.Session.CID, string(result.Accumulator.FinishReason))
	plainText := !result.Truncated && result.StopSequence == "" && result.Accumulator.FinishReason == gemini.FinishStop
	if len(bridge.Definitions) > 0 {
		if _, calls, err := bridge.truncated(result.Truncated).Parse(result.Accumulator.Primary().Text); err == nil {
			trace.SetToolCalls(len(calls))
			plainText = plainText && len(calls) == 0
		} else {
			plainText = false
		}
	}
	if plainText {
		result.textSample.record(trace)
	}
	return result, accountID, nil
}

// cancelledError maps failures during admin-initiated request cancellation to 499, leaving other errors unchanged
func cancelledError(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), logging.ErrCancelled) {
		return &gemini.ProtocolError{HTTPStatus: logging.StatusClientClosed, Message: logging.ErrCancelled.Error()}
	}
	return err
}

// accountSessionError turns account session expiration and refresh failures into 503 with the account reason; 401 is reserved for client API key authentication errors
func accountSessionError(err error) error {
	if !errors.Is(err, gemini.ErrSignedOut) {
		return err
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: "Gemini account session expired: " + err.Error(), Retryable: true, Cause: err}
}

func runGenerationAttempts(
	ctx context.Context,
	pool *balancer.AccountPool,
	sessionKey string,
	policy sessionPolicy,
	modelName string,
	responseID string,
	media generationMedia,
	thinkingLevel gemini.ThinkingLevel,
	bridge ToolBridge,
	prepare func(*gemini.Client, bool) (string, []gemini.FileData, error),
	onEvent func(gemini.Event) error,
	projection *streamProjection,
) (generationResult, string, error) {
	trace := logging.FromContext(ctx)
	trace.SetResponseID(responseID)
	visibleOutput := func() bool { return projection != nil && projection.visibleOutput }
	requestedModel := config.MapModel(modelName)
	if err := modelKnown(ctx, pool, modelName); err != nil {
		return generationResult{}, "", err
	}
	trace.SetContinuation("new", "")
	rebuildable := policy == sessionRebuild || isHistoryKey(sessionKey)
	if _, _, _, exists := conversations.get(sessionKey); policy == sessionRebuild && !exists {
		if sessionKey != "" {
			trace.Progress("INFO", "", "Confirmed session not found; rebuilding with full history")
			trace.SetContinuation("rebuild", "session_missing")
		}
		sessionKey = ""
	}
	releaseSession := func() {}
	if sessionKey != "" {
		var err error
		releaseSession, err = conversations.acquire(ctx, sessionKey)
		if err != nil {
			return generationResult{}, "", err
		}
	}
	defer releaseSession()
	var alias string
	if policy == sessionCreate {
		sessionKey, alias = conversations.resolveAlias(sessionKey)
	}
	newSession := policy == sessionCreate || sessionKey == ""
	if policy == sessionCreate && sessionKey != "" {
		_, _, _, exists := conversations.get(sessionKey)
		newSession = !exists
	}

	excludedAccountIDs := make(map[string]struct{})
	// promptTokens holds the input token count when a new-session attempt fails due to context window overflow, so subsequent account selection skips accounts too small for it
	var promptTokens atomic.Int64
	ctx = balancer.ContextWithPromptTokens(ctx, &promptTokens)
	regenerated, regenerating := 0, false
	// corrected counts tool call corrections already applied to this request, bounded by toolCallCorrections so a model that keeps breaking the protocol cannot loop
	corrected := 0
	// Replies claiming tools are unavailable or emitting malformed tool calls are discarded only before first body output and while a fresh session can still be regenerated
	canCorrect := func() bool {
		return corrected < toolCallCorrections && canCorrectBeforeOutput(visibleOutput(), regenerated, sessionKey, newSession, rebuildable)
	}
	ctx = context.WithValue(ctx, correctableKey{}, canCorrect)
	availableAccounts := pool.Size()
	if availableAccounts == 0 {
		return generationResult{}, "", noAccountError(ctx, pool, modelName)
	}
	requestAttempts := 1
	if sessionKey == "" || newSession {
		requestAttempts = accountAttempts(availableAccounts)
	}
	usedRequestAttempts := 0
	// switches counts non-quota account switches, quotaSwitchCount counts quota-related switches, and pinned holds the account for same-account regeneration once non-quota switches are exhausted
	switches, quotaSwitchCount, pinned := 0, 0, ""
	nonQuotaSwitchExhausted := func() bool {
		limit := accountSwitches.Load()
		return limit >= 0 && switches >= int(limit)
	}
	quotaSwitchExhausted := func() bool {
		limit := quotaSwitches.Load()
		return limit >= 0 && quotaSwitchCount >= int(limit)
	}
	// avoid excludes a failed account after a non-quota failure, or pins regeneration to that account once switches are exhausted
	avoid := func(accountID string) {
		if nonQuotaSwitchExhausted() {
			pinned = accountID
			return
		}
		switches++
		excludedAccountIDs[accountID] = struct{}{}
	}
	lastAccountID := ""
	rebuildOnAccount := ""
	lastFailedAt := time.Time{}
	lastFailedAccount := ""
	var lastErr error
	// recoverAccounts waits for account recovery and resets selection if all accounts are rate-limited and recover within 1 minute; never waits after first visible output
	recoverAccounts := func() bool {
		if visibleOutput() || regenerated >= regenerations || !awaitAccountRecovery(ctx, pool, requestedModel) {
			return false
		}
		regenerated++
		usedRequestAttempts = 0
		clear(excludedAccountIDs)
		return true
	}
	// attemptsLeft reports whether account selection can continue, waiting for recovery if all accounts were tried with a rate-limit error under the quota switch limit
	attemptsLeft := func() bool {
		if len(excludedAccountIDs) < availableAccounts || regenerating {
			return true
		}
		return rateLimitError(lastErr) && !quotaSwitchExhausted() && recoverAccounts()
	}
	// retryPending marks that the previous attempt failed and will retry on another account, logging the retry once the next account is acquired
	retryPending := false
	rebuild := func(reason string) {
		trace.SetContinuation("rebuild", reason)
		sessionKey, newSession, requestAttempts = "", true, accountAttempts(availableAccounts)
	}
	for attemptsLeft() {
		selectionKey := sessionKey
		requiredAccount := rebuildOnAccount
		sameAccountRebuild := rebuildOnAccount != ""
		if newSession {
			selectionKey = ""
		} else if sessionKey != "" {
			_, owner, _, ok := conversations.get(sessionKey)
			if !ok || owner == "" {
				if !rebuildable || visibleOutput() {
					return generationResult{}, "", &gemini.ProtocolError{HTTPStatus: 400, Message: "Unknown session key; send the full history to rebuild the session"}
				}
				trace.Progress("INFO", "", "Confirmed session not found; rebuilding with full history")
				rebuild("session_missing")
				continue
			}
			requiredAccount = owner
		}
		trace.SetStage("Waiting for account")
		excluded := excludedAccountIDs
		if pinned != "" {
			excluded = pool.OtherAccounts(pinned)
		}
		if _, excludedLast := excluded[lastFailedAccount]; !lastFailedAt.IsZero() && excludedLast && len(excludedAccountIDs) < availableAccounts {
			if err := waitSwitchInterval(ctx, lastFailedAt, lastFailedAccount, ""); err != nil {
				return generationResult{}, lastAccountID, err
			}
		}
		acquire := pool.AcquireForGeneration
		if requiredAccount != "" {
			selectionKey = requiredAccount
		}
		var client *gemini.Client
		var accountID string
		var releaseRequest func()
		var localExclusive bool
		var err error
		if requiredAccount != "" {
			client, accountID, releaseRequest, err = pool.AcquireForConversation(ctx, selectionKey, requestedModel, excluded)
		} else {
			client, accountID, releaseRequest, localExclusive, err = acquire(ctx, selectionKey, requestedModel, excluded)
		}
		if err != nil {
			return generationResult{}, accountID, err
		}
		rebuildOnAccount = ""
		if client == nil && sameAccountRebuild && !visibleOutput() {
			trace.Progress("INFO", accountID, "Original session account unavailable; re-selecting account with full history")
			continue
		}
		if client == nil && bridge.correction == correctReadPromise {
			return generationResult{}, lastAccountID, lastErr
		}
		if client == nil && regenerating {
			regenerating = false
			clear(excludedAccountIDs)
			continue
		}
		attemptRegenerating := regenerating
		regenerating = false
		if client == nil {
			if sessionKey != "" && !newSession && accountID != "" {
				reason := pool.PublicAccountReason(ctx, accountID, requestedModel)
				if rebuildable && !visibleOutput() {
					trace.Progress("INFO", accountID, "Original session account unavailable; re-selecting account with full history", "reason", reason)
					rebuild("account_unavailable")
					continue
				}
				return generationResult{}, accountID, &gemini.ProtocolError{HTTPStatus: 503, Message: fmt.Sprintf("The Gemini Web account that holds this conversation is unavailable (%s) and the conversation has no saved history to continue on another account", reason)}
			}
			if (lastErr == nil || rateLimitError(lastErr) && !quotaSwitchExhausted()) && recoverAccounts() {
				continue
			}
			if lastErr != nil {
				return generationResult{}, lastAccountID, lastErr
			}
			return generationResult{}, accountID, noAccountError(ctx, pool, requestedModel)
		}
		if err := waitSwitchInterval(ctx, lastFailedAt, lastFailedAccount, accountID); err != nil {
			releaseRequest()
			return generationResult{}, lastAccountID, err
		}
		if retryPending {
			trace.RetryLastAttempt()
			retryPending = false
		}
		if projection != nil && !projection.visibleOutput {
			holdLocal := projection.holdLocalText
			*projection = *newStreamProjection(projection.bridge, projection.includeThought)
			if holdLocal {
				projection.holdForLocalMCP()
			}
		}
		attemptSessionKey, attemptNewSession := sessionKey, newSession
		var primaryLocalCalled, hedgeLocalCalled atomic.Bool
		run := func(ctx context.Context, client *gemini.Client, accountID string, emit func(gemini.Event) error) (generationResult, error) {
			return runGenerationWithClient(ctx, pool, client, accountID, attemptSessionKey, attemptNewSession, requestedModel, responseID, media, thinkingLevel, bridge, prepare, &primaryLocalCalled, emit)
		}
		var target *hedgeTarget
		// A slow continuation must not race an unrelated account or a fresh web chat.
		if !localExclusive {
			if delay, ok := hedgeDelay(requestedModel); ok && bridge.correction != correctReadPromise && newSession && !sameAccountRebuild {
				hedgeSessionKey := sessionKey
				target = &hedgeTarget{delay: delay, excluded: excludedAccountIDs, run: func(ctx context.Context, client *gemini.Client, accountID string, emit func(gemini.Event) error) (generationResult, error) {
					return runGenerationWithClient(ctx, pool, client, accountID, hedgeSessionKey, true, requestedModel, responseID, media, thinkingLevel, bridge, prepare, &hedgeLocalCalled, emit)
				}}
			}
		}
		result, winnerID, winnerWasHedge, err := raceFirstEvent(ctx, pool, requestedModel, client, accountID, releaseRequest, !localExclusive, run, onEvent, target)
		accountID = winnerID
		if err == nil {
			recordBudgetGuardOutcome(sessionKey, requestedModel, nil)
			conversations.rememberWinner(pool, result, accountID, alias)
			result.Model = cmp.Or(result.Model, requestedModel)
			if projection != nil {
				projection.keepSentText(result.Accumulator.candidate(0))
			}
			return result, accountID, nil
		}
		if isBudgetFailureError(err) {
			nextLevel := recordBudgetGuardOutcome(sessionKey, requestedModel, err)
			trace.Progress("WARN", accountID, "Escalating adaptive response budget guard after upstream generation failure", "budget_guard_level", nextLevel)
		}
		if lastErr == nil || !isAccountContextError(err) {
			lastErr, lastAccountID = err, accountID
		}
		lastFailedAt, lastFailedAccount = time.Now(), accountID
		if tokens := accountContextTokens(err); tokens > int(promptTokens.Load()) {
			promptTokens.Store(int64(tokens))
			trace.Progress("WARN", accountID, "Excluding account whose context window cannot fit the request", "required_tokens", tokens)
		}
		if ctx.Err() != nil {
			return generationResult{}, accountID, err
		}
		winnerLocalCalled := primaryLocalCalled.Load()
		if winnerWasHedge {
			winnerLocalCalled = hedgeLocalCalled.Load()
		}
		if winnerLocalCalled {
			status := upstreamStatus(err)
			if status < 400 {
				status = http.StatusBadGateway
			}
			trace.AttemptFailed(accountID, status, err)
			return generationResult{}, accountID, &gemini.ProtocolError{
				HTTPStatus: status,
				Code:       status,
				Message:    fmt.Sprintf("local tool already executed; stopping automatic retries to avoid duplicate execution: %s", err.Error()),
				Retryable:  false,
				Cause:      err,
			}
		}
		var mismatch *outputMismatchError
		if bridge.correction == correctReadPromise { // never loop a failed repair
			return generationResult{}, accountID, err
		}
		if errors.As(err, &mismatch) && mismatch.correction != noToolCorrection {
			bridge.correction, bridge.callError = mismatch.correction, mismatch.callError
			switch mismatch.correction {
			case correctReadPromise:
				// No visible output or tool execution. Rebuild from the caller's full input on the same account.
				trace.AttemptFailed(accountID, upstreamStatus(err), err)
				pinned = accountID
				rebuild("tool_output_mismatch")
				regenerated++
				regenerating, retryPending = true, true
				continue
			case correctToolCallError:
				// The model broke the call protocol or its argument schema; regenerate with the parser error injected as a correction notice, bounded so it cannot loop
				if !canCorrect() {
					return generationResult{}, accountID, err
				}
				corrected++
				trace.AttemptFailed(accountID, upstreamStatus(err), err)
				trace.Progress("WARN", accountID, "Regenerating after malformed tool call", "correction", corrected, "reason", mismatch.callError)
				retryPending, regenerating = true, true
				if sessionKey != "" && !newSession && rebuildable {
					rebuild("tool_call_error")
				}
				continue
			}
		}
		if errors.Is(err, gemini.ErrConversationLost) && rebuildable && !newSession && !visibleOutput() {
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			trace.Progress("INFO", accountID, "Original web session cannot be safely continued; preferring full history on the same account")
			retryPending = true
			rebuildOnAccount = accountID
			rebuild("conversation_lost")
			continue
		}
		if isSessionAccountChanged(err) && rebuildable && !newSession && !visibleOutput() {
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			sessionKey, newSession, requestAttempts = "", true, availableAccounts
			continue
		}
		if errors.Is(err, gemini.ErrGuestAttachments) && !pool.RetryAfter(ctx, requestedModel).IsZero() && (sessionKey == "" || newSession || rebuildable) {
			retrying := recoverAccounts()
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			retryPending = retrying
			if !retrying {
				return generationResult{}, accountID, noAccountError(ctx, pool, requestedModel)
			}
			if sessionKey != "" && !newSession {
				rebuild("guest_attachments")
			} else {
				sessionKey, newSession, requestAttempts = "", true, accountAttempts(availableAccounts)
			}
			continue
		}
		if rebuildable && sessionKey != "" && !newSession && !visibleOutput() && (isAccountContextError(err) || errors.Is(err, gemini.ErrGuestAttachments) || retryableAccountError(err)) {
			transient := transientGenerationError(err)
			isQuota := quotaSwitchError(err)
			if isQuota && quotaSwitchExhausted() || !isAccountContextError(err) && !errors.Is(err, gemini.ErrGuestAttachments) && !isQuota && !transient && nonQuotaSwitchExhausted() {
				trace.AttemptFailed(accountID, upstreamStatus(err), err)
				return generationResult{}, accountID, err
			}
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			retryPending = true
			switch {
			case isAccountContextError(err) || errors.Is(err, gemini.ErrGuestAttachments):
				excludedAccountIDs[accountID] = struct{}{}
			case isQuota:
				quotaSwitchCount++
				excludedAccountIDs[accountID] = struct{}{}
			default:
				avoid(accountID)
			}
			if transient && !visibleOutput() && regenerated < regenerations {
				regenerated++
				regenerating = true
			}
			switch {
			case isAccountContextError(err):
				rebuild("context_limit")
			case errors.Is(err, gemini.ErrGuestAttachments):
				rebuild("guest_attachments")
			case gemini.IsHighDemandModelMismatch(err):
				rebuild("high_demand")
			case isOutputMismatchError(err):
				rebuild("output_mismatch")
			case isQuota:
				rebuild("quota")
			default:
				rebuild("retryable_failure")
			}
			continue
		}
		if isAccountContextError(err) {
			if sessionKey != "" && !newSession {
				return generationResult{}, accountID, err
			}
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			retryPending = true
			excludedAccountIDs[accountID] = struct{}{}
			regenerating = attemptRegenerating
			continue
		}
		if transientGenerationError(err) && (sessionKey == "" || newSession) && regenerated < regenerations && !visibleOutput() {
			regenerated++
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			retryPending = true
			avoid(accountID)
			regenerating = true
			continue
		}
		isQuota := quotaSwitchError(err)
		limitHit := false
		if isQuota {
			limitHit = quotaSwitchExhausted()
		} else {
			usedRequestAttempts++
			limitHit = usedRequestAttempts >= requestAttempts || nonQuotaSwitchExhausted()
		}
		if (sessionKey != "" && !newSession) || limitHit || !retryableAccountError(err) || visibleOutput() {
			retrying := rateLimitError(err) && !limitHit && retryableAccountError(err) && recoverAccounts()
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			retryPending = retrying
			if retrying {
				continue
			}
			return generationResult{}, accountID, err
		}
		if isQuota {
			quotaSwitchCount++
		} else {
			switches++
		}
		trace.AttemptFailed(accountID, upstreamStatus(err), err)
		retryPending = true
		excludedAccountIDs[accountID] = struct{}{}
	}
	return generationResult{}, lastAccountID, lastErr
}

// accountSwitches is the maximum number of account switches per request on non-quota failures; < 0 tries each available account once
var accountSwitches atomic.Int64

// quotaSwitches is the maximum number of account switches per request on quota exhaustion; < 0 means unlimited
var quotaSwitches atomic.Int64

// accountSwitchInterval is the minimum wait (ns) before switching to another account within the same request; 0 disables
var accountSwitchInterval atomic.Int64

func init() {
	accountSwitches.Store(-1)
	quotaSwitches.Store(-1)
}

// SetAccountSwitches sets the maximum account switches per request on non-quota failures (< 0 tries each available account once), taking effect on the next request
func SetAccountSwitches(limit int) {
	accountSwitches.Store(int64(limit))
}

// SetQuotaSwitches sets the maximum account switches per request on quota exhaustion (< 0 means unlimited), taking effect on the next request
func SetQuotaSwitches(limit int) {
	quotaSwitches.Store(int64(limit))
}

// SetAccountSwitchInterval sets the minimum wait before switching to another account within the same request (0 disables), taking effect on the next request
func SetAccountSwitchInterval(interval time.Duration) {
	accountSwitchInterval.Store(int64(max(interval, 0)))
}

// waitSwitchInterval waits ACCOUNT_SWITCH_INTERVAL from the previous failure before switching to another account within the same request; skipped for same-account regeneration or when disabled, returning immediately if ctx is cancelled
func waitSwitchInterval(ctx context.Context, failedAt time.Time, failedAccount, nextAccount string) error {
	interval := time.Duration(accountSwitchInterval.Load())
	if interval <= 0 || failedAt.IsZero() || nextAccount == failedAccount {
		return nil
	}
	wait := time.Until(failedAt.Add(interval))
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// accountAttempts returns the maximum number of accounts a new-session request tries on non-quota failures
func accountAttempts(available int) int {
	if limit := accountSwitches.Load(); limit >= 0 {
		return min(available, int(limit)+1)
	}
	return available
}

// awaitAccountRecovery waits for recovery when all accounts are cooling down and the earliest recovers within modelRecoveryWindow, returning whether the wait completed
func awaitAccountRecovery(ctx context.Context, pool *balancer.AccountPool, modelID string) bool {
	recoverAt := pool.RetryAfter(ctx, modelID)
	wait := time.Until(recoverAt)
	if recoverAt.IsZero() || wait > recoveryWindow(pool) {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(wait):
		return true
	}
}

// regenerations is the maximum number of regenerations when a stream breaks, returns 5xx, emits fixed failure text, or mismatches output requirements before first visible output; switches to other accounts first and falls back to the failed account if none remain
const regenerations = 3

// markLocalToolEvent marks localToolCalled only for requests backed by a Custom MCP app so ordinary -task Remy progress does not block retries.
func markLocalToolEvent(event gemini.Event, model gemini.Model, called *atomic.Bool) {
	if event.Kind == gemini.EventMCPTool && model.CustomAppID != "" && called != nil {
		called.Store(true)
	}
}

func runGenerationWithClient(
	ctx context.Context,
	pool *balancer.AccountPool,
	client *gemini.Client,
	accountID string,
	sessionKey string,
	allowNewSession bool,
	requestedModel string,
	responseID string,
	media generationMedia,
	thinkingLevel gemini.ThinkingLevel,
	bridge ToolBridge,
	prepare func(*gemini.Client, bool) (string, []gemini.FileData, error),
	localToolCalled *atomic.Bool,
	onEvent func(gemini.Event) error,
) (generationResult, error) {
	trace := logging.FromContext(ctx)
	trace.AccountReady(accountID, requestedModel)

	model, err := client.ResolveModel(requestedModel)
	if err != nil {
		return generationResult{}, &gemini.ProtocolError{HTTPStatus: 404, Message: err.Error()}
	}
	if model.CustomAppID != "" {
		trace.SetLocalMCP(true)
	}
	var conversation *gemini.ConversationState
	continuation := false
	contextTokens := 0
	prevToolTokens := 0
	existingCID := ""
	existingSaved := false
	if sessionKey != "" {
		var boundAccountID string
		if entry, ok := conversations.lookup(sessionKey, false); !ok {
			if !allowNewSession {
				pool.ClearSession(sessionKey)
				return generationResult{}, &gemini.ProtocolError{HTTPStatus: 400, Message: fmt.Sprintf("Unknown session key %q", sessionKey)}
			}
			conversation = gemini.NewConversationState()
			boundAccountID = accountID
		} else {
			conversation = gemini.NewConversationStateFrom(entry.snapshot)
			boundAccountID = entry.accountID
			contextTokens = entry.contextTokens
			prevToolTokens = entry.toolTokens
			continuation = true
			snap := conversation.Snapshot()
			existingCID, existingSaved = snap.CID, snap.Saved
		}
		if boundAccountID != accountID {
			return generationResult{}, &sessionAccountChangedError{err: &gemini.ProtocolError{HTTPStatus: 409, Message: "Account bound to this session has changed; please start a new session"}}
		}
	}
	defer conversations.hold(existingCID)()
	mode := "full_history"
	if continuation {
		mode = "continuation"
	}
	trace.Progress("DEBUG", accountID, "Selected web chat path", "mode", mode)
	prompt, files, err := prepare(client, continuation)
	trace.SetMedia(len(files))
	if err != nil {
		var protocolErr *gemini.ProtocolError
		if errors.As(err, &protocolErr) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return generationResult{}, err
		}
		return generationResult{}, &gemini.ProtocolError{HTTPStatus: 400, Message: err.Error()}
	}
	if bridge.correction != noToolCorrection {
		prompt = correctedPrompt(prompt, bridge.toolCorrection())
	}
	if len(bridge.Definitions) > 0 && AdaptiveResponseBudgetEnabled() {
		level := budgetGuardLevel(sessionKey, requestedModel)
		prompt = applyBudgetGuardToPrompt(prompt, level)
		if level > 0 {
			trace.Progress("INFO", accountID, "Applied adaptive response budget recovery hint", "budget_guard_level", level)
		}
	}
	currentToolTokens := bridge.activeToolProtocolTokens(continuation, prompt)
	overlapToolTokens := 0
	savedToolTokens := currentToolTokens
	if continuation {
		overlapToolTokens = min(prevToolTokens, currentToolTokens)
		savedToolTokens = max(prevToolTokens, currentToolTokens)
	}
	promptTokens := max(0, contextTokens-overlapToolTokens) + tokencount.Content(prompt) + mediaTokens(files)
	if contextWindow := client.ContextWindow(); contextWindow > 0 && promptTokens > contextWindow {
		contextErr := &accountContextError{err: &gemini.ProtocolError{
			HTTPStatus: 413,
			Message:    fmt.Sprintf("prompt is too long: %d tokens > %d maximum (account context window)", promptTokens, contextWindow),
		}}
		if !continuation {
			contextErr.tokens = promptTokens
		}
		return generationResult{}, contextErr
	}
	feature := gemini.Feature(0)
	if media.requireImage {
		feature = gemini.FeatureImage
	}
	accumulator := NewEventAccumulator()
	cutter := newStopCutter(bridge.Stop)
	limit := newOutputLimit(bridge.MaxTokens)
	if cutter != nil {
		cutter.toolCalls = len(bridge.Definitions) > 0
	}
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	if onEvent != nil {
		if err := onEvent(gemini.Event{Kind: gemini.EventMetadata, Usage: &gemini.Usage{PromptTokens: promptTokens, TotalTokens: promptTokens}}); err != nil {
			return generationResult{}, adapterEmitError{err: err}
		}
	}
	firstEventSeen := false
	firstEventTokens := 0
	var textSample upstreamTextSample
	handle := func(event gemini.Event) error {
		if cutter != nil && cutter.matched != "" || limit != nil && limit.hit {
			return nil
		}
		observedAt := time.Now()
		isContent := false
		switch event.Kind {
		case gemini.EventText, gemini.EventThought, gemini.EventCode, gemini.EventMedia, gemini.EventImageProgress:
			if event.Candidate == 0 {
				isContent = true
				trace.UpstreamEvent(string(event.Kind))
			}
		}
		if event.Kind == gemini.EventMetadata && event.Metadata != nil {
			metadata := *event.Metadata
			metadata.ModelName = actualProviderModel(client, model, event.Metadata)
			event.Metadata = &metadata
		}
		markLocalToolEvent(event, model, localToolCalled)
		if err := accumulator.Apply(event); err != nil {
			return err
		}
		textSample.observe(event, accumulator, observedAt)
		if isContent && !firstEventSeen {
			firstEventSeen = true
			firstUsage := estimatedUsage(accumulator, 0)
			firstEventTokens = firstUsage.ThoughtTokens + firstUsage.CompletionTokens
		}
		if limit != nil {
			var hit bool
			if event, hit = limit.apply(accumulator, event); hit {
				stopStream()
			}
		}
		if cutter != nil && event.Kind == gemini.EventText && event.Candidate == 0 {
			delta, hit := cutter.cut(accumulator.Primary().Text)
			if hit {
				stopStream()
			}
			if event.Operation == gemini.SnapshotAppend {
				if delta == "" {
					return nil
				}
				event = gemini.Event{Kind: gemini.EventText, Operation: gemini.SnapshotAppend, Delta: delta}
			} else {
				event.Snapshot = cutter.text[:cutter.sent]
			}
		}
		if onEvent != nil {
			if err := onEvent(event); err != nil {
				return adapterEmitError{err: err}
			}
		}
		return nil
	}
	var claim *tipClaim
	var createdSessions []gemini.ConversationSnapshot
	var localReqID string
	var localToolCalledFn func() bool
	var mcpCalls []gemini.MCPToolCall
	takenLocal := false
	if model.CustomAppID != "" {
		localReqID = beginLocalMCPRequest(accountID)
		localToolCalledFn = func() bool {
			return localMCPToolCalled(localReqID)
		}
	}
	defer func() {
		if localReqID != "" && !takenLocal {
			if _, called := finishLocalMCPRequest(localReqID); called && localToolCalled != nil {
				localToolCalled.Store(true)
			}
		}
	}()
	err = client.Stream(streamCtx, gemini.GenerateRequest{
		Prompt:           prompt,
		Model:            model.ID,
		ThinkingLevel:    thinkingLevel,
		ThinkingExplicit: allowTaskThinking(media.thinkingExplicit),
		Feature:          feature,
		AspectRatio:      media.aspectRatio,
		ImageCount:       media.imageCount,
		Files:            files,
		Conversation:     conversation,
		BeginContinuation: func(parent gemini.ConversationSnapshot) (branch bool, err error) {
			branch, claim, err = conversations.beginContinuation(parent)
			if parent.CID != "" {
				if err != nil {
					trace.Progress("DEBUG", accountID, "Web chat parent turn unconfirmed; rejecting incremental continuation")
				} else {
					mode := "delta"
					if branch {
						mode = "branch"
					}
					trace.SetContinuation(mode, "")
					trace.Progress("DEBUG", accountID, "Verified web chat parent turn", "branch_from_parent", branch)
				}
			}
			return branch, err
		},
		ClientTools:     len(bridge.Definitions) > 0,
		LocalToolCalled: localToolCalledFn,
		OnSession: func(snapshot gemini.ConversationSnapshot) {
			if snapshot.CID != "" {
				createdSessions = append(createdSessions, snapshot)
			}
		},
	}, handle)
	if len(createdSessions) == 0 && accumulator.Session.CID != "" {
		createdSessions = append(createdSessions, accumulator.Session)
	}
	for _, snapshot := range createdSessions {
		if snapshot.CID == "" {
			continue
		}
		if !conversations.isTemporary(snapshot.CID) && (!client.TemporaryChats() || !snapshot.Saved || snapshot.CID == existingCID && existingSaved) {
			continue
		}
		if snapshot.ModelMode == 0 {
			snapshot.ModelMode = model.Mode
		}
		conversations.markTemporaryChat(snapshot, accountID, model.Variant, snapshot.ThinkingLevel)
	}
	if (cutter != nil && cutter.matched != "" || limit != nil && limit.hit) && errors.Is(err, context.Canceled) && ctx.Err() == nil {
		err = nil
	}
	if err == nil && cutter != nil {
		if cutter.matched != "" {
			accumulator.candidate(0).Text = cutter.text[:cutter.cutAt]
			accumulator.FinishReason = gemini.FinishStop
		} else if rest := cutter.rest(); rest != "" && onEvent != nil {
			if err := onEvent(gemini.Event{Kind: gemini.EventText, Operation: gemini.SnapshotAppend, Delta: rest}); err != nil {
				return generationResult{}, adapterEmitError{err: err}
			}
		}
	}
	if err != nil && len(bridge.Definitions) > 0 && ctx.Err() == nil && !errors.As(err, new(adapterEmitError)) && callsComplete(accumulator.Primary().Text) {
		if _, calls, parseErr := bridge.Parse(accumulator.Primary().Text); parseErr == nil && len(calls) > 0 {
			trace.AttemptFailed(accountID, upstreamStatus(err), err)
			trace.Progress("WARN", accountID, "Upstream errored after completing function calls; finishing normally with received calls", "reason", err.Error())
			accumulator.FinishReason, err = gemini.FinishStop, nil
		}
	}
	if err != nil {
		if usage := estimatedUsage(accumulator, promptTokens); usage.CompletionTokens+usage.ThoughtTokens > 0 {
			trace.AddAttemptUsage(usage.PromptTokens, usage.ThoughtTokens, usage.CompletionTokens)
		}
		return generationResult{}, err
	}
	if media.requireImage {
		generatedImage := false
		for _, media := range accumulator.Primary().Media {
			if media.Type == gemini.MediaGeneratedImage {
				generatedImage = true
				break
			}
		}
		if !generatedImage {
			message := "Gemini Web did not return a generated image"
			if text := strings.TrimSpace(accumulator.Primary().Text); text != "" {
				message += ": " + text
			}
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: message, Retryable: true}}
		}
	}
	primary := accumulator.Primary()
	truncated := limit != nil && limit.hit
	if truncated && len(bridge.Definitions) > 0 {
		accumulator.candidate(0).Text = dropUnfinishedCalls(primary.Text)
		primary = accumulator.Primary()
	}
	if strings.TrimSpace(primary.Text) == "" && len(primary.Codes) == 0 && len(primary.Media) == 0 && (cutter == nil || cutter.matched == "") && !truncated {
		return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: "Gemini Web completed the response without text, code, media, or tool calls", Retryable: true}}
	}
	if (len(bridge.Definitions) > 0 || len(bridge.JSONSchema) > 0 || len(bridge.Enum) > 0) && !truncated {
		reply := bridge.parseReply(primary.Text)
		correctable, _ := ctx.Value(correctableKey{}).(func() bool)
		canCorrect := correctable != nil && correctable() && ctx.Err() == nil
		if reply.err != nil && !errors.Is(reply.err, errMissingRequiredCall) {
			if len(bridge.Definitions) > 0 {
				// Report the parser error back to the model and ask for a corrected reply; the attempt loop bounds how often this may happen
				return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: reply.err.Error(), Retryable: true}, correction: correctToolCallError, callError: reply.err.Error()}
			}
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: reply.err.Error(), Retryable: true}, validation: true}
		}
		if reply.dropped != nil && canCorrect && len(bridge.Definitions) > 0 {
			// Complete calls were salvaged, but a malformed block followed them: try once to get a fully valid reply
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: reply.dropped.Error(), Retryable: true}, correction: correctToolCallError, callError: reply.dropped.Error()}
		}
		if canCorrect {
			switch kind := bridge.missingToolCorrection(primary.Text, reply.calls); kind {
			case correctToolRefusal:
				return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: "Response claimed tool call quota was exhausted or tools were unavailable", Retryable: true}, correction: kind}
			case correctReadPromise:
				if (cutter == nil || cutter.matched == "") && len(primary.Codes)+len(primary.Media)+len(primary.Citations) == 0 {
					return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: "Model only promised to read files without emitting a tool call", Retryable: true}, correction: kind}
				}
			}
		}
		if reply.err != nil {
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: reply.err.Error(), Retryable: true}}
		}
	}
	if accumulator.Usage == nil {
		accumulator.Usage = estimatedUsage(accumulator, promptTokens)
	}

	if conversation == nil && accumulator.Session.CID != "" {
		session := accumulator.Session
		session.ModelMode = model.Mode
		conversation = gemini.NewConversationStateFrom(session)
	}
	if conversation != nil {
		if accumulator.Session.CID != "" {
			conversation.Update(accumulator.Session)
		}
		accumulator.Session = conversation.Snapshot()
	}

	providerModel := actualProviderModel(client, model, accumulator.Metadata)
	for _, media := range accumulator.Primary().Media {
		if media.Type == gemini.MediaGeneratedImage && media.Generator != "" {
			providerModel = media.Generator
			break
		}
	}
	if len(bridge.SearchDomains) > 0 || len(bridge.SearchBlocked) > 0 {
		for _, candidate := range accumulator.Candidates {
			candidate.Citations = slices.DeleteFunc(candidate.Citations, func(citation gemini.Citation) bool {
				return !domainsPermit(citation.URL, bridge.SearchDomains, bridge.SearchBlocked)
			})
		}
	}
	result := generationResult{
		claim:         claim,
		Model:         model.ID,
		Accumulator:   accumulator,
		Client:        client,
		ResponseID:    responseID,
		ProviderModel: providerModel,
	}
	if continueSession.Load() && !client.Guest() {
		result.ConversationID = accumulator.Session.CID
	}
	if cutter != nil {
		result.StopSequence = cutter.matched
	}
	result.Truncated = truncated
	result.FirstEventTokens = firstEventTokens
	result.ToolTokens = savedToolTokens
	if localReqID != "" && !takenLocal {
		var called bool
		mcpCalls, called = finishLocalMCPRequest(localReqID)
		if called && localToolCalled != nil {
			localToolCalled.Store(true)
		}
		takenLocal = true
	}
	if model.CustomAppID != "" {
		result.MCPCalls = mcpCalls
	}
	result.textSample = textSample
	return result, nil
}

// estimatedUsage estimates token usage from local counts of received text, code, and thoughts; generated images count toward reply tokens per Gemini API image model rules
func estimatedUsage(accumulator *EventAccumulator, promptTokens int) *gemini.Usage {
	primary := accumulator.Primary()
	completionTokens := tokencount.Text(primary.Text)
	for _, code := range primary.Codes {
		completionTokens += tokencount.Text(code.Content)
	}
	for _, media := range primary.Media {
		switch media.Type {
		case gemini.MediaGeneratedImage:
			completionTokens += generatedImageTokens(media.Width, media.Height)
		case gemini.MediaGeneratedVideo:
			completionTokens += generatedVideoTokens(media.Width, media.Height)
		}
	}
	thoughtTokens := tokencount.Text(primary.Thought)
	return &gemini.Usage{
		PromptTokens: promptTokens, CompletionTokens: completionTokens, ThoughtTokens: thoughtTokens,
		TotalTokens: promptTokens + completionTokens + thoughtTokens,
	}
}

// generatedImageTokens returns the output token count for one generated image per Gemini 3.1 Flash Image rules: 747, 1120, 1680 for longest side <= 512, 1024, 2048 px respectively, 2520 if larger, and 1120 (1024) when unknown
func generatedImageTokens(width, height int) int {
	switch side := max(width, height); {
	case side == 0 || side > 512 && side <= 1024:
		return 1120
	case side <= 512:
		return 747
	case side <= 2048:
		return 1680
	}
	return 2520
}

// videoSegmentSeconds is the duration of a single Create video generation
const videoSegmentSeconds = 10

// generatedVideoTokens returns the output token count for a generated video per Gemini Omni 1.2 Flash rules: 1931, 5792, 8688 per second for shortest side <= 360, 720, 1080 px respectively, 17376 if larger, and 720 when unknown
func generatedVideoTokens(width, height int) int {
	perSecond := 17376
	switch side := min(width, height); {
	case side == 0 || side > 360 && side <= 720:
		perSecond = 5792
	case side <= 360:
		perSecond = 1931
	case side <= 1080:
		perSecond = 8688
	}
	return perSecond * videoSegmentSeconds
}

func retryableAccountError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var emitErr adapterEmitError
	if errors.As(err, &emitErr) {
		return false
	}
	var protocolErr *gemini.ProtocolError
	if errors.As(err, &protocolErr) {
		return protocolErr.Retryable
	}
	return true
}

func transientGenerationError(err error) bool {
	return gemini.TransientError(err) || isOutputMismatchError(err) || gemini.IsHighDemandModelMismatch(err)
}

func isOutputMismatchError(err error) bool {
	var mismatch *outputMismatchError
	return errors.As(err, &mismatch) || errors.Is(err, gemini.ErrUpstreamFailureText)
}

func isAccountContextError(err error) bool {
	var contextErr *accountContextError
	return errors.As(err, &contextErr)
}

func isSessionAccountChanged(err error) bool {
	var changed *sessionAccountChangedError
	return errors.As(err, &changed)
}

// accountContextTokens returns the required input token count when a new-session attempt failed due to insufficient account context window, or 0 otherwise
func accountContextTokens(err error) int {
	var contextErr *accountContextError
	if errors.As(err, &contextErr) {
		return contextErr.tokens
	}
	return 0
}

// publicModelID returns the public model ID for responses: aliases resolve to their targets, legacy IDs to their current IDs, and gemini-default resolves to the shared default model across ready accounts (or guest session) when identical
func publicModelID(pool *balancer.AccountPool, requested string) string {
	id := gemini.CanonicalModelID(config.MapModel(requested))
	if id != gemini.DefaultModelID {
		return id
	}
	accounts := pool.CatalogAccounts()
	if slices.ContainsFunc(accounts, func(account balancer.CatalogAccount) bool { return account.Ready && !account.Guest }) {
		accounts = slices.DeleteFunc(accounts, func(account balancer.CatalogAccount) bool { return account.Guest })
	}
	resolved := ""
	for _, account := range accounts {
		if !account.Ready {
			continue
		}
		model, err := account.Client.ResolveModel(id)
		if err != nil {
			continue
		}
		if resolved != "" && resolved != model.ID {
			return id
		}
		resolved = model.ID
	}
	return cmp.Or(resolved, id)
}

// actualProviderModel returns the upstream model ID that actually responded: uses the variant ID when verified for variant models, otherwise looks up upstream model name and hash in the account catalog
func actualProviderModel(client *gemini.Client, requested gemini.Model, metadata *gemini.EventMetadataData) string {
	requestedModel := requested.ID
	if metadata == nil {
		return requestedModel
	}
	if requested.Variant != "" && requested.ServedBy(*metadata) {
		if model, err := client.ResolveModel(requested.Variant); err == nil {
			return model.ID
		}
	}
	for _, value := range []string{metadata.ModelName, metadata.ModelHash} {
		if value == "" {
			continue
		}
		if model, err := client.ResolveModel(value); err == nil {
			return model.ID
		}
	}
	if metadata.ModelName != "" {
		return metadata.ModelName
	}
	if metadata.ModelHash != "" {
		return metadata.ModelHash
	}
	return requestedModel
}

// Peak load shedding also returns 429 without consuming quota, so it should not trigger account cooldown waits or in-place continuation retries.
func rateLimitError(err error) bool {
	return upstreamStatus(err) == http.StatusTooManyRequests && !gemini.IsHighDemandModelMismatch(err)
}

// quotaSwitchError reports whether an error reflects quota exhaustion or rate limiting, governed by MAX_QUOTA_SWITCHES
func quotaSwitchError(err error) bool {
	return rateLimitError(err) || usageLimitError(err)
}

// usageLimitError reports whether an error is the web usage limit code 1037 or post-exhaustion model downgrade, triggering a usage fetch and cooldown until reset
func usageLimitError(err error) bool {
	var protocolErr *gemini.ProtocolError
	return errors.As(err, &protocolErr) && protocolErr.Code == 1037 ||
		errors.Is(err, gemini.ErrModelMismatch) && !gemini.IsHighDemandModelMismatch(err)
}
