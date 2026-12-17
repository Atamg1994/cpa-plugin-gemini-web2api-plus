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

// generationMedia specifies generated media requirements for a request
type generationMedia struct {
	// requireImage indicates the request must return a generated image
	requireImage bool
	// aspectRatio specifies the aspect ratio for generated media
	aspectRatio string
}

type generationResult struct {
	Accumulator    *EventAccumulator
	Client         *gemini.Client
	ConversationID string
	ResponseID     string
	Model          string
	ProviderModel  string
	// StopSequence is the stop sequence that truncated the text
	StopSequence string
	// Truncated indicates output was truncated after reaching the requested output token limit
	Truncated bool
}

type adapterEmitError struct{ err error }

func (e adapterEmitError) Error() string { return e.err.Error() }
func (e adapterEmitError) Unwrap() error { return e.err }

type accountContextError struct {
	err *gemini.ProtocolError
	// tokens is the required input token count when a new session fails due to context window limits, used to skip accounts with insufficient context windows
	tokens int
}

func (e *accountContextError) Error() string { return e.err.Error() }
func (e *accountContextError) Unwrap() error { return e.err }

type sessionAccountChangedError struct {
	err *gemini.ProtocolError
}

func (e *sessionAccountChangedError) Error() string { return e.err.Error() }
func (e *sessionAccountChangedError) Unwrap() error { return e.err }

// outputMismatchError is a retryable error when a reply violates requested output format: validation means structured output failed parsing/validation; correction means the reply claimed tools are unavailable and regeneration appends a correction note
type outputMismatchError struct {
	err        *gemini.ProtocolError
	validation bool
	correction bool
}

// correctableKey is the context key for reporting whether the current reply can be discarded and regenerated with a correction note
type correctableKey struct{}

// toolOpeningHoldBytes is the number of leading text bytes held back on tool-enabled replies; real-time streaming begins only if no tool-refusal predicate appears within this window
const toolOpeningHoldBytes = 600

func (e *outputMismatchError) Error() string { return e.err.Error() }
func (e *outputMismatchError) Unwrap() error { return e.err }

// errSnapshotDiverged indicates upstream rewrote content already sent to the client and no continuation point could be found, triggering resumption from sent content
var errSnapshotDiverged = &gemini.ProtocolError{HTTPStatus: 502, Message: "Gemini Web rewrote already-emitted content"}

type streamProjection struct {
	bridge        ToolBridge
	bufferText    bool
	bufferThought bool
	// gateCalls holds text until end-of-reply while still streaming the portion before call blocks in real time
	gateCalls bool
	// heldText is trailing text that arrived and might belong to the start of a call block
	heldText string
	// holdOpening indicates the opening text is still held to detect false claims that tools are unavailable before streaming begins
	holdOpening    bool
	includeThought bool
	// sentText accumulates already-emitted text
	sentText strings.Builder
	// sentThought accumulates already-emitted thought text
	sentThought strings.Builder
	// textRunes is the rune offset of already-emitted text within the current text snapshot
	textRunes int
	// textRewritten indicates upstream rewrote already-emitted text
	textRewritten bool
	visibleOutput bool
}

func newStreamProjection(bridge ToolBridge, includeThought bool) *streamProjection {
	disallowHostedTools := bridge.disallowsHostedTools()
	holdAll := len(bridge.JSONSchema) > 0 || len(bridge.Enum) > 0 || bridge.WebSearch || bridge.RequireImageGeneration || bridge.RequireCodeExecution || bridge.RequireHostedTool || disallowHostedTools || fakeStream.Load()
	return &streamProjection{
		bridge:         bridge,
		bufferText:     len(bridge.Definitions) > 0 || holdAll,
		bufferThought:  bridge.RequireImageGeneration || disallowHostedTools || fakeStream.Load(),
		gateCalls:      len(bridge.Definitions) > 0 && !holdAll,
		holdOpening:    len(bridge.Definitions) > 0 && !holdAll,
		includeThought: includeThought,
	}
}

func (p *streamProjection) project(event gemini.Event, emit func(gemini.Event) error) error {
	if usageOnly(event) && !p.visibleOutput {
		*p = *newStreamProjection(p.bridge, p.includeThought)
		return nil
	}
	if event.Candidate != 0 {
		return nil
	}
	if event.Kind == gemini.EventCode || event.Kind == gemini.EventMedia {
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
		if opening := safe + held; p.holdOpening && !call && (len(opening) < toolOpeningHoldBytes || toolExcuseOpening(opening)) {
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

// keepSentText replaces final text with client-received text plus unsent remainder if upstream rewrote already-emitted content
func (p *streamProjection) keepSentText(output *CandidateOutput) {
	if !p.textRewritten {
		return
	}
	text := []rune(output.Text)
	output.Text = p.sentText.String() + string(text[min(p.textRunes, len(text)):])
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
	}
	p.visibleOutput = true
	return nil
}

// realign converts a rewritten snapshot event into an append after already-emitted content and updates the emit cursor while keeping client-received text intact; aligned is false if the end cannot be located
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
	// alignWindow is the maximum number of trailing runes of sent content compared during realignment
	alignWindow = 200
	// alignMinimum is the minimum trailing rune count required to identify matching content
	alignMinimum = 8
)

// alignedLength returns the rune offset of the end of sent in snapshot: len(sent) if still a prefix, or the match of its tail closest to the original position; aligned is false if unmatched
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
	for size := min(len(sent), alignWindow); size >= alignMinimum; size-- {
		tail := string(sent[len(sent)-size:])
		best := -1
		for offset := 0; ; {
			index := strings.Index(text[offset:], tail)
			if index < 0 {
				break
			}
			if end := offset + index + len(tail); best < 0 || distance(end) < distance(best) {
				best = end
			}
			offset += index + 1
		}
		if best >= 0 {
			return utf8.RuneCountInString(text[:best]), true
		}
	}
	return 0, false
}

// partialOutput stores content already sent to the client on the previous attempt so the next attempt continues after it
type partialOutput struct {
	text    string
	thought string
}

// resume returns already-emitted content and resets buffering/gating state to generation-start defaults, discarding held text
func (p *streamProjection) resume() partialOutput {
	fresh := newStreamProjection(p.bridge, p.includeThought)
	p.bufferText, p.bufferThought, p.gateCalls, p.heldText = fresh.bufferText, fresh.bufferThought, fresh.gateCalls, ""
	return partialOutput{text: p.sentText.String(), thought: p.sentThought.String()}
}

// assistantTurnStart opens the assistant turn at the end of a transcript
const assistantTurnStart = "<|im_start|>assistant\n"

// resumeInstruction is the system instruction placed before the assistant turn when resuming after already-emitted content
const resumeInstruction = "The previous reply was interrupted by a network error mid-output; the assistant turn below contains what has already been sent to the user. Continue from the exact next character after the interruption without repeating what was already written or adding any explanation."

// resumedPrompt places already-emitted text into the trailing assistant turn so the model continues from the interruption point
func resumedPrompt(prompt, sent string) string {
	prompt, transcript := strings.CutSuffix(prompt, assistantTurnStart)
	if !transcript {
		prompt = "<|im_start|>user\n" + strings.TrimRightFunc(prompt, unicode.IsSpace) + "\n<|im_end|>\n"
	}
	return prompt + "<|im_start|>system\n" + resumeInstruction + "\n<|im_end|>\n" + assistantTurnStart + sent
}

// correctedPrompt inserts a correction note as a system block before the trailing assistant turn, or appends it to a single-message prompt
func correctedPrompt(prompt, correction string) string {
	if body, transcript := strings.CutSuffix(prompt, assistantTurnStart); transcript {
		return body + "<|im_start|>system\n" + correction + "\n<|im_end|>\n" + assistantTurnStart
	}
	return prompt + "\n\n" + correction
}

// resumeAligner strips repeated prefixes of already-emitted text at the start of a resumed generation
type resumeAligner struct {
	sent    string
	decided bool
	skip    int
	// held is a snapshot held while it might still be a repetition of already-emitted text
	held string
}

// align returns the portion of snapshot following already-emitted text, or ok=false while snapshot might still be a repetition
func (a *resumeAligner) align(snapshot string) (rest string, ok bool) {
	if !a.decided {
		if strings.Contains(a.sent, snapshot) {
			a.held = snapshot
			return "", false
		}
		a.decide(snapshot)
	}
	return snapshot[min(a.skip, len(snapshot)):], true
}

// decide determines how many bytes to skip based on overlap between the end of sent text and start of snapshot
func (a *resumeAligner) decide(snapshot string) {
	a.decided = true
	for size := min(len(a.sent), len(snapshot)); size >= alignMinimum && a.skip == 0; size-- {
		if strings.HasSuffix(a.sent, snapshot[:size]) {
			a.skip = size
		}
	}
}

// finish flushes any held snapshot when generation ends, returning the portion following already-emitted text
func (a *resumeAligner) finish() string {
	if a.decided || a.held == "" {
		return ""
	}
	a.decide(a.held)
	return a.held[min(a.skip, len(a.held)):]
}

// partialCallPattern matches a trailing substring that could be the prefix of a call block start marker
var partialCallPattern = regexp.MustCompile(`\\?\[\s*(?:C(?:a(?:l(?:l\s*(?:\\?(?::[^\]\r\n\\]*\\?)?)?)?)?)?)?$|\\$`)

// splitCallGate splits pending text after sent into safe-to-emit text and held tail: holds everything from a non-code call block start (reporting call once an unclosed backtick line finishes, or immediately otherwise), or holds a possible call-start prefix and trailing whitespace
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

// sessionPolicy controls how a request with a session key behaves when the session is unregistered or cannot be continued
type sessionPolicy int

const (
	// sessionCreate creates a new session and registers it under the key if unregistered
	sessionCreate sessionPolicy = iota
	// sessionContinue only continues an already-registered session
	sessionContinue
	// sessionRebuild continues a registered session, or starts a new session with rebuilt full history before the first visible output if unregistered or lost
	sessionRebuild
)

// previousResponsePolicy returns the policy for requests identified only by session ID: continue only when previous_response_id is set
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
		trace.Fail(upstreamStatus(err), err.Error())
		return result, accountID, err
	}
	if usage := result.Accumulator.Usage; usage != nil {
		trace.SetUsage(usage.PromptTokens, usage.ThoughtTokens, usage.CompletionTokens)
	}
	trace.SetResult(result.ProviderModel, result.Accumulator.Session.CID, string(result.Accumulator.FinishReason))
	if len(bridge.Definitions) > 0 {
		if _, calls, err := bridge.truncated(result.Truncated).Parse(result.Accumulator.Primary().Text); err == nil {
			trace.SetToolCalls(len(calls))
		}
	}
	return result, accountID, nil
}

// cancelledError turns admin-cancelled request failures into a 499 error while leaving other errors unchanged
func cancelledError(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), logging.ErrCancelled) {
		return &gemini.ProtocolError{HTTPStatus: logging.StatusClientClosed, Message: logging.ErrCancelled.Error()}
	}
	return err
}

// accountSessionError turns account session expiration/refresh failures into a 503 naming the account reason; client credential errors only return 401 from API key validation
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
	if err := modelKnown(pool, modelName); err != nil {
		return generationResult{}, "", err
	}
	rebuildable := policy == sessionRebuild || isHistoryKey(sessionKey)
	if isHistoryKey(sessionKey) && !pool.SessionIdle(sessionKey, requestedModel) {
		sessionKey = ""
	}
	if _, _, _, exists := conversations.get(sessionKey); policy == sessionRebuild && !exists {
		sessionKey = ""
	}
	releaseSession := func() {}
	if policy == sessionCreate && sessionKey != "" {
		var err error
		releaseSession, err = conversations.acquire(ctx, sessionKey)
		if err != nil {
			return generationResult{}, "", err
		}
	}
	defer releaseSession()
	newSession := policy == sessionCreate || sessionKey == ""
	if policy == sessionCreate && sessionKey != "" {
		_, _, _, exists := conversations.get(sessionKey)
		newSession = !exists
	}

	excludedAccountIDs := make(map[string]struct{})
	// promptTokens holds the input token count when a new session attempt fails due to insufficient context window, so later selection skips accounts that cannot fit it
	var promptTokens atomic.Int64
	ctx = balancer.ContextWithPromptTokens(ctx, &promptTokens)
	regenerated, regenerating := 0, false
	// Replies claiming tools are unavailable are only discarded and regenerated in a new session before the first visible output
	ctx = context.WithValue(ctx, correctableKey{}, func() bool {
		return !visibleOutput() && regenerated < regenerations && (sessionKey == "" || newSession || rebuildable)
	})
	availableAccounts := pool.Size()
	if availableAccounts == 0 {
		return generationResult{}, "", noAccountError(ctx, pool, modelName)
	}
	requestAttempts := 1
	if sessionKey == "" || newSession {
		requestAttempts = availableAccounts
	}
	usedRequestAttempts := 0
	var resume partialOutput
	lastAccountID := ""
	var lastErr error
	// recoverAccounts waits for recovery and resets selection if all accounts are rate-limited and recover within 1 minute (never after visible output)
	recoverAccounts := func() bool {
		if visibleOutput() || regenerated >= regenerations || !awaitAccountRecovery(ctx, pool, requestedModel) {
			return false
		}
		regenerated++
		usedRequestAttempts = 0
		clear(excludedAccountIDs)
		return true
	}
	// attemptsLeft reports whether another account selection attempt can proceed, waiting for recovery first if all accounts are exhausted by rate limits
	attemptsLeft := func() bool {
		if len(excludedAccountIDs) < availableAccounts || regenerating {
			return true
		}
		return upstreamStatus(lastErr) == http.StatusTooManyRequests && recoverAccounts()
	}
	for attemptsLeft() {
		selectionKey := sessionKey
		if newSession {
			selectionKey = ""
		}
		trace.SetStage("Waiting for account")
		client, accountID, releaseRequest, err := pool.AcquireForModel(ctx, selectionKey, requestedModel, excludedAccountIDs)
		if err != nil {
			return generationResult{}, accountID, err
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
				if rebuildable {
					sessionKey, newSession, requestAttempts = "", true, availableAccounts
					continue
				}
				return generationResult{}, accountID, &gemini.ProtocolError{HTTPStatus: 503, Message: fmt.Sprintf("Session's owning account %s and the session has no stored response chain to continue on another account", pool.AccountReason(ctx, accountID, requestedModel))}
			}
			if (lastErr == nil || upstreamStatus(lastErr) == http.StatusTooManyRequests) && recoverAccounts() {
				continue
			}
			if lastErr != nil {
				return generationResult{}, lastAccountID, lastErr
			}
			return generationResult{}, accountID, noAccountError(ctx, pool, requestedModel)
		}
		if projection != nil && !projection.visibleOutput {
			*projection = *newStreamProjection(projection.bridge, projection.includeThought)
		}
		attemptSessionKey, attemptNewSession, attemptResume := sessionKey, newSession, resume
		run := func(ctx context.Context, client *gemini.Client, accountID string, emit func(gemini.Event) error) (generationResult, error) {
			return runGenerationWithClient(ctx, pool, client, accountID, attemptSessionKey, attemptNewSession, requestedModel, responseID, media, thinkingLevel, bridge, attemptResume, prepare, emit)
		}
		var target *hedgeTarget
		if delay, ok := hedgeDelay(requestedModel); ok && (newSession || rebuildable) {
			hedgeSessionKey := ""
			if newSession {
				hedgeSessionKey = sessionKey
			}
			target = &hedgeTarget{delay: delay, excluded: excludedAccountIDs, run: func(ctx context.Context, client *gemini.Client, accountID string, emit func(gemini.Event) error) (generationResult, error) {
				return runGenerationWithClient(ctx, pool, client, accountID, hedgeSessionKey, true, requestedModel, responseID, media, thinkingLevel, bridge, attemptResume, prepare, emit)
			}}
		}
		result, winnerID, err := raceFirstEvent(ctx, pool, requestedModel, client, accountID, releaseRequest, run, onEvent, target)
		accountID = winnerID
		if err == nil {
			result.Model = cmp.Or(result.Model, requestedModel)
			if projection != nil {
				projection.keepSentText(result.Accumulator.candidate(0))
			}
			return result, accountID, nil
		}
		if lastErr == nil || !isAccountContextError(err) {
			lastErr, lastAccountID = err, accountID
		}
		if tokens := accountContextTokens(err); tokens > int(promptTokens.Load()) {
			promptTokens.Store(int64(tokens))
			trace.Progress("WARN", accountID, "Excluding account whose context window cannot fit request", "required_tokens", tokens)
		}
		if ctx.Err() != nil {
			return generationResult{}, accountID, err
		}
		var mismatch *outputMismatchError
		if errors.As(err, &mismatch) && mismatch.correction {
			bridge.Corrected = true
		}
		if errors.Is(err, gemini.ErrConversationLost) && rebuildable && !newSession && !visibleOutput() {
			trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
			sessionKey, newSession, requestAttempts = "", true, availableAccounts
			continue
		}
		if isSessionAccountChanged(err) && rebuildable && !newSession && !visibleOutput() {
			trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
			sessionKey, newSession, requestAttempts = "", true, availableAccounts
			continue
		}
		if errors.Is(err, gemini.ErrGuestAttachments) && !pool.RetryAfter(ctx, requestedModel).IsZero() && (sessionKey == "" || newSession || rebuildable) {
			retrying := recoverAccounts()
			trace.AttemptFailed(accountID, upstreamStatus(err), err, retrying)
			if !retrying {
				return generationResult{}, accountID, noAccountError(ctx, pool, requestedModel)
			}
			sessionKey, newSession, requestAttempts = "", true, availableAccounts
			continue
		}
		if rebuildable && sessionKey != "" && !newSession && (isAccountContextError(err) || errors.Is(err, gemini.ErrGuestAttachments) || retryableAccountError(err) && !visibleOutput()) {
			trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
			excludedAccountIDs[accountID] = struct{}{}
			if (gemini.TransientError(err) || isOutputMismatchError(err)) && !visibleOutput() && regenerated < regenerations {
				regenerated++
				regenerating = true
			}
			sessionKey, newSession, requestAttempts = "", true, availableAccounts
			continue
		}
		if isAccountContextError(err) {
			if sessionKey != "" && !newSession {
				return generationResult{}, accountID, err
			}
			trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
			excludedAccountIDs[accountID] = struct{}{}
			regenerating = attemptRegenerating
			continue
		}
		if (gemini.TransientError(err) || isOutputMismatchError(err)) && (sessionKey == "" || newSession) && regenerated < regenerations && !visibleOutput() {
			regenerated++
			trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
			excludedAccountIDs[accountID] = struct{}{}
			regenerating = true
			continue
		}
		if (gemini.TransientError(err) || errors.Is(err, gemini.ErrUpstreamFailureText) || errors.Is(err, errSnapshotDiverged)) && (sessionKey == "" || newSession || rebuildable) && regenerated < regenerations && visibleOutput() {
			regenerated++
			trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
			excludedAccountIDs[accountID] = struct{}{}
			regenerating = true
			if sessionKey != "" && !newSession {
				sessionKey, newSession, requestAttempts = "", true, availableAccounts
			}
			resume = projection.resume()
			continue
		}
		usedRequestAttempts++
		if usedRequestAttempts >= requestAttempts || !retryableAccountError(err) || visibleOutput() {
			retrying := upstreamStatus(err) == http.StatusTooManyRequests && retryableAccountError(err) && recoverAccounts()
			trace.AttemptFailed(accountID, upstreamStatus(err), err, retrying)
			if retrying {
				continue
			}
			return generationResult{}, accountID, err
		}
		trace.AttemptFailed(accountID, upstreamStatus(err), err, true)
		excludedAccountIDs[accountID] = struct{}{}
	}
	return generationResult{}, lastAccountID, lastErr
}

// awaitAccountRecovery waits until the earliest cooling-down account recovers if within modelRecoveryWindow, returning whether waiting completed
func awaitAccountRecovery(ctx context.Context, pool *balancer.AccountPool, modelID string) bool {
	recoverAt := pool.RetryAfter(ctx, modelID)
	wait := time.Until(recoverAt)
	if recoverAt.IsZero() || wait > modelRecoveryWindow {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(wait):
		return true
	}
}

// regenerations is the max retry count on stream drop, 5xx, upstream failure text, or output mismatch; prefers switching accounts and falls back to the failing account, resuming after already-emitted content if the client received output
const regenerations = 3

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
	resume partialOutput,
	prepare func(*gemini.Client, bool) (string, []gemini.FileData, error),
	onEvent func(gemini.Event) error,
) (generationResult, error) {
	trace := logging.FromContext(ctx)
	trace.AccountReady(accountID, requestedModel)

	model, err := client.ResolveModel(requestedModel)
	if err != nil {
		return generationResult{}, &gemini.ProtocolError{HTTPStatus: 404, Message: err.Error()}
	}
	var conversation *gemini.ConversationState
	continuation := false
	branch := false
	contextTokens := 0
	existingCID := ""
	if sessionKey != "" {
		var boundAccountID string
		var ok bool
		conversation, boundAccountID, contextTokens, ok = conversations.get(sessionKey)
		if !ok {
			if !allowNewSession {
				pool.ClearSession(sessionKey)
				return generationResult{}, &gemini.ProtocolError{HTTPStatus: 400, Message: fmt.Sprintf("unknown session identifier %q", sessionKey)}
			}
			conversation = gemini.NewConversationState()
			boundAccountID = accountID
		} else {
			continuation = true
			snapshot := conversation.Snapshot()
			existingCID = snapshot.CID
			branch = !conversations.isLatest(snapshot)
		}
		if boundAccountID != accountID {
			return generationResult{}, &sessionAccountChangedError{err: &gemini.ProtocolError{HTTPStatus: 409, Message: "Session-bound account changed; please start a new session"}}
		}
	}
	defer conversations.hold(existingCID)()
	prompt, files, err := prepare(client, continuation)
	trace.SetMedia(len(files))
	if err != nil {
		var protocolErr *gemini.ProtocolError
		if errors.As(err, &protocolErr) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return generationResult{}, err
		}
		return generationResult{}, &gemini.ProtocolError{HTTPStatus: 400, Message: err.Error()}
	}
	if bridge.Corrected {
		prompt = correctedPrompt(prompt, bridge.toolCorrection())
	}
	if resume.text != "" {
		prompt = resumedPrompt(prompt, resume.text)
	}
	promptTokens := contextTokens + tokencount.Content(prompt) + mediaTokens(files)
	if contextWindow := client.ContextWindow(); contextWindow > 0 && promptTokens > contextWindow {
		contextErr := &accountContextError{err: &gemini.ProtocolError{
			HTTPStatus: 413,
			Message:    fmt.Sprintf("Account context window is %d tokens, but this request requires %d tokens", contextWindow, promptTokens),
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
	accumulator.candidate(0).Text, accumulator.candidate(0).Thought = resume.text, resume.thought
	cutter := newStopCutter(bridge.Stop)
	limit := newOutputLimit(bridge.MaxTokens, resume)
	if cutter != nil {
		cutter.text, cutter.sent, cutter.toolCalls = resume.text, len(resume.text), len(bridge.Definitions) > 0
	}
	aligner := resumeAligner{sent: resume.text}
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	if onEvent != nil {
		if err := onEvent(gemini.Event{Kind: gemini.EventMetadata, Usage: &gemini.Usage{PromptTokens: promptTokens, TotalTokens: promptTokens}}); err != nil {
			return generationResult{}, adapterEmitError{err: err}
		}
	}
	handle := func(event gemini.Event) error {
		if cutter != nil && cutter.matched != "" || limit != nil && limit.hit {
			return nil
		}
		if event.Candidate == 0 && event.Kind == gemini.EventText && resume.text != "" {
			decided := aligner.decided
			rest, ok := aligner.align(event.Snapshot)
			if !ok {
				return nil
			}
			if !decided {
				event.Delta = rest
			}
			event.Snapshot = resume.text + rest
		}
		if event.Candidate == 0 && event.Kind == gemini.EventThought {
			event.Snapshot = resume.thought + event.Snapshot
		}
		switch event.Kind {
		case gemini.EventText, gemini.EventThought, gemini.EventCode, gemini.EventMedia, gemini.EventImageProgress:
			if event.Candidate == 0 {
				trace.UpstreamEvent(string(event.Kind))
			}
		}
		if event.Candidate == 0 && event.Kind == gemini.EventThought && resume.text != "" {
			return nil
		}
		if event.Kind == gemini.EventMetadata && event.Metadata != nil {
			metadata := *event.Metadata
			metadata.ModelName = actualProviderModel(client, model, event.Metadata)
			event.Metadata = &metadata
		}
		if err := accumulator.Apply(event); err != nil {
			return err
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
	var createdSessions []gemini.ConversationSnapshot
	err = client.Stream(streamCtx, gemini.GenerateRequest{
		Prompt:        prompt,
		Model:         model.ID,
		ThinkingLevel: thinkingLevel,
		Feature:       feature,
		AspectRatio:   media.aspectRatio,
		Files:         files,
		Conversation:  conversation,
		Branch:        branch,
		ClientTools:   len(bridge.Definitions) > 0,
		OnSession: func(snapshot gemini.ConversationSnapshot) {
			if snapshot.CID != "" {
				createdSessions = append(createdSessions, snapshot)
			}
		},
	}, handle)
	if len(createdSessions) == 0 && accumulator.Session.CID != "" {
		createdSessions = append(createdSessions, accumulator.Session)
	}
	isTask := model.Feature == gemini.FeatureTask || feature == gemini.FeatureTask
	deleteLevel := thinkingLevel
	if deleteLevel == 0 && len(model.ThinkingLevels) > 0 {
		deleteLevel = model.ThinkingLevels[0]
	}
	for _, snapshot := range createdSessions {
		if snapshot.CID == "" {
			continue
		}
		if !conversations.isTemporary(snapshot.CID) {
			if snapshot.CID == existingCID || !client.TemporaryChats() || len(bridge.Definitions) == 0 && !isTask {
				continue
			}
		}
		if snapshot.ModelMode == 0 {
			snapshot.ModelMode = model.Mode
		}
		conversations.markTemporaryChat(snapshot, accountID, model.Variant, deleteLevel)
	}
	if err == nil {
		if rest := aligner.finish(); rest != "" {
			err = handle(gemini.Event{Kind: gemini.EventText, Operation: gemini.SnapshotAppend, Delta: rest, Snapshot: aligner.held})
		}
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
	if err != nil && len(bridge.Definitions) > 0 && ctx.Err() == nil && callsComplete(accumulator.Primary().Text) {
		if _, calls, parseErr := bridge.Parse(accumulator.Primary().Text); parseErr == nil && len(calls) > 0 {
			trace.AttemptFailed(accountID, upstreamStatus(err), err, false)
			trace.Progress("WARN", accountID, "Upstream errored after complete function call; finishing normally with received calls", "reason", err.Error())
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
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: "Gemini Web returned no generated images", Retryable: true}}
		}
	}
	primary := accumulator.Primary()
	truncated := limit != nil && limit.hit
	if truncated && len(bridge.Definitions) > 0 {
		accumulator.candidate(0).Text = dropUnfinishedCalls(primary.Text)
		primary = accumulator.Primary()
	}
	if strings.TrimSpace(primary.Text) == "" && len(primary.Codes) == 0 && len(primary.Media) == 0 && (cutter == nil || cutter.matched == "") && !truncated {
		return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: "Gemini Web completed the reply with no text, code, media, or tool calls", Retryable: true}}
	}
	if (len(bridge.Definitions) > 0 || len(bridge.JSONSchema) > 0 || len(bridge.Enum) > 0) && !truncated {
		_, calls, err := bridge.Parse(primary.Text)
		if err != nil && !errors.Is(err, errMissingRequiredCall) {
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: err.Error(), Retryable: true}, validation: len(bridge.Definitions) == 0}
		}
		correctable, _ := ctx.Value(correctableKey{}).(func() bool)
		if len(bridge.Definitions) > 0 && len(calls) == 0 && !strings.EqualFold(strings.TrimSpace(bridge.Choice), "none") && correctable != nil && correctable() && misreportsTools(primary.Text) {
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: "Reply claimed tool call quota is exhausted or tools are unavailable", Retryable: true}, correction: true}
		}
		if err != nil {
			return generationResult{}, &outputMismatchError{err: &gemini.ProtocolError{HTTPStatus: 502, Message: err.Error(), Retryable: true}}
		}
	}
	if accumulator.Usage == nil {
		accumulator.Usage = estimatedUsage(accumulator, promptTokens)
	}
	nextContextTokens := accumulator.Usage.PromptTokens + accumulator.Usage.CompletionTokens + 1

	if conversation == nil && accumulator.Session.CID != "" {
		session := accumulator.Session
		session.ModelMode = model.Mode
		conversation = gemini.NewConversationStateFrom(session)
	}
	if conversation != nil {
		snapshot := conversation.Snapshot()
		if accumulator.Session.CID != "" {
			conversation.Update(accumulator.Session)
			snapshot = conversation.Snapshot()
		}
		if continueSession.Load() && !client.Guest() {
			keys := []string{responseID, snapshot.CID}
			remember := allowNewSession && sessionKey != "" && !isHistoryKey(sessionKey)
			if remember {
				keys = append(keys, sessionKey)
			}
			conversations.put(conversation, accountID, nextContextTokens, keys...)
			pool.BindSession(responseID, accountID)
			pool.BindSession(snapshot.CID, accountID)
			if remember {
				pool.BindSession(sessionKey, accountID)
			}
		}
		accumulator.Session = snapshot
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
	return result, nil
}

// estimatedUsage estimates usage from local token counts of received text, code, and thought, counting generated images at Gemini API image-model output token rates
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

// generatedImageTokens returns output tokens for a generated image per Gemini 3.1 Flash Image: 747, 1120, 1680 for longest side <= 512, 1024, 2048px, 2520 if larger, or 1024-tier if dimensions unknown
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

// videoSegmentSeconds is the duration of each video generated by Create video
const videoSegmentSeconds = 10

// generatedVideoTokens returns output tokens for a generated video per Gemini Omni 1.2 Flash: 1931, 5792, 8688 tokens/sec for shortest side <= 360, 720, 1080px, 17376 if larger, or 720p rate if dimensions unknown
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

// accountContextTokens returns the required input token count when a new session attempt failed for insufficient account context window, or 0 otherwise
func accountContextTokens(err error) int {
	var contextErr *accountContextError
	if errors.As(err, &contextErr) {
		return contextErr.tokens
	}
	return 0
}

// publicModelID returns the public response model ID: mapped target for aliases, current ID for pre-rename IDs, or the shared default model when all ready accounts (or guest) share the same default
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

// actualProviderModel returns the upstream model ID that actually served the reply: variant ID if verified, otherwise looked up in the account catalog by upstream model name or hash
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

// usageLimitError reports whether an error is upstream usage limit 1037 or post-quota model downgrade, triggering usage fetch and reset-time cooldown
func usageLimitError(err error) bool {
	var protocolErr *gemini.ProtocolError
	return errors.As(err, &protocolErr) && protocolErr.Code == 1037 || errors.Is(err, gemini.ErrModelMismatch)
}
