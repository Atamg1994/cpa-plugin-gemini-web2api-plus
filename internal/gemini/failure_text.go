package gemini

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ErrUpstreamFailureText indicates Gemini Web substituted a canned failure reply for an answer.
var ErrUpstreamFailureText = errors.New("Gemini Web returned a canned failure reply")

// upstreamFailureTexts lists known canned failure replies returned by Gemini Web in the body, matched after normalizing whitespace and curly quotes.
var upstreamFailureTexts = []string{
	"Sorry, something went wrong. Please try your request again.",
	"Something went wrong. Please try again.",
	"Something went wrong. Please try again later.",
	"I encountered an error doing what you asked. Could you try again?",
	"I seem to be encountering an error. Can I try something else for you?",
	"I'm having a hard time fulfilling your request. Can I help you with something else instead?",
	"Normally I can help with things like this, but I don't seem to have access to that content. You can try again or ask me for something else.",
	"Our servers are at capacity. Please try again later.",
	"Our servers are currently overloaded. Please try again later.",
	"我们的服务器已达负载上限。请稍后再试。",
	"我們的伺服器已達負載上限。請稍後再試。",
	"请恕我爱莫能助，我只是一个语言模型，不能理解或回复你的这个问题。",
	"身为一个语言模型，我没办法提供这方面的帮助。",
	"我只会生成文本，你提出的问题超出了我的程序逻辑范畴。",
	"我只是一个语言模型，理解不了这个问题，因此没法帮上忙。",
	"我是一个语言模型，这超出了我的设计用途。",
	"我只是一个语言模型，不具备这方面的信息或能力，因此没法帮到你。",
	"我是一个文本 AI，这超出了我的能力范围。",
	"我无法提供这方面的帮助，因为我只是一个语言模型。",
	"我只是一个文本 AI，在这方面没法帮到你。",
	"由于程序代码的局限，我没法办到。",
	"我只是一个语言模型，无法提供这方面的帮助。",
	"我是語言模型，這件事恐怕幫不上忙。",
	"我是語言模型，沒有能力幫這個忙。",
	"我只是個語言模型，這件事幫不上忙。",
	"這件事我幫不了忙，我只是個語言模型。",
	"我只能處理及生成文字內容，這件事我幫不上忙。",
	"我幫不上忙，因為我只是個語言模型。",
	"我只是個語言模型，沒有必要的相關資訊或能力，所以幫不上忙。",
}

var failureTextReplacer = strings.NewReplacer("\u2019", "'", "\u2018", "'")

// normalizeFailureText collapses whitespace and normalizes curly quotes to straight single quotes to avoid missing canned failure replies due to upstream formatting differences.
func normalizeFailureText(text string) string {
	return strings.Join(strings.Fields(failureTextReplacer.Replace(text)), " ")
}

// ErrInputBlocked indicates Gemini Web blocked the request based on its input, so retrying the same input will also be blocked.
var ErrInputBlocked = errors.New("Gemini Web blocked the request based on its input")

// inputBlockNotice is the prefix of the filter notice written into the reply body when Gemini Web blocks an input, before rewriting the body to a flagged failure refusal.
const inputBlockNotice = "This request was blocked by Gemini's filters."

// errorCardPrefix is the URL prefix of error cards shown in the primary candidate body on temporary upstream failures (rendered with a retry button in the UI).
const errorCardPrefix = "http://googleusercontent.com/card_content/"

// errorCardPattern matches a body consisting solely of an error card link.
var errorCardPattern = regexp.MustCompile(`^http://googleusercontent\.com/card_content/\d+$`)

// failureTextGuard holds back primary candidate text events while the body might still be a canned failure reply or filter notice, returning a non-retryable error for input blocks or a retryable error if flagged or matching a canned failure text.
type failureTextGuard struct {
	emit    func(Event) error
	report  bool
	pending []Event
	text    string
	// released is the primary candidate text snapshot already emitted downstream.
	released string
	// notice is the full filter notice extracted starting from inputBlockNotice.
	notice string
	// flagged indicates upstream metadata marked this reply as a failure reply.
	flagged bool
	// media indicates the primary candidate includes media; replies delivering video alongside failure text are treated as valid.
	media bool
	// prompt is the request prompt; if it already contains a canned failure string, an identical reply is a user-requested translation or echo.
	prompt  string
	decided bool
}

func newFailureTextGuard(emit func(Event) error) *failureTextGuard {
	return &failureTextGuard{emit: emit}
}

// newReportFailureTextGuard creates a failureTextGuard for Deep Research report turns with a report: source prefix for separate accounting.
func newReportFailureTextGuard(emit func(Event) error) *failureTextGuard {
	return &failureTextGuard{emit: emit, report: true}
}

// Emit forwards events, buffering when the body may still be a canned failure reply or filter notice and checking failure() on completion.
func (g *failureTextGuard) Emit(event Event) error {
	switch {
	case event.Kind == EventText && event.Candidate == 0:
		g.text = event.Snapshot
		if index := strings.Index(event.Snapshot, inputBlockNotice); index >= 0 {
			g.notice = strings.TrimSpace(event.Snapshot[index:])
		}
	case event.Kind == EventMetadata && event.Metadata != nil:
		g.flagged = event.Metadata.FailureReply
	case event.Kind == EventMedia && event.Candidate == 0:
		g.media = true
	}
	if g.decided && event.Kind == EventText && event.Candidate == 0 && g.holding() {
		g.decided = false
	}
	if g.decided {
		if event.Kind == EventDone {
			if err := g.failure(); err != nil {
				return err
			}
		}
		if event.Kind == EventText && event.Candidate == 0 {
			g.released = g.text
		}
		return g.emit(event)
	}
	switch {
	case event.Kind == EventText && event.Candidate == 0:
		g.pending = append(g.pending, event)
		if g.holding() {
			return nil
		}
		return g.release()
	case event.Kind == EventDone:
		if len(g.pending) > 0 {
			if err := g.failure(); err != nil {
				return err
			}
		}
		if err := g.release(); err != nil {
			return err
		}
		return g.emit(event)
	case len(g.pending) > 0 && event.Kind != EventError:
		g.pending = append(g.pending, event)
		return nil
	default:
		return g.emit(event)
	}
}

func (g *failureTextGuard) release() error {
	g.decided, g.released = true, g.text
	pending := g.pending
	g.pending = nil
	for _, event := range pending {
		if err := g.emit(event); err != nil {
			return err
		}
	}
	return nil
}

// holding reports whether the current body might still be a canned failure reply, or the unreleased tail might still be a filter notice.
func (g *failureTextGuard) holding() bool {
	tail := g.text
	if strings.HasPrefix(g.text, g.released) {
		tail = g.text[len(g.released):]
	}
	tail = strings.TrimSpace(tail)
	return g.flagged || isFailureTextPrefix(g.text) || tail != "" && (strings.HasPrefix(inputBlockNotice, tail) || strings.HasPrefix(tail, inputBlockNotice))
}

// failure returns the reply error: non-retryable input block when a filter notice is followed by a flagged non-canned refusal, retryable error for failure replies, or nil for valid replies.
func (g *failureTextGuard) failure() error {
	switch {
	case g.notice != "" && g.flagged && !g.media && !g.failureText():
		return &ProtocolError{HTTPStatus: 400, Code: 400, Message: g.notice, Cause: ErrInputBlocked}
	case g.failed():
		return failureTextError(g.text, g.failureSource())
	}
	return nil
}

// failed reports whether this reply is a failure reply.
func (g *failureTextGuard) failed() bool {
	return !g.media && (g.flagged || g.failureText())
}

// failureText reports whether the final body matches a canned failure text (excluding cases where the prompt itself contained that text).
func (g *failureTextGuard) failureText() bool {
	if !isFailureText(g.text) {
		return false
	}
	return g.prompt == "" || !strings.Contains(normalizeFailureText(g.prompt), normalizeFailureText(g.text))
}

// failureSource returns the match source for the failure reply, distinguishing normal generation (stream:) vs report turns (report:) and payload[31] flag vs text matching.
func (g *failureTextGuard) failureSource() string {
	prefix := "stream:"
	if g.report {
		prefix = "report:"
	}
	if errorCardPattern.MatchString(strings.TrimSpace(g.text)) {
		return prefix + "error_card"
	}
	matchedText := isKnownFailureText(g.text)
	switch {
	case g.flagged && matchedText:
		return prefix + "flag+text"
	case g.flagged:
		return prefix + "flag"
	case matchedText:
		return prefix + "text"
	default:
		return prefix + "flag"
	}
}

func isFailureTextPrefix(text string) bool {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(errorCardPrefix, trimmed) || strings.HasPrefix(trimmed, errorCardPrefix) && strings.Trim(trimmed[len(errorCardPrefix):], "0123456789") == "" {
		return true
	}
	normalized := normalizeFailureText(text)
	if normalized == "" {
		return true
	}
	for _, failure := range upstreamFailureTexts {
		if strings.HasPrefix(failure, normalized) {
			return true
		}
	}
	return false
}

func isKnownFailureText(text string) bool {
	normalized := normalizeFailureText(text)
	for _, failure := range upstreamFailureTexts {
		if normalized == failure {
			return true
		}
	}
	return false
}

func isFailureText(text string) bool {
	if errorCardPattern.MatchString(strings.TrimSpace(text)) {
		return true
	}
	return isKnownFailureText(text)
}

func failureTextError(text string, source string) *ProtocolError {
	message := fmt.Sprintf("Gemini Web returned a canned failure reply: %s", strings.TrimSpace(text))
	if errorCardPattern.MatchString(strings.TrimSpace(text)) {
		message = `Gemini Web returned a "Something went wrong, please try again" error card`
	}
	return &ProtocolError{
		HTTPStatus:    502,
		Code:          502,
		Message:       message,
		Retryable:     true,
		Cause:         ErrUpstreamFailureText,
		FailureSource: source,
	}
}
