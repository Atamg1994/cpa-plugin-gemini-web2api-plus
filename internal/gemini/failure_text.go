package gemini

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ErrUpstreamFailureText indicates that Gemini Web returned a fixed failure text instead of an answer.
var ErrUpstreamFailureText = errors.New("Gemini Web returned a fixed failure reply")

// upstreamFailureTexts lists known fixed failure texts returned by Gemini Web in the response body.
var upstreamFailureTexts = []string{
	"Sorry, something went wrong. Please try your request again.",
	"Something went wrong. Please try again.",
	"Something went wrong.",
	"I encountered an error doing what you asked. Could you try again?",
	"I seem to be encountering an error. Can I try something else for you?",
	"I'm having a hard time fulfilling your request. Can I help you with something else instead?",
	"Normally I can help with things like this, but I don't seem to have access to that content. You can try again or ask me for something else.",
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
	"我只是文字型 AI，這件事無法幫忙。",
	"我只是個語言模型，無法了解此內容，所以無法幫助你。",
	"我是語言模型，這件事恐怕幫不上忙。",
	"我幫不上忙，因為我只是個語言模型。",
	"我只是個語言模型，沒有必要的相關資訊或能力，所以幫不上忙。",
}

// ErrInputBlocked indicates that Gemini Web blocked the request based on the input itself; resending the same input will still be blocked.
var ErrInputBlocked = errors.New("Gemini Web blocked the request based on input")

// inputBlockNotice is the filter notice prefix written into the response body when Gemini Web blocks by input, before the body is rewritten to a refusal flagged as a failure reply.
const inputBlockNotice = "This request was blocked by Gemini's filters."

// errorCardPrefix is the prefix of error card links in the primary candidate body during temporary upstream failures, where the page renders a retry button.
const errorCardPrefix = "http://googleusercontent.com/card_content/"

// errorCardPattern matches an entire body consisting of an error card link.
var errorCardPattern = regexp.MustCompile(`^http://googleusercontent\.com/card_content/\d+$`)

// failureTextGuard buffers text events while the primary candidate body could still turn out to be a failure reply or filter notice; on completion, input blocks return a non-retryable error, while upstream-flagged failure replies or final bodies matching a fixed failure text return a retryable error.
type failureTextGuard struct {
	emit    func(Event) error
	pending []Event
	text    string
	// released is the primary candidate text snapshot already released downstream.
	released string
	// notice is the full notice text starting from the filter notice in the body.
	notice string
	// flagged indicates whether upstream metadata marked this reply as a failure reply.
	flagged bool
	// media indicates that the primary candidate includes media; when Gemini Web still delivers a video alongside failure text, it is treated as a normal reply.
	media   bool
	decided bool
}

func newFailureTextGuard(emit func(Event) error) *failureTextGuard {
	return &failureTextGuard{emit: emit}
}

// Emit forwards events, buffering text when it could still be a failure reply or filter notice, and returns an error on completion according to failure.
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

// holding reports whether the current text could still be a failure reply, or the unreleased tail could still be a filter notice.
func (g *failureTextGuard) holding() bool {
	tail := g.text
	if strings.HasPrefix(g.text, g.released) {
		tail = g.text[len(g.released):]
	}
	tail = strings.TrimSpace(tail)
	return g.flagged || isFailureTextPrefix(g.text) || tail != "" && (strings.HasPrefix(inputBlockNotice, tail) || strings.HasPrefix(tail, inputBlockNotice))
}

// failure returns the error for this reply: input block if a filter notice was later rewritten into a failure-flagged refusal that is not a fixed failure text, a retryable error for failure replies, or nil for normal replies.
func (g *failureTextGuard) failure() error {
	switch {
	case g.notice != "" && g.flagged && !g.media && !isFailureText(g.text):
		return &ProtocolError{HTTPStatus: 400, Code: 400, Message: g.notice, Cause: ErrInputBlocked}
	case g.failed():
		return failureTextError(g.text)
	}
	return nil
}

// failed reports whether this reply is a failure reply.
func (g *failureTextGuard) failed() bool {
	return !g.media && (g.flagged || isFailureText(g.text))
}

func isFailureTextPrefix(text string) bool {
	trimmed := strings.TrimSpace(text)
	if strings.HasPrefix(errorCardPrefix, trimmed) || strings.HasPrefix(trimmed, errorCardPrefix) && strings.Trim(trimmed[len(errorCardPrefix):], "0123456789") == "" {
		return true
	}
	for _, failure := range upstreamFailureTexts {
		if strings.HasPrefix(failure, trimmed) {
			return true
		}
	}
	return false
}

func isFailureText(text string) bool {
	trimmed := strings.TrimSpace(text)
	if errorCardPattern.MatchString(trimmed) {
		return true
	}
	for _, failure := range upstreamFailureTexts {
		if trimmed == failure {
			return true
		}
	}
	return false
}

func failureTextError(text string) *ProtocolError {
	message := fmt.Sprintf("Gemini Web returned a fixed failure reply: %s", strings.TrimSpace(text))
	if errorCardPattern.MatchString(strings.TrimSpace(text)) {
		message = "Gemini Web returned a \"Something went wrong\" error card"
	}
	return &ProtocolError{
		HTTPStatus: 502,
		Code:       502,
		Message:    message,
		Retryable:  true,
		Cause:      ErrUpstreamFailureText,
	}
}
