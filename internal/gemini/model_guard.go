package gemini

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrModelMismatch indicates upstream actually responded with a different model than requested, typically due to quota exhaustion fallback.
var ErrModelMismatch = errors.New("Gemini Web responded with a different model")

// ModelMismatchError carries the quota reset timestamp and high-demand flag from an upstream fallback notice; a zero ResetAt falls back to account usage or the default cooldown duration.
type ModelMismatchError struct {
	ResetAt    time.Time
	HighDemand bool
}

// Error returns the model mismatch error description.
func (e *ModelMismatchError) Error() string {
	return ErrModelMismatch.Error()
}

// Is matches ModelMismatchError to ErrModelMismatch.
func (e *ModelMismatchError) Is(target error) bool {
	return target == ErrModelMismatch
}

// ModelMismatchReset returns the reset timestamp carried by a model mismatch error, or zero if none.
func ModelMismatchReset(err error) time.Time {
	var mismatchErr *ModelMismatchError
	if errors.As(err, &mismatchErr) {
		return mismatchErr.ResetAt
	}
	return time.Time{}
}

// IsHighDemandModelMismatch reports whether the model mismatch error is a temporary high-demand offload that does not count against quota.
func IsHighDemandModelMismatch(err error) bool {
	var mismatchErr *ModelMismatchError
	return errors.As(err, &mismatchErr) && mismatchErr.HighDemand
}

// isHighDemandNotice reports whether a fallback notice describes temporary high-demand load shedding that does not count toward usage limits.
func isHighDemandNotice(notice string) bool {
	lower := strings.ToLower(notice)
	return strings.Contains(lower, "high demand") ||
		strings.Contains(lower, "didn't count toward your limit") ||
		strings.Contains(lower, "didn’t count toward your limit") ||
		strings.Contains(notice, "用量高峰期") ||
		strings.Contains(notice, "不占用你的用量限额")
}

// modelGuard validates the actual serving model before exposing any upstream events; requests expecting media (video, image, GIF) also buffer events until expected media arrives or the turn finishes to detect canned failures, quota exhaustion, and text refusals.
type modelGuard struct {
	expected     Model
	emit         func(Event) error
	pending      []Event
	validated    bool
	emitted      bool
	text         string
	limitNotice  string
	failureReply bool
	// blockNotice indicates an input-block filter notice appeared in the response body.
	blockNotice  bool
	hasMedia     bool
	mediaChecked bool
	mismatch     *ProtocolError
}

func newModelGuard(expected Model, emit func(Event) error) *modelGuard {
	return &modelGuard{expected: expected, emit: emit}
}

func (g *modelGuard) expectsMedia() bool {
	return g.expected.Feature == FeatureVideo || g.expected.Feature == FeatureImage || g.expected.FormatOption != 0
}

func (g *modelGuard) Emit(event Event) error {
	if g.expectsMedia() && !g.mediaChecked {
		g.observeMediaEvent(event)
	}
	if g.validated && (!g.expectsMedia() || g.mediaChecked) {
		g.emitted = true
		return g.emit(event)
	}
	if !g.validated && event.Kind == EventMetadata && event.Metadata != nil && event.Metadata.ModelHash != "" {
		if !g.expected.ServedBy(*event.Metadata) {
			err := modelMismatchError(g.expected, *event.Metadata)
			if !g.expectsMedia() {
				return err
			}
			g.mismatch = err
		} else {
			g.validated = true
			g.mismatch = nil
		}
	}
	if !g.expectsMedia() {
		g.pending = append(g.pending, event)
		if !g.validated {
			return nil
		}
		return g.flush()
	}
	if event.Kind == EventError {
		return g.emit(event)
	}
	g.pending = append(g.pending, event)
	if g.hasMedia && g.validated {
		g.mediaChecked = true
		return g.flush()
	}
	if event.Kind == EventDone {
		if err := g.checkMediaReply(); err != nil {
			return err
		}
		if g.mismatch != nil {
			return g.mismatch
		}
		if !g.validated {
			return nil
		}
		g.mediaChecked = true
		return g.flush()
	}
	return nil
}

// observeMediaEvent records text, limit notice, failure-reply flag, and expected media events for requests expecting media.
func (g *modelGuard) observeMediaEvent(event Event) {
	switch {
	case event.Kind == EventText && event.Candidate == 0:
		if event.Snapshot != "" || event.Operation != SnapshotAppend {
			g.text = event.Snapshot
		} else {
			g.text += event.Delta
		}
		g.blockNotice = g.blockNotice || strings.Contains(g.text, inputBlockNotice)
	case event.Kind == EventMetadata && event.Metadata != nil:
		if event.Metadata.LimitNotice != "" {
			g.limitNotice = event.Metadata.LimitNotice
		}
		g.failureReply = event.Metadata.FailureReply
	case event.Kind == EventMedia && event.Candidate == 0 && event.Media != nil &&
		((g.expected.Feature == FeatureVideo && g.expected.FormatOption == 0 && event.Media.Type == MediaGeneratedVideo) ||
			(g.expected.FormatOption != 0 && event.Media.Type == MediaGeneratedImage && strings.EqualFold(event.Media.MIMEType, "image/gif")) ||
			(g.expected.Feature == FeatureImage && g.expected.FormatOption == 0 && event.Media.Type == MediaGeneratedImage)):
		g.hasMedia = true
	}
}

// checkMediaReply checks for canned failures, quota exhaustion, and text refusals when expected media was not received; input-blocked replies are left to failureTextGuard.
func (g *modelGuard) checkMediaReply() error {
	if g.hasMedia || g.blockNotice && g.failureReply && !isFailureText(g.text) {
		return nil
	}
	if g.limitNotice == "" && isKnownFailureText(g.text) {
		source := "stream:text"
		if g.failureReply {
			source = "stream:flag+text"
		}
		return failureTextError(g.text, source)
	}
	if g.expected.Feature == FeatureImage && g.expected.FormatOption == 0 {
		switch {
		case g.limitNotice != "" || isImageQuotaText(g.text):
			return imageQuotaError(g.text, g.limitNotice, parseVideoResetTime(time.Now(), g.limitNotice, g.text))
		case g.failureReply || isImageRefusalText(g.text):
			return imageRefusalError(g.text)
		}
		return nil
	}
	switch {
	case g.limitNotice != "" || isVideoQuotaText(g.text):
		return videoQuotaError(g.text, g.limitNotice, parseVideoResetTime(time.Now(), g.limitNotice, g.text))
	case g.expected.FormatOption != 0:
		message := "Gemini Web returned no generated GIF; please retry later"
		if trimmed := strings.TrimSpace(g.text); trimmed != "" {
			message = "Gemini Web did not generate a GIF and returned text instead: " + trimmed
		}
		return &ProtocolError{HTTPStatus: 502, Code: 502, Message: message, Retryable: true, Cause: ErrUpstreamFailureText}
	case isVideoRefusalText(g.text):
		return videoRefusalError(g.text)
	}
	return noVideoError(g.text)
}

// flush emits buffered events downstream in arrival order.
func (g *modelGuard) flush() error {
	pending := g.pending
	g.pending = nil
	for _, event := range pending {
		g.emitted = true
		if err := g.emit(event); err != nil {
			return err
		}
	}
	return nil
}

func (g *modelGuard) Complete() error {
	if g.expectsMedia() && !g.mediaChecked && !g.hasMedia {
		if err := g.checkMediaReply(); err != nil {
			return err
		}
	}
	if g.mismatch != nil {
		return g.mismatch
	}
	if !g.validated {
		return &ProtocolError{
			HTTPStatus: 502,
			Code:       502,
			Message:    fmt.Sprintf("Gemini Web response did not identify the serving model (requested %s)", g.expected.ID),
			Retryable:  true,
		}
	}
	if g.expectsMedia() && !g.mediaChecked {
		g.mediaChecked = true
		return g.flush()
	}
	return nil
}

func (g *modelGuard) Emitted() bool {
	return g.emitted
}

// isMediaGeneratorModel reports whether the upstream-reported model name is an image or music generator.
func isMediaGeneratorModel(name string) bool {
	return strings.HasPrefix(name, "Nano Banana") || strings.HasPrefix(name, "Lyria")
}

// ServedBy reports whether upstream metadata confirms the reply came from this model: variant models return the account default model's hash and are checked by name (non-Low thinking levels append the level name, e.g. "4 Neon High"), while mid-conversation switches to image/music models are not treated as downgrades.
func (m Model) ServedBy(metadata EventMetadataData) bool {
	if isMediaGeneratorModel(metadata.ModelName) {
		return true
	}
	if m.Variant == "" {
		return metadata.ModelHash == m.Hash
	}
	name := m.DisplayName
	switch m.Feature {
	case FeatureTask:
		name = strings.TrimSuffix(name, " Task")
	case FeatureDeepResearch:
		name = strings.TrimSuffix(name, " Deep Research")
	}
	return metadata.ModelName == name || strings.HasPrefix(metadata.ModelName, name+" ")
}

func modelMismatchError(expected Model, actual EventMetadataData) *ProtocolError {
	actualName := actual.ModelName
	if actualName == "" {
		actualName = actual.ModelHash
	}
	err := &ProtocolError{
		HTTPStatus: 502,
		Code:       502,
		Message:    fmt.Sprintf("Gemini Web responded with %s instead of requested %s", actualName, expected.ID),
		Retryable:  true,
		Cause:      ErrModelMismatch,
	}
	if actual.LimitNotice != "" {
		err.HTTPStatus, err.Code = 429, 429
		err.Message += ": " + actual.LimitNotice
		if resetAt := parseVideoResetTime(time.Now(), actual.LimitNotice); !resetAt.IsZero() {
			err.Cause = &ModelMismatchError{ResetAt: resetAt}
		} else if isHighDemandNotice(actual.LimitNotice) {
			err.Cause = &ModelMismatchError{HighDemand: true}
		}
	}
	return err
}
