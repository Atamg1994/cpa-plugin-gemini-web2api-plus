package gemini

import (
	"errors"
	"fmt"
	"slices"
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
	hashChecked  bool
	nameChecked  bool
	emitted      bool
	text         string
	limitNotice  string
	failureReply bool
	// blockNotice indicates an input-block filter notice appeared in the response body.
	blockNotice  bool
	hasMedia     bool
	mediaChecked bool
	mismatch     *ProtocolError
	// renamed refreshes the account catalog and reports whether the requested model has been renamed to the upstream-reported model name.
	renamed func(name string) bool
}

func newModelGuard(expected Model, emit func(Event) error) *modelGuard {
	return &modelGuard{expected: expected, emit: emit}
}

func (g *modelGuard) expectsMedia() bool {
	return g.expected.Feature == FeatureVideo || g.expected.Feature == FeatureImage || g.expected.FormatOption != 0
}

func (g *modelGuard) needsHash() bool {
	return !g.expected.TemporaryChat && g.expected.Variant == ""
}

func (g *modelGuard) needsName() bool {
	return g.expected.checksName()
}

// ready reports whether all required identity checks (hash and/or model name) for the serving model have passed.
func (g *modelGuard) ready() bool {
	return (!g.needsHash() || g.hashChecked) && (!g.needsName() || g.nameChecked)
}

// hasIdentity reports whether at least the primary identity check passed (hash when checked, otherwise model name).
func (g *modelGuard) hasIdentity() bool {
	if g.needsHash() {
		return g.hashChecked
	}
	return g.nameChecked
}

func (g *modelGuard) Emit(event Event) error {
	if g.expectsMedia() && !g.mediaChecked {
		g.observeMediaEvent(event)
	}
	if g.ready() && (!g.expectsMedia() || g.mediaChecked) {
		g.emitted = true
		return g.emit(event)
	}
	if !g.ready() && event.Kind == EventMetadata && event.Metadata != nil {
		meta := *event.Metadata
		var err *ProtocolError
		switch {
		case isMediaGeneratorModel(meta.ModelName):
			g.hashChecked, g.nameChecked, g.mismatch = true, true, nil
		default:
			if g.needsHash() && !g.hashChecked && meta.ModelHash != "" {
				if meta.ModelHash != g.expected.Hash {
					err = modelMismatchError(g.expected, meta)
				} else {
					g.hashChecked = true
					g.mismatch = nil
				}
			}
			if err == nil && g.needsName() && !g.nameChecked && meta.ModelName != "" && (!g.needsHash() || g.hashChecked) {
				if g.expected.answeredAs(meta.ModelName) || g.renamedTo(meta) {
					g.nameChecked = true
					g.mismatch = nil
				} else {
					err = modelMismatchError(g.expected, meta)
				}
			}
		}
		if err != nil {
			if !g.expectsMedia() {
				return err
			}
			g.mismatch = err
		}
	}
	if event.Kind == EventError {
		return g.emit(event)
	}
	if !g.expectsMedia() {
		g.pending = append(g.pending, event)
		if g.ready() || event.Kind == EventDone && g.hasIdentity() && g.mismatch == nil {
			return g.flush()
		}
		return nil
	}
	g.pending = append(g.pending, event)
	if g.hasMedia && g.ready() {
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
		if !g.hasIdentity() {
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
	if !g.hasIdentity() {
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
	if len(g.pending) > 0 {
		return g.flush()
	}
	return nil
}

// renamedTo checks whether a name mismatch with a matching hash indicates the same model was renamed on Gemini Web.
func (g *modelGuard) renamedTo(metadata EventMetadataData) bool {
	if g.renamed == nil || metadata.ModelName == "" || !g.expected.checksName() || g.expected.Variant == "" && !g.expected.TemporaryChat && metadata.ModelHash != g.expected.Hash {
		return false
	}
	return g.renamed(metadata.ModelName)
}

func (g *modelGuard) Emitted() bool {
	return g.emitted
}

// isMediaGeneratorModel reports whether the upstream-reported model name is an image or music generator.
func isMediaGeneratorModel(name string) bool {
	return strings.HasPrefix(name, "Nano Banana") || strings.HasPrefix(name, "Lyria")
}

// ServedBy reports whether upstream metadata confirms the reply came from this model: variant models return the account default model's hash and are checked by name, while non-Auto chat/Task models verify model names when reported (allowing non-Low level suffixes like "Neon High"); mid-conversation switches to image/music models are not treated as downgrades.
func (m Model) ServedBy(metadata EventMetadataData) bool {
	if isMediaGeneratorModel(metadata.ModelName) {
		return true
	}
	if m.TemporaryChat {
		return m.answeredAs(metadata.ModelName)
	}
	if m.Variant == "" {
		return metadata.ModelHash == m.Hash && (!m.checksName() || metadata.ModelName == "" || m.answeredAs(metadata.ModelName))
	}
	return m.answeredAs(metadata.ModelName)
}

// autoMode is the mode ID for Gemini Web's "Auto" model entry, which dynamically picks another model and reports that serving model's name.
const autoMode = 6

// checksName reports whether this model verifies the upstream-reported model name: temporary chat entries, variants, and non-Auto chat/Task models.
func (m Model) checksName() bool {
	return m.TemporaryChat || m.Variant != "" || m.Mode != autoMode && m.Gem == "" && (m.Feature == 0 || m.Feature == FeatureTask)
}

// answeredAs reports whether modelName equals any entry in ServedNames or begins with one followed by a space and thinking level suffix.
func (m Model) answeredAs(modelName string) bool {
	return slices.ContainsFunc(m.ServedNames, func(name string) bool { return modelName == name || strings.HasPrefix(modelName, name+" ") })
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
