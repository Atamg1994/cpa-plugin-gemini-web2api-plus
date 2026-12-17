package gemini

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// ErrModelMismatch indicates that upstream responded with a different model than requested, typically due to downgrade after quota exhaustion.
var ErrModelMismatch = errors.New("Gemini Web switched to a different model")

// modelGuard verifies the actual serving model before exposing any upstream event; for video generation, it also buffers events until a finished video arrives so quota exhaustion, text refusals, and text-only replies are detected.
type modelGuard struct {
	expected     Model
	emit         func(Event) error
	pending      []Event
	validated    bool
	emitted      bool
	text         string
	limitNotice  string
	failureReply bool
	// blockNotice indicates that an input-block filter notice appeared in the text body.
	blockNotice  bool
	hasVideo     bool
	videoChecked bool
}

func newModelGuard(expected Model, emit func(Event) error) *modelGuard {
	return &modelGuard{expected: expected, emit: emit}
}

func (g *modelGuard) Emit(event Event) error {
	if g.expected.Feature == FeatureVideo && !g.videoChecked {
		g.observeVideoEvent(event)
	}
	if g.validated && (g.expected.Feature != FeatureVideo || g.videoChecked) {
		g.emitted = true
		return g.emit(event)
	}
	if !g.validated && event.Kind == EventMetadata && event.Metadata != nil && event.Metadata.ModelHash != "" {
		if !g.expected.ServedBy(*event.Metadata) {
			return modelMismatchError(g.expected, *event.Metadata)
		}
		g.validated = true
	}
	if g.expected.Feature != FeatureVideo {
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
	if g.hasVideo && g.validated {
		g.videoChecked = true
		return g.flush()
	}
	if event.Kind == EventDone {
		if err := g.checkVideoReply(); err != nil {
			return err
		}
		if !g.validated {
			return nil
		}
		g.videoChecked = true
		return g.flush()
	}
	return nil
}

// observeVideoEvent records body text, quota notices, failure-reply flags, and finished video events for video generation responses.
func (g *modelGuard) observeVideoEvent(event Event) {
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
	case event.Kind == EventMedia && event.Candidate == 0 && event.Media != nil && event.Media.Type == MediaGeneratedVideo:
		g.hasVideo = true
	}
}

// checkVideoReply detects quota exhaustion, rate limiting, text refusals, or text-only replies when video generation produces no video; input-blocked replies are left to failureTextGuard to return an input-block error.
func (g *modelGuard) checkVideoReply() error {
	switch {
	case g.hasVideo, g.blockNotice && g.failureReply && !isFailureText(g.text):
		return nil
	case g.limitNotice != "" || isVideoQuotaText(g.text):
		return videoQuotaError(g.text, g.limitNotice, parseVideoResetTime(time.Now(), g.limitNotice, g.text))
	case isVideoRefusalText(g.text):
		return videoRefusalError(g.text)
	}
	return noVideoError(g.text)
}

// flush forwards buffered events downstream in arrival order.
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
	if g.expected.Feature == FeatureVideo && !g.videoChecked && !g.hasVideo {
		if err := g.checkVideoReply(); err != nil {
			return err
		}
	}
	if !g.validated {
		return &ProtocolError{
			HTTPStatus: 502,
			Code:       502,
			Message:    fmt.Sprintf("Gemini Web response did not identify the serving model (requested %s)", g.expected.ID),
			Retryable:  true,
		}
	}
	if g.expected.Feature == FeatureVideo && !g.videoChecked {
		g.videoChecked = true
		return g.flush()
	}
	return nil
}

func (g *modelGuard) Emitted() bool {
	return g.emitted
}

// ServedBy reports whether upstream metadata indicates the reply came from this model: variant model responses carry the account default model hash and are matched by model name, where upstream appends the effort label for thinking levels other than Low (e.g., 4 Neon High).
func (m Model) ServedBy(metadata EventMetadataData) bool {
	if m.Variant == "" {
		return metadata.ModelHash == m.Hash
	}
	name := m.DisplayName
	if m.Feature == FeatureTask {
		name = strings.TrimSuffix(name, " Task")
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
		Message:    fmt.Sprintf("Gemini Web switched to %s instead of requested model %s", actualName, expected.ID),
		Retryable:  true,
		Cause:      ErrModelMismatch,
	}
	if actual.LimitNotice != "" {
		err.HTTPStatus, err.Code = 429, 429
		err.Message += ": " + actual.LimitNotice
	}
	return err
}
