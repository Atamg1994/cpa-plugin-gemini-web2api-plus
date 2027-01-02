package gemini

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxProtocolFrameSize = 64 * 1024 * 1024

// errStreamEnded indicates the generation stream was closed by the server before the end frame.
var errStreamEnded = errors.New("Gemini Web response interrupted before completion")

// ErrConversationLost indicates the continued web conversation no longer exists upstream (replied in a new conversation or returned 1097).
var ErrConversationLost = errors.New("Gemini Web conversation has expired")

// FrameDecoder converts cumulative Google frames into a deduplicated normalized event stream.
type FrameDecoder struct {
	texts       map[int]string
	emittedText map[int]string
	thoughts    map[int]string
	codes       map[codeEventKey]codeSnapshot
	citations   map[int][]Citation
	// markerCitations maps candidate indices to web sources referenced by inline citation markers.
	markerCitations map[int][]Citation
	imageProgress   Phase
	media           map[string]struct{}
	lastSession     ConversationSnapshot
	// lost holds the replacement session assigned upstream when a continued conversation expires.
	lost        ConversationSnapshot
	metadata    EventMetadataData
	protocolErr *ProtocolError
	sawComplete bool
	sawError    bool
	sawEnd      bool
	// background indicates the stream ended as a background generation record or running Task state; the final output is fetched via hNvQHb.
	background bool
	// videoBackground indicates video_generation background progress was observed in the stream, requiring hNvQHb polling until media arrives even if the primary candidate finishes early with refusal text.
	videoBackground bool
	// awaitIncomplete treats streams without a completed candidate as background generation (used for Deep Research plan turns).
	awaitIncomplete bool
	// continuedCID is the web conversation ID being continued in this turn, or empty for a new conversation.
	continuedCID string
	// researchConfirm holds the confirm button label from the Deep Research plan card.
	researchConfirm string
	// heartbeat is invoked upon receiving an upstream keepalive heartbeat frame [{"37":[n]}].
	heartbeat func()
}

type codeEventKey struct {
	Candidate int
	Index     int
	Type      CodeEventType
}

type codeSnapshot struct {
	Index    int
	Type     CodeEventType
	Language string
	Content  string
	Offset   int
	Complete bool
}

// NewFrameDecoder creates an isolated decoder for a single response.
func NewFrameDecoder() *FrameDecoder {
	decoder := &FrameDecoder{}
	decoder.reset()
	return decoder
}

// begin resets decoder state for a new response turn.
func (d *FrameDecoder) begin(state *ConversationState) {
	d.reset()
	d.protocolErr = nil
	d.lastSession = state.Snapshot()
	d.continuedCID = d.lastSession.CID
}

// Decode parses stream records produced by records in order and atomically updates conversation state.
func (d *FrameDecoder) Decode(records func(yield func(streamRecord) error) error, state *ConversationState, emit func(Event) error) error {
	d.begin(state)

	var protocolErr *ProtocolError
	err := records(func(record streamRecord) error {
		switch {
		case record.bardCode != 0:
			protocolErr = bardProtocolError(record.bardCode)
			if record.bardCode == 1097 && d.continuedCID != "" {
				protocolErr = conversationLostError(fmt.Sprintf("continued web conversation %s has expired in Gemini Web (1097)", d.continuedCID))
			}
			d.sawError = true
			return emit(Event{Kind: EventError, Err: protocolErr, FinishReason: FinishError})
		case record.err != nil:
			protocolErr = record.err
			d.sawError = true
			return emit(Event{Kind: EventError, Err: protocolErr, FinishReason: FinishError})
		case record.end:
			d.sawEnd = true
			if ((d.background || d.awaitIncomplete) && !d.sawComplete || d.videoBackground && len(d.media) == 0) && !d.sawError {
				d.background = true
				return nil
			}
			return d.finish(state, emit)
		case isHeartbeat(record.payload):
			if d.heartbeat != nil {
				d.heartbeat()
			}
			return nil
		}
		return d.decodePayload(record.payload, state, emit)
	})
	if err == nil && protocolErr == nil && !d.sawEnd {
		err = retryableProtocolError(errStreamEnded.Error(), errStreamEnded)
	}
	if streamInterrupted(err) {
		for candidateIndex := range d.texts {
			if flushErr := d.flushText(candidateIndex, emit); flushErr != nil {
				return flushErr
			}
		}
	}
	if err != nil {
		return err
	}
	if protocolErr == nil && d.protocolErr != nil {
		protocolErr = d.protocolErr
	}
	if protocolErr != nil {
		return protocolErr
	}
	return nil
}

// isHeartbeat reports whether payload is an upstream wait heartbeat frame [{"37":[n]}] (~every 60s during generation).
func isHeartbeat(payload []any) bool {
	if len(payload) != 1 {
		return false
	}
	fields, ok := payload[0].(map[string]any)
	if !ok {
		return false
	}
	_, ok = fields["37"]
	return ok && len(fields) == 1
}

// decodeTurn parses a completed turn fetched via hNvQHb, emitting only text not yet emitted by the decoder.
func (d *FrameDecoder) decodeTurn(payload []any, state *ConversationState, emit func(Event) error) error {
	if err := d.decodePayload(payload, state, emit); err != nil {
		return err
	}
	return d.finish(state, emit)
}

// finish flushes remaining text and emits the completion event with finish reason.
func (d *FrameDecoder) finish(state *ConversationState, emit func(Event) error) error {
	if !d.sawComplete && !d.sawError {
		return retryableProtocolError("Gemini Web response ended before completion", nil)
	}
	for candidateIndex := range d.texts {
		if err := d.flushText(candidateIndex, emit); err != nil {
			return err
		}
	}
	finish := FinishStop
	if d.sawError {
		finish = FinishError
	}
	return emit(Event{Kind: EventDone, FinishReason: finish, Session: state.Snapshot()})
}

// bardProtocolError maps a BardErrorInfo error code to public HTTP status and retry policy.
func bardProtocolError(code int) *ProtocolError {
	err := &ProtocolError{HTTPStatus: 502, Code: code, Retryable: true}
	switch code {
	case 1030:
		err.HTTPStatus = 429
		err.Message = "Gemini Web is experiencing high traffic or service overload (1030)"
	case 1031:
		err.HTTPStatus = 400
		err.Retryable = false
		err.Message = "Google account storage is full; cannot process request (1031)"
	case 1033:
		err.HTTPStatus = 503
		err.Cause = ErrAccountRestricted
		err.Message = "Gemini Web account failed trust verification (1033)"
	case 1036:
		err.HTTPStatus = 429
		err.Message = "Gemini Web file chat quota reached (1036)"
	case 1037:
		err.HTTPStatus = 429
		err.Message = "Gemini Web account has reached the usage limit for this model (1037)"
	case 1050:
		err.HTTPStatus = 400
		err.Retryable = false
		err.Message = "Gemini Web model is incompatible with conversation history (1050)"
	case 1052:
		err.Retryable = false
		err.Message = "Gemini Web rejected model request header; model unavailable or protocol changed (1052)"
	case 1061:
		err.HTTPStatus = 403
		err.Message = "Gemini Web account does not support this feature or model (1061)"
	case 1068:
		err.HTTPStatus = 429
		err.Message = "Gemini Web dynamic view quota reached (1068)"
	case 1095:
		err.HTTPStatus = 429
		err.Message = "Gemini Web temporarily rate-limited this account (1095)"
	case 1060:
		err.HTTPStatus = 403
		err.Message = "Google temporarily restricted the current egress IP (1060)"
	case 1100:
		err.HTTPStatus = 400
		err.Retryable = false
		err.Message = "Gemini Web could not read an attachment in the request, e.g., a 0-byte file (1100)"
	case 1152, 1185:
		err.Message = fmt.Sprintf("Gemini Web failed to generate this turn upstream (%d)", code)
	default:
		err.Message = fmt.Sprintf("Gemini Web returned error code %d", code)
	}
	return err
}

func (d *FrameDecoder) reset() {
	d.texts = make(map[int]string)
	d.emittedText = make(map[int]string)
	d.thoughts = make(map[int]string)
	d.codes = make(map[codeEventKey]codeSnapshot)
	d.citations = make(map[int][]Citation)
	d.markerCitations = make(map[int][]Citation)
	d.imageProgress = PhaseUnknown
	d.media = make(map[string]struct{})
	d.lastSession = ConversationSnapshot{}
	d.lost = ConversationSnapshot{}
	d.metadata = EventMetadataData{}
	d.sawComplete = false
	d.sawError = false
	d.sawEnd = false
	d.background = false
	d.videoBackground = false
}

// conversationLostError returns a 409 error indicating the continued web conversation has expired.
func conversationLostError(message string) *ProtocolError {
	return &ProtocolError{HTTPStatus: 409, Message: message, Cause: ErrConversationLost}
}

func (d *FrameDecoder) decodePayload(payload []any, state *ConversationState, emit func(Event) error) error {
	session := d.sessionFromPayload(payload, state.Snapshot())
	if d.continuedCID != "" && session.CID != d.continuedCID {
		d.lost = session
		return conversationLostError(fmt.Sprintf("continued web conversation %s has expired in Gemini Web; upstream replied in new conversation %s", d.continuedCID, session.CID))
	}
	if session != d.lastSession {
		state.Update(session)
		d.lastSession = state.Snapshot()
		if err := emit(Event{Kind: EventSession, Session: d.lastSession}); err != nil {
			return err
		}
	}
	if err := d.decodeMetadata(payload, emit); err != nil {
		return err
	}
	if err := d.decodeImageProgress(payload, emit); err != nil {
		return err
	}
	if err := d.decodeCustomMCPProgress(payload, emit); err != nil {
		return err
	}

	container, ok := arrayAt(payload, 4)
	if !ok {
		return nil
	}
	candidateIndex := 0
	for _, rawCandidate := range container {
		candidate, ok := rawCandidate.([]any)
		if !ok || !isCandidate(candidate) {
			continue
		}
		if cardErr := parseCustomMCPConfirmCard(candidate); cardErr != nil {
			d.sawError = true
			d.protocolErr = cardErr
			return emit(Event{Kind: EventError, Err: cardErr, FinishReason: FinishError})
		}
		rcid, _ := stringAt(candidate, 0)
		if rcid != "" && rcid != state.Snapshot().RCID {
			state.Update(ConversationSnapshot{RCID: rcid})
			d.lastSession = state.Snapshot()
			if err := emit(Event{Kind: EventSession, Candidate: candidateIndex, Session: d.lastSession}); err != nil {
				return err
			}
		}

		thought := extractCandidateThought(candidate)
		thought = dedupeThoughtSnapshot(normalizeSnapshot(thought))
		if event, changed := diffSnapshot(EventThought, candidateIndex, d.thoughts[candidateIndex], thought); changed {
			d.thoughts[candidateIndex] = thought
			if err := emit(event); err != nil {
				return err
			}
		}
		if err := d.decodeContent(candidate, candidateIndex, emit); err != nil {
			return err
		}
		phaseValue, _ := intAt(candidate, 8, 0)
		phase := Phase(phaseValue)
		if plan, ok := richContentField(candidate, 55); ok {
			d.researchConfirm, _ = stringAt(plan, 3, 0)
		}
		if _, ok := richContentField(candidate, 57); ok && phase != PhaseComplete {
			d.background = true
		}
		if phase == PhaseComplete {
			if err := d.flushText(candidateIndex, emit); err != nil {
				return err
			}
			d.sawComplete = d.sawComplete || candidateIndex == 0
		}
		if err := d.decodeCitations(candidate, candidateIndex, emit); err != nil {
			return err
		}
		if err := d.decodeMedia(candidate, candidateIndex, state.Snapshot(), emit); err != nil {
			return err
		}
		candidateIndex++
	}
	return nil
}

// extractCandidateThought reads the legacy thought snapshot candidate[37][0][0] (_.jXd field 1)
// and falls back to concatenating structured thought steps in candidate[37][1] (_.jXd field 2 p5d list).
func extractCandidateThought(candidate []any) string {
	if thought, _ := stringAt(candidate, 37, 0, 0); thought != "" {
		return thought
	}
	steps, ok := arrayAt(candidate, 37, 1)
	if !ok || len(steps) == 0 {
		return ""
	}
	var parts []string
	for _, rawStep := range steps {
		step, ok := rawStep.([]any)
		if !ok {
			continue
		}
		header, _ := stringAt(step, 5)
		body, _ := stringAt(step, 0, 0)
		if body == "" {
			body, _ = stringAt(step, 4, 0)
		}
		header = strings.TrimSpace(header)
		body = strings.TrimSpace(body)
		switch {
		case header != "" && body != "" && !strings.HasPrefix(body, header):
			parts = append(parts, header+"\n"+body)
		case body != "":
			parts = append(parts, body)
		case header != "":
			parts = append(parts, header)
		}
	}
	return strings.Join(parts, "\n\n")
}

func (d *FrameDecoder) decodeImageProgress(payload []any, emit func(Event) error) error {
	value, _ := jspbField(payload, 6)
	raw, ok := value.([]any)
	if !ok {
		return nil
	}
	tool, _ := stringAt(raw, 1, 0)
	category, _ := intAt(raw, 1, 3, 1, 7, 0)
	status, _ := intAt(raw, 1, 2)
	if tool == "video_generation" {
		d.background = true
		d.videoBackground = true
	}
	if task, ok := intAt(raw, 12, 4, 0); ok {
		d.background = task == 4
	}
	if tool != "data_analysis_tool" || category != 20 && category != 23 {
		return nil
	}
	phase := PhaseUnknown
	switch status {
	case 1:
		phase = PhaseGenerating
	case 4:
		phase = PhaseToolComplete
	}
	if phase == PhaseUnknown || phase == d.imageProgress {
		return nil
	}
	d.imageProgress = phase
	return emit(Event{Kind: EventImageProgress, Phase: phase})
}

// decodeCustomMCPProgress extracts the Custom MCP tool name invoked by upstream Remy task frames (f7.f13 / f25.f1).
func (d *FrameDecoder) decodeCustomMCPProgress(payload []any, emit func(Event) error) error {
	if meta, ok := jspbField(payload, 24); ok {
		if entry, ok := arrayAt(meta, 0); ok {
			extID, _ := stringAt(entry, 0)
			toolName, _ := stringAt(entry, 1)
			if strings.HasPrefix(extID, customMCPExtensionPrefix) && toolName != "" {
				if err := emit(Event{Kind: EventMCPTool, Delta: toolName}); err != nil {
					return err
				}
			}
		}
	}
	if prog, ok := jspbField(payload, 6); ok {
		if remy, ok := arrayAt(prog, 12); ok {
			if call, ok := arrayAt(remy, 0); ok {
				if toolName, ok := stringAt(call, 7, 0, 1); ok && toolName != "" {
					if err := emit(Event{Kind: EventMCPTool, Delta: toolName}); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

// parseCustomMCPConfirmCard detects Custom MCP confirmation cards (rich content key 154) at candidate[12][34] so placeholder links are not emitted as plain replies.
func parseCustomMCPConfirmCard(candidate []any) *ProtocolError {
	cards, ok := richContentField(candidate, 34)
	if !ok {
		return nil
	}
	rows, ok := cards.([]any)
	if !ok {
		return nil
	}
	for _, raw := range rows {
		pair, ok := raw.([]any)
		if !ok || len(pair) < 2 {
			continue
		}
		bundle, ok := pair[1].(map[string]any)
		if !ok {
			continue
		}
		card, ok := bundle["154"].([]any)
		if !ok {
			continue
		}
		appName, _ := stringAt(card, 1)
		prompt, _ := stringAt(card, 2)
		msg := "Gemini Web requires browser confirmation for this Custom MCP tool action"
		if appName != "" || prompt != "" {
			msg = fmt.Sprintf("Gemini Web requires confirmation for custom app action (%s): %s", appName, prompt)
		}
		return &ProtocolError{HTTPStatus: 409, Message: msg}
	}
	return nil
}

func (d *FrameDecoder) sessionFromPayload(payload []any, current ConversationSnapshot) ConversationSnapshot {
	values, ok := arrayAt(payload, 1)
	if !ok {
		return current
	}
	if cid, ok := stringAt(values, 0); ok && cid != "" {
		current.CID = cid
	}
	if rid, ok := stringAt(values, 1); ok && rid != "" {
		current.RID = rid
	}
	if token, ok := jspbString(payload, 25); ok && token != "" && token != channelCommitted {
		current.Token = token
	}
	return current
}

func (d *FrameDecoder) decodeMetadata(payload []any, emit func(Event) error) error {
	next := d.metadata
	if title, ok := jspbField(payload, 10); ok {
		next.Title, _ = stringAt(title, 0)
	}
	if token, ok := jspbField(payload, 20); ok {
		next.ControlToken, _ = stringAt(token, 0)
	}
	if modelHash, ok := jspbString(payload, 39); ok {
		next.ModelHash = modelHash
	}
	if modelName, ok := jspbString(payload, 42); ok {
		next.ModelName = modelName
	}
	if notice, ok := jspbField(payload, 52); ok {
		title, _ := stringAt(notice, 0, 0)
		detail, _ := stringAt(notice, 1, 0)
		next.LimitNotice = strings.TrimSpace(title + " " + detail)
	}
	if flag, ok := jspbField(payload, 31); ok {
		next.FailureReply = flag == true || flag == float64(1)
	}
	if next == d.metadata {
		return nil
	}
	d.metadata = next
	copy := next
	return emit(Event{Kind: EventMetadata, Metadata: &copy})
}

func (d *FrameDecoder) decodeContent(candidate []any, candidateIndex int, emit func(Event) error) error {
	raw, _ := stringAt(candidate, 1, 0)
	text, codes, citations := visibleContent(candidate, raw)
	if documentChipPattern.MatchString(text) {
		return retryableProtocolError("Gemini Web response completed, but document content (Deep Research report or Canvas document) is missing", nil)
	}
	d.markerCitations[candidateIndex] = citations
	seen := make(map[codeEventKey]struct{}, len(codes))
	for _, code := range codes {
		key := codeEventKey{Candidate: candidateIndex, Index: code.Index, Type: code.Type}
		seen[key] = struct{}{}
		previous := d.codes[key]
		event, changed := diffSnapshot(EventCode, candidateIndex, previous.Content, code.Content)
		if !changed && previous.Language == code.Language && previous.Offset == code.Offset && previous.Complete == code.Complete {
			continue
		}
		if !changed {
			event = Event{
				Kind: EventCode, Candidate: candidateIndex, Operation: SnapshotReplace,
				Snapshot: code.Content, PrefixLength: utf8.RuneCountInString(code.Content),
			}
		}
		d.codes[key] = code
		data := CodeExecutionEvent{Index: code.Index, Type: code.Type, Language: code.Language, Offset: code.Offset, Complete: code.Complete}
		event.Code = &data
		if err := emit(event); err != nil {
			return err
		}
	}
	for key, previous := range d.codes {
		if key.Candidate != candidateIndex {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		delete(d.codes, key)
		data := CodeExecutionEvent{Index: key.Index, Type: key.Type, Language: previous.Language, Offset: previous.Offset, Complete: true}
		if err := emit(Event{Kind: EventCode, Candidate: candidateIndex, Operation: SnapshotTruncate, PrefixLength: 0, Code: &data}); err != nil {
			return err
		}
	}
	d.texts[candidateIndex] = text
	text = text[:pendingTailStart(text)]
	if event, changed := diffSnapshot(EventText, candidateIndex, d.emittedText[candidateIndex], text); changed {
		d.emittedText[candidateIndex] = text
		if err := emit(event); err != nil {
			return err
		}
	}
	return nil
}

// transcriptEnd is the prompt transcript turn-end marker that models sometimes echo at the end of a reply.
const transcriptEnd = "<|im_end|>"

// transcriptModel is the role tag models sometimes echo after <|im_end|> at the end of a reply.
const transcriptModel = "<|model|>"

// transcriptEndMarkers matches echoed transcript turn-end markers (and trailing <|model|> role tags) with trailing whitespace at the end of a reply.
var transcriptEndMarkers = regexp.MustCompile(`(?:<\|im_end\|>|<\|model\|>)\s*$`)

// trimTranscriptEnd strips echoed turn-end markers and any incomplete prefix of them from the end of a reply.
func trimTranscriptEnd(text string) string {
	if !strings.Contains(text, "<|") {
		return text
	}
	for _, marker := range []string{transcriptEnd, transcriptModel} {
		for size := len(marker) - 1; size > 1; size-- {
			if strings.HasSuffix(text, marker[:size]) {
				text = text[:len(text)-size]
				break
			}
		}
	}
	for {
		loc := transcriptEndMarkers.FindStringIndex(text)
		if loc == nil {
			break
		}
		text = text[:loc[0]]
	}
	return text
}

// visibleContent converts raw candidate text into visible output text, code execution blocks, and web sources referenced by inline citation markers; code block offsets are rune positions in the output text.
func visibleContent(candidate []any, raw string) (string, []codeSnapshot, []Citation) {
	raw = stripFollowUps(stripProhibitToolCalling(expandImageResults(candidate, renderWidgets(candidate, stripContentCards(candidate, raw)))))
	tables := citationTables(candidate)
	prepared := stripOfficialMarkers(markCitations(restoreAutolinks(expandDocuments(candidate, stripChameleon(raw))), tables))
	text, codes := parseStructuredContent(prepared)
	text = trimTranscriptEnd(text)
	if len(codes) > 0 {
		runes := []rune(text)
		for index, code := range codes {
			offset := min(max(code.Offset, 0), len(runes))
			prefix, _ := takeCitations(string(runes[:offset]), tables)
			codes[index].Offset = utf8.RuneCountInString(prefix)
		}
	}
	text, citations := takeCitations(text, tables)
	return text, codes, citations
}

func (d *FrameDecoder) flushText(candidateIndex int, emit func(Event) error) error {
	text := d.texts[candidateIndex]
	text = text[:unclosedProhibitStart(text)]
	event, changed := diffSnapshot(EventText, candidateIndex, d.emittedText[candidateIndex], text)
	if !changed {
		return nil
	}
	d.emittedText[candidateIndex] = text
	return emit(event)
}

func (d *FrameDecoder) decodeCitations(candidate []any, candidateIndex int, emit func(Event) error) error {
	raw, _ := valueAt(candidate, 2, 1)
	next := parseCitations(raw)
	for _, citation := range d.markerCitations[candidateIndex] {
		citation.ID = len(next) + 1
		next = append(next, citation)
	}
	if slices.Equal(next, d.citations[candidateIndex]) {
		return nil
	}
	d.citations[candidateIndex] = append([]Citation(nil), next...)
	return emit(Event{Kind: EventCitations, Candidate: candidateIndex, Citations: next})
}

func (d *FrameDecoder) decodeMedia(candidate []any, candidateIndex int, session ConversationSnapshot, emit func(Event) error) error {
	rcid, _ := stringAt(candidate, 0)
	if raw, ok := richContentField(candidate, 7); ok {
		if itemsValue, ok := valueAt(raw, 0); ok {
			if items, ok := itemsValue.([]any); ok {
				for index, item := range items {
					mediaURL, _ := stringAt(item, 0, 3, 3)
					if isGeneratedImagePlaceholder(mediaURL) {
						continue
					}
					fileName, _ := stringAt(item, 0, 3, 2)
					mimeType, _ := stringAt(item, 0, 3, 11)
					generator, _ := stringAt(item, 3, 18)
					placeholder, _ := stringAt(item, 1, 0)
					width, _ := intAt(item, 0, 3, 15, 0)
					height, _ := intAt(item, 0, 3, 15, 1)
					sizeBytes, _ := intAt(item, 0, 3, 15, 2)
					entry, _ := item.([]any)
					if err := d.emitMedia(candidateIndex, &Media{
						Type: MediaGeneratedImage, URL: mediaURL, Title: fmt.Sprintf("[Generated Image %d]", index+1),
						FileName: fileName, MIMEType: mimeType, Generator: generator, Placeholder: placeholder,
						Width: width, Height: height, SizeBytes: sizeBytes, Offset: mediaPlaceholderOffset(candidate, placeholder),
						download: &imageDownload{entry: entry, cid: session.CID, rid: session.RID, rcid: rcid, index: index},
					}, emit); err != nil {
						return err
					}
				}
			}
		}
	}
	if raw, ok := richContentField(candidate, 59); ok {
		if err := videoQuotaErrorFromRichContent(raw); err != nil {
			return err
		}
		file, _ := valueAt(raw, 0, 0, 0, 0)
		placeholder, _ := stringAt(candidate, 1, 0)
		placeholder = generatedVideoPattern.FindString(placeholder)
		if err := d.emitGeneratedFile(candidate, candidateIndex, MediaGeneratedVideo, file, placeholder, emit); err != nil {
			return err
		}
		if err := d.decodeAnimatedImages(candidate, candidateIndex, raw, emit); err != nil {
			return err
		}
	}
	if raw, ok := richContentField(candidate, 86); ok {
		audio, _ := valueAt(raw, 0, 1)
		placeholder, _ := stringAt(raw, 6, 0)
		if err := d.emitGeneratedFile(candidate, candidateIndex, MediaGeneratedAudio, audio, placeholder, emit); err != nil {
			return err
		}
		video, _ := valueAt(raw, 1, 1)
		if err := d.emitGeneratedFile(candidate, candidateIndex, MediaGeneratedVideo, video, "", emit); err != nil {
			return err
		}
	}
	return nil
}

// emitGeneratedFile emits finished video and music files; the download URL is index 2 of the item's link list (index 1 is the thumbnail for videos).
func (d *FrameDecoder) emitGeneratedFile(candidate []any, candidateIndex int, mediaType MediaType, file any, placeholder string, emit func(Event) error) error {
	mediaURL, _ := stringAt(file, 7, 1)
	fileName, _ := stringAt(file, 2)
	mimeType, _ := stringAt(file, 11)
	width, _ := intAt(file, 17, 1)
	height, _ := intAt(file, 17, 2)
	media := &Media{
		Type: mediaType, URL: mediaURL, Title: fileName, FileName: fileName, MIMEType: mimeType,
		Placeholder: placeholder, Width: width, Height: height, Offset: mediaPlaceholderOffset(candidate, placeholder),
	}
	if mediaType == MediaGeneratedVideo {
		media.Thumbnail, _ = stringAt(file, 7, 0)
	}
	return d.emitMedia(candidateIndex, media, emit)
}

func (d *FrameDecoder) emitMedia(candidateIndex int, media *Media, emit func(Event) error) error {
	if media == nil || media.URL == "" {
		return nil
	}
	key := string(media.Type) + "\x00" + media.URL
	if _, exists := d.media[key]; exists {
		return nil
	}
	d.media[key] = struct{}{}
	return emit(Event{Kind: EventMedia, Candidate: candidateIndex, Media: media})
}

func isGeneratedImagePlaceholder(value string) bool {
	imageURL, err := url.Parse(value)
	return err == nil && imageURL.Hostname() == "googleusercontent.com" && strings.HasPrefix(imageURL.Path, "/image_generation_content/")
}

var (
	structuredCodePattern = regexp.MustCompile("(?m)^```([^?`\\r\\n]*)\\?(code_reference|code_stdout|code_stderr)&code_event_index=(\\d+)\\r?\\n")
	// generatedImageTagPattern matches generated image tags in text; group 1 is the placeholder path after stripping http://googleusercontent.com/.
	generatedImageTagPattern = regexp.MustCompile(`<Image alt="[^"]*" src="(image_generation_content/\d+)"/>`)
	artifactPattern          = regexp.MustCompile("(?m)^(?:https?://googleusercontent\\.com/(?:image_generation_content|generated_video_content|generated_music_content|generated_animated_image)/\\S+|" + generatedImageTagPattern.String() + ")\\s*")
	generatedVideoPattern    = regexp.MustCompile(`https?://googleusercontent\.com/generated_video_content/\S+`)
)

// fullSizeImageAssetURL appends =s0 to generated image/GIF lh3 URLs so prepareGeneratedMediaURL does not append =s1024-rj and flatten animated GIFs into static JPEGs.
func fullSizeImageAssetURL(mediaURL, mimeType string) string {
	if !strings.HasPrefix(strings.ToLower(mimeType), "image/") || !strings.Contains(mediaURL, "lh3.googleusercontent.com/") {
		return mediaURL
	}
	slash := strings.LastIndexByte(mediaURL, '/')
	if slash >= 0 && !strings.Contains(mediaURL[slash+1:], "=") {
		return mediaURL + "=s0"
	}
	return mediaURL
}

// decodeAnimatedImages extracts looping GIF animations emitted by video models (models/omni_1p5_gif) under rich-content slot 60 [0][0][9].
func (d *FrameDecoder) decodeAnimatedImages(candidate []any, candidateIndex int, raw any, emit func(Event) error) error {
	itemsValue, ok := valueAt(raw, 0, 0, 9)
	if !ok {
		return nil
	}
	items, ok := itemsValue.([]any)
	if !ok {
		return nil
	}
	generator, _ := stringAt(raw, 0, 0, 1, 2, 2)
	placeholder, _ := stringAt(raw, 0, 0, 2, 0)
	for _, entry := range items {
		mediaURL, _ := stringAt(entry, 3)
		mimeType, _ := stringAt(entry, 11)
		if !strings.Contains(mediaURL, "lh3.googleusercontent.com/gg/") || !strings.HasPrefix(strings.ToLower(mimeType), "image/") {
			continue
		}
		fileName, _ := stringAt(entry, 2)
		if fileName == "" {
			fileName = "animated_image.gif"
		}
		width, _ := intAt(entry, 15, 0)
		height, _ := intAt(entry, 15, 1)
		sizeBytes, _ := intAt(entry, 15, 2)
		if err := d.emitMedia(candidateIndex, &Media{
			Type:        MediaGeneratedImage,
			URL:         fullSizeImageAssetURL(mediaURL, mimeType),
			Title:       fileName,
			FileName:    fileName,
			MIMEType:    mimeType,
			Generator:   generator,
			Placeholder: placeholder,
			Width:       width,
			Height:      height,
			SizeBytes:   sizeBytes,
			Offset:      mediaPlaceholderOffset(candidate, placeholder),
		}, emit); err != nil {
			return err
		}
	}
	return nil
}

func parseStructuredContent(raw string) (string, []codeSnapshot) {
	if !strings.Contains(raw, "&code_event_index=") {
		return normalizeSnapshot(stripArtifacts(raw)), nil
	}
	var text strings.Builder
	codes := make([]codeSnapshot, 0)
	cursor := 0
	for cursor < len(raw) {
		match := structuredCodePattern.FindStringSubmatchIndex(raw[cursor:])
		if match == nil {
			text.WriteString(raw[cursor:])
			break
		}
		start := cursor + match[0]
		bodyStart := cursor + match[1]
		text.WriteString(raw[cursor:start])
		language := raw[cursor+match[2] : cursor+match[3]]
		typeName := raw[cursor+match[4] : cursor+match[5]]
		indexValue := raw[cursor+match[6] : cursor+match[7]]
		index, _ := strconv.Atoi(indexValue)
		remainder := raw[bodyStart:]
		closing := strings.Index(remainder, "\n```")
		content := remainder
		complete := false
		if closing >= 0 {
			content = strings.TrimSuffix(remainder[:closing], "\r")
			cursor = bodyStart + closing + len("\n```")
			if cursor < len(raw) && raw[cursor] == '\r' {
				cursor++
			}
			if cursor < len(raw) && raw[cursor] == '\n' {
				cursor++
			}
			complete = true
		} else {
			cursor = len(raw)
		}
		visiblePrefix := normalizeSnapshot(stripArtifacts(text.String()))
		codes = append(codes, codeSnapshot{
			Index: index, Type: CodeEventType(typeName), Language: language,
			Content: content, Offset: utf8.RuneCountInString(visiblePrefix), Complete: complete,
		})
	}
	return normalizeSnapshot(stripArtifacts(text.String())), codes
}

// stripArtifacts removes generated-content placeholder lines and generated image tags from body text.
func stripArtifacts(text string) string {
	if !strings.Contains(text, "googleusercontent.com/") && !strings.Contains(text, "<Image alt=") {
		return text
	}
	return artifactPattern.ReplaceAllString(text, "")
}

func parseCitations(raw any) []Citation {
	groups, ok := raw.([]any)
	if !ok {
		return nil
	}
	result := make([]Citation, 0)
	for _, group := range groups {
		entriesValue, _ := valueAt(group, 2)
		entries, _ := entriesValue.([]any)
		sourceID, _ := stringAt(group, 3)
		claim, _ := stringAt(group, 0, 0)
		start, _ := intAt(group, 0, 3, 0, 0)
		end, _ := intAt(group, 0, 3, 0, 1)
		for _, entry := range entries {
			citationURL, _ := stringAt(entry, 0)
			if citationURL == "" {
				continue
			}
			title, _ := stringAt(entry, 1)
			favicon, _ := stringAt(entry, 2)
			snippet, _ := stringAt(entry, 3)
			publisher, _ := stringAt(entry, 6)
			result = append(result, Citation{
				ID: len(result) + 1, SourceID: sourceID, Claim: claim, Title: title,
				URL: citationURL, Favicon: favicon, Snippet: snippet, Publisher: publisher, Start: start, End: end,
			})
		}
	}
	return result
}

func richContentField(candidate []any, index int) (any, bool) {
	rich, ok := valueAt(candidate, 12)
	if !ok {
		return nil, false
	}
	return jspbField(rich, index)
}

func jspbField(container any, index int) (any, bool) {
	values, ok := container.([]any)
	if !ok || len(values) == 0 {
		return nil, false
	}
	if index >= 0 && index < len(values) && hasJSPBValue(values[index]) {
		if _, sparse := values[index].(map[string]any); !sparse {
			return values[index], true
		}
	}
	bundle, ok := values[len(values)-1].(map[string]any)
	if !ok {
		return nil, false
	}
	value, ok := bundle[strconv.Itoa(index+1)]
	return value, ok && hasJSPBValue(value)
}

func jspbString(container []any, index int) (string, bool) {
	value, ok := jspbField(container, index)
	if !ok {
		return "", false
	}
	result, ok := value.(string)
	return result, ok
}

func hasJSPBValue(value any) bool {
	switch typed := value.(type) {
	case nil:
		return false
	case []any:
		return len(typed) > 0
	case map[string]any:
		return len(typed) > 0
	default:
		return true
	}
}

// stripContentCards removes card placeholder links listed in rich content slot 28 and any trailing newline, where the web UI renders weather and similar cards.
func stripContentCards(candidate []any, raw string) string {
	cards, _ := richContentField(candidate, 27)
	first, _ := valueAt(cards, 0)
	list, _ := first.([]any)
	var pairs []string
	for _, card := range list {
		if placeholder, _ := stringAt(card, 0, 0); placeholder != "" {
			pairs = append(pairs, placeholder+"\n", "", placeholder, "")
		}
	}
	if len(pairs) == 0 {
		return raw
	}
	return strings.NewReplacer(pairs...).Replace(raw)
}

// imageTagPattern matches web image search result tags in body text.
var imageTagPattern = regexp.MustCompile(`<Image\s[^>]*/>`)

// imageAttributePattern matches a single attribute inside an image tag.
var imageAttributePattern = regexp.MustCompile(`(\w+)="([^"]*)"`)

// expandImageResults replaces image carousel tags with web images from rich content slot 2, formatting each as a Markdown image linked to its source page.
func expandImageResults(candidate []any, raw string) string {
	if !strings.Contains(raw, "<Image") {
		return raw
	}
	list, _ := richContentField(candidate, 1)
	items, _ := list.([]any)
	images := make(map[string][2]string)
	for _, item := range items {
		tag, _ := stringAt(item, 7, 0)
		image, _ := stringAt(item, 0, 0, 0)
		page, _ := stringAt(item, 1, 0, 0)
		if id, ok := strings.CutPrefix(tag, "http://googleusercontent.com/"); ok && image != "" {
			images[id] = [2]string{image, page}
		}
	}
	if len(images) == 0 {
		return raw
	}
	raw = strings.NewReplacer("<Carousel>\n", "", "</Carousel>\n", "", "<Carousel>", "", "</Carousel>", "").Replace(raw)
	return imageTagPattern.ReplaceAllStringFunc(raw, func(tag string) string {
		attributes := make(map[string]string)
		for _, match := range imageAttributePattern.FindAllStringSubmatch(tag, -1) {
			attributes[match[1]] = match[2]
		}
		image, ok := images[attributes["src"]]
		if !ok {
			return ""
		}
		caption := attributes["caption"]
		if caption == "" {
			caption = attributes["alt"]
		}
		return fmt.Sprintf("[![%s](%s)](%s)", caption, image[0], image[1])
	})
}

// followUpPattern matches FollowUp, Elicitation, and ElicitationsGroup tags rendered as follow-up buttons on the web UI.
var followUpPattern = regexp.MustCompile(`(?s)<(?:FollowUp|Elicitation)\s[^>]*/>\n?|<ElicitationsGroup[\s>].*?</ElicitationsGroup>\n?`)

// prohibitToolOpenPattern matches opening tags injected upstream to suppress tool calls.
var prohibitToolOpenPattern = regexp.MustCompile(`(?i)<prohibit_tool_calling>`)

// prohibitToolClosePattern matches closing tags injected upstream to suppress tool calls.
var prohibitToolClosePattern = regexp.MustCompile(`(?i)</prohibit_tool_calling>`)

const prohibitToolOpenTag = "<prohibit_tool_calling>"

// inRanges reports whether byte offset pos falls within any ordered [start, end) span.
func inRanges(spans [][2]int, pos int) bool {
	for _, span := range spans {
		if pos >= span[0] && pos < span[1] {
			return true
		}
	}
	return false
}

// stripProhibitToolCalling removes paired <prohibit_tool_calling> blocks and orphan closing tags outside code spans using original byte offsets.
func stripProhibitToolCalling(raw string) string {
	if !prohibitToolOpenPattern.MatchString(raw) && !prohibitToolClosePattern.MatchString(raw) {
		return raw
	}
	spans := proseRanges(raw)
	opens := prohibitToolOpenPattern.FindAllStringIndex(raw, -1)
	closes := prohibitToolClosePattern.FindAllStringIndex(raw, -1)
	var result strings.Builder
	cursor := 0
	oi, ci := 0, 0
	for oi < len(opens) || ci < len(closes) {
		for oi < len(opens) && (!inRanges(spans, opens[oi][0]) || opens[oi][0] < cursor) {
			oi++
		}
		for ci < len(closes) && (!inRanges(spans, closes[ci][0]) || closes[ci][0] < cursor) {
			ci++
		}
		if oi < len(opens) && (ci >= len(closes) || opens[oi][0] < closes[ci][0]) {
			openStart, openEnd := opens[oi][0], opens[oi][1]
			oi++
			for ci < len(closes) && (!inRanges(spans, closes[ci][0]) || closes[ci][0] < openEnd) {
				ci++
			}
			if ci < len(closes) {
				result.WriteString(raw[cursor:openStart])
				cursor = closes[ci][1]
				ci++
				continue
			}
			break
		}
		if ci < len(closes) {
			result.WriteString(raw[cursor:closes[ci][0]])
			cursor = closes[ci][1]
			ci++
		}
	}
	if cursor == 0 {
		return raw
	}
	result.WriteString(raw[cursor:])
	return result.String()
}

// unclosedProhibitStart returns the start offset of the first unclosed <prohibit_tool_calling> tag outside code, or len(text).
func unclosedProhibitStart(text string) int {
	if !prohibitToolOpenPattern.MatchString(text) {
		return len(text)
	}
	spans := proseRanges(text)
	for _, loc := range prohibitToolOpenPattern.FindAllStringIndex(text, -1) {
		if inRanges(spans, loc[0]) {
			return loc[0]
		}
	}
	return len(text)
}

// pendingProhibitStart returns the start offset of an unclosed <prohibit_tool_calling> block or trailing opening-tag prefix outside code, or len(text).
func pendingProhibitStart(text string) int {
	pos := unclosedProhibitStart(text)
	spans := proseRanges(text)
	for _, span := range spans {
		if span[1] != len(text) {
			continue
		}
		prose := text[span[0]:]
		if start := strings.LastIndexByte(prose, '<'); start >= 0 {
			tail := prose[start:]
			if len(tail) < len(prohibitToolOpenTag) && strings.EqualFold(tail, prohibitToolOpenTag[:len(tail)]) && span[0]+start < pos {
				pos = span[0] + start
			}
		}
	}
	return pos
}

// followUpStartPattern matches the start of a follow-up tag.
var followUpStartPattern = regexp.MustCompile(`<(?:FollowUp|Elicitation)\s|<ElicitationsGroup[\s>]`)

// followUpTags lists follow-up tag prefixes; a trailing fragment matching a prefix may be the start of a tag.
var followUpTags = []string{"<FollowUp ", "<Elicitation ", "<ElicitationsGroup "}

// stripFollowUps removes follow-up tags outside code, truncating incomplete tags from their start and trimming any trailing prefix of a tag start.
func stripFollowUps(raw string) string {
	if !strings.Contains(raw, "<FollowUp") && !strings.Contains(raw, "<Elicitation") {
		last := strings.LastIndexByte(raw, '<')
		if last < 0 || !slices.ContainsFunc(followUpTags, func(tag string) bool { return strings.HasPrefix(tag, raw[last:]) }) {
			return raw
		}
	}
	raw = outsideCode(raw, func(prose string) string { return followUpPattern.ReplaceAllString(prose, "") })
	for _, span := range proseRanges(raw) {
		prose := raw[span[0]:span[1]]
		if location := followUpStartPattern.FindStringIndex(prose); location != nil {
			return raw[:span[0]+location[0]]
		}
		if start := strings.LastIndexByte(prose, '<'); start >= 0 && span[1] == len(raw) {
			for _, tag := range followUpTags {
				if strings.HasPrefix(tag, prose[start:]) {
					return raw[:span[0]+start]
				}
			}
		}
	}
	return raw
}

// documentChipPattern matches Canvas document placeholder links in body text.
var documentChipPattern = regexp.MustCompile(`http://googleusercontent\.com/immersive_entry_chip/\d+`)

// researchPlanPattern matches Deep Research plan card placeholder links in body text.
var researchPlanPattern = regexp.MustCompile(`http://googleusercontent\.com/deep_research_confirmation_content/\d+`)

// chameleonMarker is the opening line of hidden Bento card code blocks at the start of the body.
const chameleonMarker = "```json?chameleon"

// stripChameleon strips a leading chameleon card code block; returns empty text while the body could still be the opening or an unclosed chameleon block.
func stripChameleon(raw string) string {
	if strings.HasPrefix(chameleonMarker, raw) {
		return ""
	}
	if !strings.HasPrefix(raw, chameleonMarker) {
		return raw
	}
	end := strings.Index(raw[len(chameleonMarker):], "\n```")
	if end < 0 {
		return ""
	}
	return strings.TrimLeft(raw[len(chameleonMarker)+end+len("\n```"):], " \r\n")
}

// citationMarkerBase is the starting code point (Supplementary Private Use Area) for inline citation marker placeholders.
const citationMarkerBase = 0xF0000

// citationTable maps an inline citation marker in text to its web sources.
type citationTable struct {
	marker  string
	sources []Citation
}

// citationTables returns inline citation markers from rich content and Deep Research document slot 44, which the web UI renders as source chips; sources pointing to uploaded files have no web URL, so only the marker is stripped.
func citationTables(candidate []any) []citationTable {
	var fields []any
	if field, ok := richContentField(candidate, 43); ok {
		fields = append(fields, field)
	}
	documents, _ := arrayAt(candidate, 30)
	for _, document := range documents {
		if rich, ok := valueAt(document, 5); ok {
			if field, ok := jspbField(rich, 43); ok {
				fields = append(fields, field)
			}
		}
	}
	var tables []citationTable
	for _, field := range fields {
		entries, _ := field.([]any)
		for _, entry := range entries {
			marker, _ := stringAt(entry, 0, 0)
			if marker == "" {
				continue
			}
			table := citationTable{marker: marker}
			sourcesValue, _ := valueAt(entry, 1)
			sources, _ := sourcesValue.([]any)
			for _, source := range sources {
				citationURL, _ := stringAt(source, 3, 0, 1)
				if citationURL == "" {
					continue
				}
				favicon, _ := stringAt(source, 3, 0, 0)
				title, _ := stringAt(source, 3, 0, 2)
				table.sources = append(table.sources, Citation{Title: title, URL: citationURL, Favicon: favicon})
			}
			tables = append(tables, table)
		}
	}
	return tables
}

// markCitations replaces markers listed in tables with placeholders whose code point minus citationMarkerBase is the index into tables.
func markCitations(raw string, tables []citationTable) string {
	if len(tables) == 0 {
		return raw
	}
	pairs := make([]string, 0, len(tables)*2)
	for index, table := range tables {
		pairs = append(pairs, table.marker, string(rune(citationMarkerBase+index)))
	}
	return strings.NewReplacer(pairs...).Replace(raw)
}

// takeCitations strips citation placeholders from text and returns clean text plus web sources; each citation span covers from the start of the marker's paragraph or first non-punctuation/space after the previous marker up to the marker position.
func takeCitations(text string, tables []citationTable) (string, []Citation) {
	if len(tables) == 0 {
		return text, nil
	}
	runes := make([]rune, 0, len(text))
	var citations []Citation
	start := 0
	for _, value := range text {
		index := int(value) - citationMarkerBase
		if index < 0 || index >= len(tables) {
			runes = append(runes, value)
			if value == '\n' {
				start = len(runes)
			}
			continue
		}
		for start < len(runes) && (unicode.IsSpace(runes[start]) || unicode.IsPunct(runes[start])) {
			start++
		}
		for _, source := range tables[index].sources {
			source.Start, source.End = start, len(runes)
			citations = append(citations, source)
		}
		start = len(runes)
	}
	return string(runes), citations
}

// expandDocuments replaces Deep Research plan placeholder links with plan title and steps; after completion, replaces document placeholder links with content from candidate[30] (leaving links without content unchanged), and truncates before the first document placeholder until complete.
func expandDocuments(candidate []any, raw string) string {
	if strings.Contains(raw, "googleusercontent.com/deep_research_confirmation_content/") {
		if plan, ok := richContentField(candidate, 55); ok {
			raw = researchPlanPattern.ReplaceAllStringFunc(raw, func(string) string {
				title, _ := stringAt(plan, 0)
				lines := []string{title}
				steps, _ := valueAt(plan, 1)
				stepValues, _ := steps.([]any)
				for _, step := range stepValues {
					label, _ := stringAt(step, 1)
					detail, _ := stringAt(step, 2)
					lines = append(lines, strings.TrimSpace(label+"\n"+detail))
				}
				return strings.Join(lines, "\n\n")
			})
		}
	}
	if !strings.Contains(raw, "googleusercontent.com/immersive_entry_chip/") {
		return raw
	}
	chips := documentChipPattern.FindAllStringIndex(raw, -1)
	if len(chips) == 0 {
		return raw
	}
	if phase, _ := intAt(candidate, 8, 0); Phase(phase) != PhaseComplete {
		return raw[:chips[0][0]]
	}
	documentIDs := make(map[string]string)
	if links, ok := richContentField(candidate, 56); ok {
		entries, _ := links.([]any)
		for _, entry := range entries {
			chip, _ := stringAt(entry, 0, 0)
			documentID, _ := stringAt(entry, 1)
			documentIDs[chip] = documentID
		}
	}
	contents := make(map[string]string)
	documents, _ := arrayAt(candidate, 30)
	for _, document := range documents {
		documentID, _ := stringAt(document, 0)
		content, _ := stringAt(document, 4)
		contents[documentID] = content
	}
	return documentChipPattern.ReplaceAllStringFunc(raw, func(chip string) string {
		if content := contents[documentIDs[chip]]; content != "" {
			return content
		}
		return chip
	})
}

// autolinkPattern matches Markdown links [label](target) allowing one level of balanced parentheses in target.
var autolinkPattern = regexp.MustCompile(`\[([^\[\]\s]+)\]\(((?:[^()\s]|\([^()\s]*\))+)\)`)

// pendingLinkPattern matches an incomplete Markdown link at the end of body text.
var pendingLinkPattern = regexp.MustCompile(`\[[^\[\]\s]*(?:\](?:\((?:[^()\s]|\([^()\s]*\)?)*)?)?$`)

// restoreAutolinks restores auto-linked URLs ([url](url), [host/path](https://host/path), [email](mailto:email)) outside fenced code blocks back to plain text (including inside inline code, which the web frontend also autolinks), while leaving Markdown images ![alt](url) intact.
func restoreAutolinks(text string) string {
	if !strings.Contains(text, "](") {
		return text
	}
	return transformRanges(text, markdownRanges(text, false), func(prose string) string {
		var result strings.Builder
		cursor := 0
		for _, match := range autolinkPattern.FindAllStringSubmatchIndex(prose, -1) {
			label, target := prose[match[2]:match[3]], prose[match[4]:match[5]]
			if match[0] > 0 && prose[match[0]-1] == '!' || !autolinked(label, target) {
				continue
			}
			result.WriteString(prose[cursor:match[0]])
			result.WriteString(label)
			cursor = match[1]
		}
		result.WriteString(prose[cursor:])
		return result.String()
	})
}

// autolinked reports whether a link is a web-frontend autolink of a plain address: label matches target or target without scheme, treating \/ as / and ignoring trailing /.
func autolinked(label, target string) bool {
	normal := func(value string) string { return strings.TrimSuffix(strings.ReplaceAll(value, `\/`, "/"), "/") }
	for _, scheme := range []string{"https://", "http://", "mailto:"} {
		if address, ok := strings.CutPrefix(target, scheme); ok && (normal(label) == normal(target) || normal(label) == normal(address)) {
			return true
		}
	}
	return false
}

// officialMarkerPattern matches hidden Gemini Web rendering markers not consumed by the citation table ([cite_start], [cite: N], and <StyleElicitation />).
var officialMarkerPattern = regexp.MustCompile(`\[cite_start\]|\[cite:\s*\d+(?:\s*,\s*\d+)*\]|(?:\r?\n[ \t]*)?<StyleElicitation\s*/>`)

var (
	pendingCitePattern    = regexp.MustCompile(`\[cite:\s*(?:\d+(?:\s*,\s*\d*)*)?$`)
	pendingMarkerPrefixes = []string{"[cite_start]", "[cite:", "<StyleElicitation />", "<StyleElicitation/>"}
)

// pendingMarkerOffset returns the start offset of an incomplete trailing official rendering marker in seg, or len(seg) if none.
func pendingMarkerOffset(seg string) int {
	pos := len(seg)
	if loc := pendingCitePattern.FindStringIndex(seg); loc != nil && loc[0] < pos {
		pos = loc[0]
	}
	for _, marker := range pendingMarkerPrefixes {
		for size := min(len(seg), len(marker)-1); size >= 2; size-- {
			if strings.HasSuffix(seg, marker[:size]) {
				if idx := len(seg) - size; idx < pos {
					pos = idx
				}
				break
			}
		}
	}
	return pos
}

// stripOfficialMarkers removes unmapped official rendering markers outside code blocks, blockquotes, and quotes while preserving code, quoted text, and tool arguments.
func stripOfficialMarkers(text string) string {
	if !strings.Contains(text, "[cite") && !strings.Contains(text, "<StyleElicitation") {
		return text
	}
	return outsideCode(text, func(prose string) string {
		var result strings.Builder
		for start := 0; start < len(prose); {
			end := strings.IndexByte(prose[start:], '\n')
			next := len(prose)
			if end >= 0 {
				end += start
				next = end + 1
			} else {
				end = len(prose)
			}
			line := prose[start:end]
			if strings.HasPrefix(strings.TrimLeft(line, " \t"), ">") {
				result.WriteString(prose[start:next])
				start = next
				continue
			}
			cleaned := stripUnquotedMarkers(line)
			if strings.TrimSpace(cleaned) == "" && strings.Contains(line, "<StyleElicitation") {
				if next == len(prose) {
					trimmed := strings.TrimRight(result.String(), "\r\n")
					result.Reset()
					result.WriteString(trimmed)
					break
				}
				start = next
				continue
			}
			result.WriteString(cleaned)
			if next > end {
				result.WriteByte('\n')
			}
			start = next
		}
		return result.String()
	})
}

// unquotedSpans returns byte intervals in a single line outside quotes ("...", “...”, 「...」, 『...』, and standalone '...').
func unquotedSpans(line string) [][2]int {
	var spans [][2]int
	open := 0
	var quote rune
	var prev rune
	escaped := false
	for index, ch := range line {
		if quote != 0 {
			if quote == '"' && escaped {
				escaped = false
				prev = ch
				continue
			}
			if quote == '"' && ch == '\\' {
				escaped = true
				prev = ch
				continue
			}
			if ch == quote {
				quote = 0
				open = index + utf8.RuneLen(ch)
			}
			prev = ch
			continue
		}
		var closer rune
		switch ch {
		case '"':
			if !unicode.IsDigit(prev) && !unicode.IsLetter(prev) {
				closer = '"'
			}
		case '“':
			closer = '”'
		case '「':
			closer = '」'
		case '『':
			closer = '』'
		case '\'':
			if prev == 0 || unicode.IsSpace(prev) || strings.ContainsRune("([{:,-=", prev) {
				if rest := line[index+1:]; strings.IndexByte(rest, '\'') >= 0 {
					closer = '\''
				}
			}
		}
		if closer != 0 {
			if index > open {
				spans = append(spans, [2]int{open, index})
			}
			quote = closer
			escaped = false
		}
		prev = ch
	}
	if quote == 0 && open < len(line) {
		spans = append(spans, [2]int{open, len(line)})
	}
	return spans
}

// stripUnquotedMarkers strips official rendering markers outside quotes in a single line.
func stripUnquotedMarkers(line string) string {
	if !strings.Contains(line, "[cite") && !strings.Contains(line, "<StyleElicitation") {
		return line
	}
	return transformRanges(line, unquotedSpans(line), func(seg string) string {
		return officialMarkerPattern.ReplaceAllString(seg, "")
	})
}

// pendingTailStart returns the start index of an incomplete trailing Markdown link, official rendering marker, or prohibit-tool block prefix outside code blocks, or len(text) if none.
func pendingTailStart(text string) int {
	pos := pendingLinkStart(text)
	if marker := pendingMarkerStart(text); marker < pos {
		pos = marker
	}
	if prohibit := pendingProhibitStart(text); prohibit < pos {
		pos = prohibit
	}
	return pos
}

// pendingMarkerStart returns the start index of an incomplete trailing [cite_start], [cite: N], or <StyleElicitation /> outside code blocks and quotes.
func pendingMarkerStart(text string) int {
	for _, span := range proseRanges(text) {
		if span[1] != len(text) {
			continue
		}
		seg := text[span[0]:]
		lineOffset := strings.LastIndexByte(seg, '\n') + 1
		line := seg[lineOffset:]
		if strings.HasPrefix(strings.TrimLeft(line, " \t"), ">") {
			return len(text)
		}
		for _, u := range unquotedSpans(line) {
			if u[1] != len(line) {
				continue
			}
			if offset := pendingMarkerOffset(line[u[0]:]); offset < len(line[u[0]:]) {
				pos := span[0] + lineOffset + u[0] + offset
				if strings.HasPrefix(text[pos:], "<S") {
					for pos > span[0] && (text[pos-1] == '\n' || text[pos-1] == '\r') {
						pos--
					}
				}
				return pos
			}
		}
	}
	return len(text)
}

// pendingLinkStart returns the start index of an incomplete trailing Markdown link outside code blocks (which may collapse back to plain text once complete), or len(text) if none.
func pendingLinkStart(text string) int {
	tail := strings.LastIndexAny(text, " \t\n\f\r") + 1
	if strings.IndexByte(text[tail:], '[') < 0 {
		return len(text)
	}
	for _, span := range markdownRanges(text, false) {
		if span[1] != len(text) {
			continue
		}
		start := max(span[0], tail)
		if location := pendingLinkPattern.FindStringIndex(text[start:]); location != nil {
			return start + location[0]
		}
	}
	return len(text)
}

// outsideCode applies transform to each prose segment outside code, leaving code intact.
func outsideCode(text string, transform func(string) string) string {
	return transformRanges(text, proseRanges(text), transform)
}

// transformRanges applies transform to each text span in spans, leaving all other content intact.
func transformRanges(text string, spans [][2]int, transform func(string) string) string {
	var result strings.Builder
	cursor := 0
	for _, span := range spans {
		result.WriteString(text[cursor:span[0]])
		result.WriteString(transform(text[span[0]:span[1]]))
		cursor = span[1]
	}
	result.WriteString(text[cursor:])
	return result.String()
}

// proseRanges returns byte ranges outside fenced code blocks and inline code in Markdown text; unclosed fences extend to the end of text and unclosed inline code extends to the end of the paragraph.
func proseRanges(text string) [][2]int {
	return markdownRanges(text, true)
}

// markdownRanges returns byte ranges outside fenced code blocks, also excluding inline code when inline is true; when inline is false, any fence line inside a fence closes the block per the web frontend's behavior.
func markdownRanges(text string, inline bool) [][2]int {
	var ranges [][2]int
	prose, fence, ticks := 0, "", 0
	for start := 0; start < len(text); {
		end := strings.IndexByte(text[start:], '\n')
		if end < 0 {
			end = len(text)
		} else {
			end += start
		}
		line := text[start:end]
		switch {
		case fence != "":
			if closesFence(line, fence) || !inline && fenceOpening(line) != "" {
				fence, prose = "", end
			}
		case fenceOpening(line) != "":
			if ticks == 0 {
				ranges = append(ranges, [2]int{prose, start})
			}
			fence, ticks = fenceOpening(line), 0
		case strings.TrimSpace(line) == "":
			if ticks > 0 {
				ticks, prose = 0, start
			}
		case inline:
			for index := 0; index < len(line); {
				if line[index] != '`' {
					index++
					continue
				}
				run := index
				for index < len(line) && line[index] == '`' {
					index++
				}
				if ticks == 0 {
					ranges = append(ranges, [2]int{prose, start + run})
					ticks = index - run
				} else if ticks == index-run {
					ticks, prose = 0, start+index
				}
			}
		}
		start = end + 1
	}
	if fence == "" && ticks == 0 {
		ranges = append(ranges, [2]int{prose, len(text)})
	}
	return ranges
}

// fenceOpening returns the fence marker if line opens a fenced code block, or empty otherwise.
func fenceOpening(line string) string {
	trimmed := strings.TrimLeft(line, " \t")
	if trimmed == "" || trimmed[0] != '`' && trimmed[0] != '~' {
		return ""
	}
	marker := trimmed[:len(trimmed)-len(strings.TrimLeft(trimmed, trimmed[:1]))]
	if len(marker) < 3 || marker[0] == '`' && strings.Contains(trimmed[len(marker):], "`") {
		return ""
	}
	return marker
}

// closesFence reports whether line closes a fenced code block opened with fence.
func closesFence(line string, fence string) bool {
	trimmed := strings.TrimLeft(line, " \t")
	rest := strings.TrimLeft(trimmed, fence[:1])
	return len(trimmed)-len(rest) >= len(fence) && strings.TrimSpace(rest) == ""
}

// InFencedCode reports whether byte position lies inside a Markdown fenced code block (unclosed fences extend to end of text).
func InFencedCode(text string, position int) bool {
	if position < 0 {
		return false
	}
	if position > len(text) {
		position = len(text)
	}
	fence := ""
	for start := 0; start <= position; {
		end := strings.IndexByte(text[start:], '\n')
		if end < 0 {
			end = len(text)
		} else {
			end += start
		}
		line := text[start:end]
		if fence == "" {
			fence = fenceOpening(line)
		} else if closesFence(line, fence) {
			fence = ""
		}
		start = end + 1
	}
	return fence != ""
}

// mediaPlaceholderOffset returns the rune offset in visible output text of the media placeholder URL or generated image tag pointing to it, or -1 if neither is present.
func mediaPlaceholderOffset(candidate []any, placeholder string) int {
	if placeholder == "" {
		return -1
	}
	raw, _ := stringAt(candidate, 1, 0)
	index := strings.Index(raw, placeholder)
	if index < 0 {
		source := strings.TrimPrefix(placeholder, "http://googleusercontent.com/")
		for _, match := range generatedImageTagPattern.FindAllStringSubmatchIndex(raw, -1) {
			if raw[match[2]:match[3]] == source {
				index = match[0]
				break
			}
		}
	}
	if index < 0 {
		return -1
	}
	prefix, _, _ := visibleContent(candidate, raw[:index])
	return utf8.RuneCountInString(prefix)
}

func diffSnapshot(kind EventKind, candidate int, previous, current string) (Event, bool) {
	if previous == current {
		return Event{}, false
	}
	prefix := commonPrefix(previous, current)
	operation := SnapshotReplace
	if prefix == len(previous) {
		operation = SnapshotAppend
	} else if prefix == len(current) {
		operation = SnapshotTruncate
	}
	return Event{
		Kind:         kind,
		Candidate:    candidate,
		Operation:    operation,
		Delta:        current[prefix:],
		Snapshot:     current,
		PrefixLength: utf8.RuneCountInString(current[:prefix]),
	}, true
}

// commonPrefix returns the byte length of the common prefix of left and right, aligned to a UTF-8 rune boundary.
func commonPrefix(left, right string) int {
	prefix := 0
	for prefix < len(left) && prefix < len(right) && left[prefix] == right[prefix] {
		prefix++
	}
	for prefix > 0 && (prefix < len(left) && !utf8.RuneStart(left[prefix]) || prefix < len(right) && !utf8.RuneStart(right[prefix])) {
		prefix--
	}
	return prefix
}

func scanProtocolRecords(reader io.Reader, handle func([]any) error) error {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), maxProtocolFrameSize)
	var pending []byte
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(pending) == 0 {
			line = bytes.TrimSpace(bytes.TrimPrefix(line, []byte(")]}'")))
			if len(line) == 0 {
				continue
			}
			if len(line) <= 20 {
				if _, err := strconv.ParseUint(string(line), 10, 64); err == nil {
					continue
				}
			}
		}
		if len(pending) > 0 {
			pending = append(pending, line...)
			line = pending
		}
		var frame []any
		if err := json.Unmarshal(line, &frame); err != nil {
			var syntax *json.SyntaxError
			if errors.As(err, &syntax) && syntax.Error() == "unexpected end of JSON input" {
				if len(pending) == 0 {
					pending = append(pending, line...)
				}
				continue
			}
			return fmt.Errorf("failed to parse upstream response: %w", err)
		}
		pending = nil
		for _, rawRecord := range frame {
			record, ok := rawRecord.([]any)
			if ok {
				if err := handle(record); err != nil {
					return err
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return transportProtocolError("receiving response", err)
	}
	return nil
}

func isCandidate(candidate []any) bool {
	rcid, ok := stringAt(candidate, 0)
	if !ok || !strings.HasPrefix(rcid, "rc_") {
		return false
	}
	_, hasPhase := intAt(candidate, 8, 0)
	return hasPhase
}

var snapshotReplacer = strings.NewReplacer(`\<`, `<`, `\>`, `>`, `\_`, `_`, `\[`, `[`, `\]`, `]`)

// normalizeSnapshot removes Markdown escapes in prose outside code.
func normalizeSnapshot(value string) string {
	if !strings.Contains(value, `\`) {
		return value
	}
	return outsideCode(value, snapshotReplacer.Replace)
}

var thoughtBlankLinePattern = regexp.MustCompile(`\r?\n[ \t]*\r?\n+`)

// dedupeThoughtSnapshot removes repeated paragraphs appended in Gemini Web -task thought snapshots while preserving first-seen order.
func dedupeThoughtSnapshot(value string) string {
	if value == "" {
		return ""
	}
	trailingBlank := thoughtBlankLinePattern.FindStringIndex(value) != nil &&
		strings.HasSuffix(value, "\n\n") || strings.HasSuffix(value, "\r\n\r\n")
	rawParts := thoughtBlankLinePattern.Split(value, -1)
	parts := make([]string, 0, len(rawParts))
	for _, part := range rawParts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			parts = append(parts, trimmed)
		}
	}
	if len(parts) == 0 {
		return ""
	}
	seen := make(map[string]struct{}, len(parts))
	kept := make([]string, 0, len(parts))
	for i, part := range parts {
		if _, dup := seen[part]; dup {
			continue
		}
		// Hold a trailing paragraph not yet terminated by a blank line if it is a prefix of an already-seen paragraph, preserving monotonic prefixes across duplicated chunks.
		if i == len(parts)-1 && !trailingBlank && hasSeenPrefix(kept, part) {
			continue
		}
		seen[part] = struct{}{}
		kept = append(kept, part)
	}
	return strings.Join(kept, "\n\n")
}

func hasSeenPrefix(kept []string, candidate string) bool {
	for _, prev := range kept {
		if strings.HasPrefix(prev, candidate) {
			return true
		}
	}
	return false
}
