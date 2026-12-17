package gemini

// EventKind represents the normalized protocol event type.
type EventKind string

const (
	EventSession       EventKind = "session"
	EventText          EventKind = "text"
	EventThought       EventKind = "thought"
	EventCode          EventKind = "code"
	EventCitations     EventKind = "citations"
	EventMedia         EventKind = "media"
	EventImageProgress EventKind = "image_progress"
	EventMetadata      EventKind = "metadata"
	EventError         EventKind = "error"
	EventDone          EventKind = "done"
)

// SnapshotOperation describes how a cumulative snapshot changed relative to the previous version.
type SnapshotOperation string

const (
	SnapshotAppend   SnapshotOperation = "append"
	SnapshotReplace  SnapshotOperation = "replace"
	SnapshotTruncate SnapshotOperation = "truncate"
)

// Phase represents the candidate generation phase.
type Phase int

const (
	PhaseUnknown      Phase = 0
	PhaseGenerating   Phase = 1
	PhaseComplete     Phase = 2
	PhaseToolComplete Phase = 4
)

// FinishReason represents the normalized finish reason.
type FinishReason string

const (
	FinishStop  FinishReason = "stop"
	FinishError FinishReason = "error"
)

// Usage holds token usage reported by upstream.
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	ThoughtTokens    int
	TotalTokens      int
}

// OutputTokens returns output token count including visible thoughts.
func (u Usage) OutputTokens() int {
	return u.CompletionTokens + u.ThoughtTokens
}

// EventMetadataData holds additional metadata returned by the web protocol.
type EventMetadataData struct {
	Title        string
	ControlToken string
	ModelHash    string
	ModelName    string
	// LimitNotice is the quota notice returned by upstream alongside a downgraded reply after quota exhaustion.
	LimitNotice string
	// FailureReply indicates that upstream flagged this reply as a fixed failure response.
	FailureReply bool
}

// CodeEventType represents a built-in Gemini Web code execution event type.
type CodeEventType string

const (
	CodeReference CodeEventType = "code_reference"
	CodeStdout    CodeEventType = "code_stdout"
	CodeStderr    CodeEventType = "code_stderr"
)

// CodeExecutionEvent represents code executed by Google and its result.
type CodeExecutionEvent struct {
	Index    int
	Type     CodeEventType
	Language string
	Offset   int
	Complete bool
}

// Citation represents the web source corresponding to an inline citation marker in the response body.
type Citation struct {
	ID        int    `json:"id"`
	SourceID  string `json:"source_id,omitempty"`
	Claim     string `json:"claim,omitempty"`
	Title     string `json:"title,omitempty"`
	URL       string `json:"url"`
	Favicon   string `json:"favicon,omitempty"`
	Snippet   string `json:"snippet,omitempty"`
	Publisher string `json:"publisher,omitempty"`
	Start     int    `json:"start"`
	End       int    `json:"end"`
}

// ProtocolError represents an HTTP or in-frame protocol error.
type ProtocolError struct {
	HTTPStatus int
	Code       int
	Message    string
	Retryable  bool
	Cause      error
}

// Error returns a description suitable for logging and public error mapping.
func (e *ProtocolError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Code != 0 {
		return "gemini protocol error"
	}
	return "gemini upstream error"
}

// Unwrap returns the underlying cause error.
func (e *ProtocolError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Event represents an upstream event shared across all public adapters.
type Event struct {
	Kind         EventKind
	Candidate    int
	Operation    SnapshotOperation
	Delta        string
	Snapshot     string
	PrefixLength int
	Phase        Phase
	Session      ConversationSnapshot
	Code         *CodeExecutionEvent
	Citations    []Citation
	Media        *Media
	Metadata     *EventMetadataData
	Usage        *Usage
	FinishReason FinishReason
	Err          *ProtocolError
}
