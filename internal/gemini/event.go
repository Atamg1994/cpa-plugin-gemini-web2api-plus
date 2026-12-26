package gemini

import "errors"

// EventKind identifies the normalized protocol event type.
type EventKind string

const (
	EventSession       EventKind = "session"
	EventText          EventKind = "text"
	EventThought       EventKind = "thought"
	EventCode          EventKind = "code"
	EventCitations     EventKind = "citations"
	EventMedia         EventKind = "media"
	EventImageProgress EventKind = "image_progress"
	EventMCPTool       EventKind = "mcp_tool"
	EventMetadata      EventKind = "metadata"
	EventError         EventKind = "error"
	EventDone          EventKind = "done"
)

// SnapshotOperation indicates how a cumulative snapshot changed relative to the previous version.
type SnapshotOperation string

const (
	SnapshotAppend   SnapshotOperation = "append"
	SnapshotReplace  SnapshotOperation = "replace"
	SnapshotTruncate SnapshotOperation = "truncate"
)

// Phase indicates the candidate generation phase.
type Phase int

const (
	PhaseUnknown      Phase = 0
	PhaseGenerating   Phase = 1
	PhaseComplete     Phase = 2
	PhaseToolComplete Phase = 4
)

// FinishReason indicates the normalized completion reason.
type FinishReason string

const (
	FinishStop  FinishReason = "stop"
	FinishError FinishReason = "error"
)

// Usage holds the token counts reported by upstream.
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	ThoughtTokens    int
	TotalTokens      int
}

// OutputTokens returns the total output tokens including visible thoughts.
func (u Usage) OutputTokens() int {
	return u.CompletionTokens + u.ThoughtTokens
}

// MCPToolCall records a completed tool invocation executed through a Gemini Custom MCP connector.
type MCPToolCall struct {
	ID          string `json:"id"`
	ServerLabel string `json:"server_label"`
	Name        string `json:"name"`
	Arguments   string `json:"arguments"`
	Output      string `json:"output"`
	IsError     bool   `json:"is_error,omitempty"`
	DurationMS  int64  `json:"duration_ms,omitempty"`
}

// EventMetadataData holds auxiliary metadata returned by the web protocol.
type EventMetadataData struct {
	Title        string
	ControlToken string
	ModelHash    string
	ModelName    string
	// LimitNotice is the quota notice emitted alongside a downgraded reply after reaching a usage limit.
	LimitNotice string
	// FailureReply indicates upstream flagged this reply as a canned failure response.
	FailureReply bool
}

// CodeEventType identifies the Gemini Web built-in code execution event type.
type CodeEventType string

const (
	CodeReference CodeEventType = "code_reference"
	CodeStdout    CodeEventType = "code_stdout"
	CodeStderr    CodeEventType = "code_stderr"
)

// CodeExecutionEvent represents Google-executed code and its output.
type CodeExecutionEvent struct {
	Index    int
	Type     CodeEventType
	Language string
	Offset   int
	Complete bool
}

// Citation represents a web source linked to a citation marker in the response body.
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
	// FailureSource records how a canned failure reply was matched (e.g. stream:flag, stream:text, stream:flag+text, report:text).
	FailureSource string
}

// FailureOrigin returns the failure match source for logging and request ledger accounting.
func (e *ProtocolError) FailureOrigin() string {
	return e.FailureSource
}

// FailureSource returns the canned failure match source carried by err, or empty if none.
func FailureSource(err error) string {
	var protocolErr *ProtocolError
	if errors.As(err, &protocolErr) {
		return protocolErr.FailureSource
	}
	return ""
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
