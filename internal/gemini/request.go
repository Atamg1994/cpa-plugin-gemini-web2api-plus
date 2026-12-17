package gemini

// FileData represents an attachment included in a generate request.
type FileData struct {
	// Data holds the raw file bytes to upload before generation.
	Data []byte
	// URL is the file path returned by the upload service.
	URL      string
	FileName string
	MimeType string
	// FileID is the file ID returned by ProcessFile, registered before generation.
	FileID string
}

// ThinkingLevel represents the thinking effort in the web model menu, using Gemini Web protocol codes.
type ThinkingLevel int

const (
	// ThinkingLow is low thinking effort.
	ThinkingLow ThinkingLevel = 1
	// ThinkingMedium is medium thinking effort.
	ThinkingMedium ThinkingLevel = 4
	// ThinkingHigh is high thinking effort.
	ThinkingHigh ThinkingLevel = 2
)

// String returns the lowercase name of the thinking level.
func (l ThinkingLevel) String() string {
	switch l {
	case ThinkingLow:
		return "low"
	case ThinkingMedium:
		return "medium"
	case ThinkingHigh:
		return "high"
	default:
		return ""
	}
}

// Feature represents a tool selected in the web input box tool menu, using Gemini Web featureMode codes.
type Feature int

const (
	// FeatureDeepResearch is Deep Research reports; only available in saved chats.
	FeatureDeepResearch Feature = 1
	// FeatureCanvas is the Canvas document tool.
	FeatureCanvas Feature = 2
	// FeatureVideo is Create video; the finished video is fetched from the conversation after the stream ends.
	FeatureVideo Feature = 11
	// FeatureImage is Create image.
	FeatureImage Feature = 14
	// FeatureMusic is Create music.
	FeatureMusic Feature = 21
	// FeatureLearning is Guided Learning.
	FeatureLearning Feature = 24
	// FeatureTask is Task mode; only available in saved chats.
	FeatureTask Feature = 40
)

// savedChatOnly reports whether this tool requires a saved (non-temporary) chat: Task and Deep Research are only available in saved chats, and video outputs are read back from the conversation.
func (f Feature) savedChatOnly() bool {
	return f == FeatureTask || f == FeatureDeepResearch || f == FeatureVideo
}

// GenerateRequest represents a Gemini Web protocol generation request.
type GenerateRequest struct {
	Prompt        string
	Model         string
	ModelMode     int
	ThinkingLevel ThinkingLevel
	Feature       Feature
	// Gem is the Gem ID when chatting inside a Gem.
	Gem string
	// AspectRatio is the aspect ratio for generated media requests (e.g., 16:9 or 1536x1024); empty uses the upstream default.
	AspectRatio string
	// tools holds the selected tool options, or nil if the tool has no option groups.
	tools *toolChoice
	// researchConfirm indicates that this turn confirms the Deep Research plan.
	researchConfirm bool
	// researchPlan receives the confirm button label from the Deep Research plan card.
	researchPlan *string
	// personalIntelligence indicates whether the account catalog offers the Personal Intelligence toggle.
	personalIntelligence bool
	Files                []FileData
	Conversation         *ConversationState
	// Branch continues from an earlier reply in the conversation, corresponding to editing the prompt after that reply on the web UI.
	Branch bool
	// ClientTools indicates the request carries client-executed tools; such requests do not use Temporary Chat.
	ClientTools bool
	// OnSession is invoked when the attempt exits to report the final visible conversation snapshot (not a new-conversation notification).
	OnSession func(ConversationSnapshot)
}
