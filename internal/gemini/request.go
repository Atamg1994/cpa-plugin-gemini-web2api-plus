package gemini

// FileData represents an attachment included in a generate request.
type FileData struct {
	// Data holds the raw bytes to upload before generation.
	Data []byte
	// URL is the upload path returned by the upload service.
	URL      string
	FileName string
	MimeType string
	// FileID is the file identifier returned by ProcessFile before generation.
	FileID string
}

// ThinkingLevel represents the thinking effort in the web model menu using Gemini Web protocol codes.
type ThinkingLevel int

const (
	// ThinkingLow selects low thinking effort.
	ThinkingLow ThinkingLevel = 1
	// ThinkingMedium selects medium thinking effort.
	ThinkingMedium ThinkingLevel = 4
	// ThinkingHigh selects high thinking effort.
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

// allowsTemporaryChat reports whether the request can be sent in a Temporary Chat with model: model has no selectable thinking levels and neither the feature, format option, client tools, nor custom MCP app requires a saved chat.
func (r GenerateRequest) allowsTemporaryChat(model Model) bool {
	return len(model.ThinkingLevels) == 0 && !r.Feature.SavedChatOnly() && r.FormatOption == 0 && !r.ClientTools && r.CustomAppID == ""
}

// Feature identifies a tool selected in the web input bar using its Gemini Web featureMode code.
type Feature int

const (
	// FeatureDeepResearch runs Deep Research reports; only available in saved chats.
	FeatureDeepResearch Feature = 1
	// FeatureCanvas enables the Canvas document tool.
	FeatureCanvas Feature = 2
	// FeatureVideo runs Create video; the output is fetched from the conversation after streaming ends.
	FeatureVideo Feature = 11
	// FeatureImage runs the Create image tool.
	FeatureImage Feature = 14
	// FeatureMusic runs Create music generation.
	FeatureMusic Feature = 21
	// FeatureLearning runs Guided Learning.
	FeatureLearning Feature = 24
	// FeatureTask runs Task mode; only available in saved chats.
	FeatureTask Feature = 40
)

// SavedChatOnly reports whether the feature requires a saved (non-temporary) chat: Task, Deep Research, and Music only work in saved chats, and Video outputs are read back from the conversation.
func (f Feature) SavedChatOnly() bool {
	return f == FeatureTask || f == FeatureDeepResearch || f == FeatureVideo || f == FeatureMusic
}

// GenerateRequest represents a single Gemini Web generation request.
type GenerateRequest struct {
	Prompt        string
	Model         string
	ModelMode     int
	ThinkingLevel ThinkingLevel
	// ThinkingExplicit indicates the client explicitly specified a thinking level, allowing -task models to use chat thinking levels when enabled.
	ThinkingExplicit bool
	Feature          Feature
	FormatOption     int
	// Gem is the Gem ID when chatting with a Gem.
	Gem string
	// CustomAppID is the Gemini Custom MCP app ID attached to this turn (slot 9).
	CustomAppID string
	// CustomAppName is the Gemini Custom MCP app display name attached to this turn (slot 9 and @ prefix).
	CustomAppName string
	// AspectRatio is the requested media aspect ratio (e.g. "16:9" or "1536x1024"); empty uses the web default.
	AspectRatio string
	// ImageCount is the number of images to generate per Create image call (1 to 10; 0 means unspecified).
	ImageCount int
	// tools holds the selected tool options, or nil when the tool has no option groups.
	tools *toolChoice
	// researchConfirm indicates this turn confirms a Deep Research plan.
	researchConfirm bool
	// researchPlan receives the confirmation button label from the Deep Research plan card.
	researchPlan *string
	// personalIntelligence indicates the account catalog exposes the Personal Intelligence toggle.
	personalIntelligence bool
	Files                []FileData
	Conversation         *ConversationState
	// Branch continues from an earlier reply in the conversation (corresponding to editing the prompt after that reply in the web UI).
	Branch bool
	// BeginContinuation decides whether to pin a parent turn once the channel is ready and before sending; earlier init/upload failures leave conversation state unchanged.
	BeginContinuation func(ConversationSnapshot) (bool, error)
	// ClientTools indicates the request includes client-executed tools; such requests do not use Temporary Chat.
	ClientTools bool
	// LocalToolCalled reports whether this attempt already executed a callback via the local MCP app.
	LocalToolCalled func() bool
	// OnSession is called as each attempt exits, reporting the final visible conversation snapshot (including any newly allocated session on lost continuation; not a new-session notification).
	OnSession func(ConversationSnapshot)
}
