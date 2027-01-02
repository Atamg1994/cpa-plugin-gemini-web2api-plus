package gemini

// buildGeneratePayload builds the 99-slot generation configuration payload matching the current Gemini Web protocol; prompt text is sent in the input message (empty here except for research confirmation), and modelSwitched indicates the model differs from the previous turn or account default.
func buildGeneratePayload(request GenerateRequest, language string, preferences Preferences, requestID, contextID string, temporaryChat, modelSwitched bool) []any {
	return buildGeneratePayloadWithSource(request, language, preferences, requestID, contextID, temporaryChat, modelSwitched, requestSourceBardWeb)
}

// buildGeneratePayloadWithSource builds the 99-slot payload for a specific requestSource (1=web, 40=desktop).
func buildGeneratePayloadWithSource(request GenerateRequest, language string, preferences Preferences, requestID, contextID string, temporaryChat, modelSwitched bool, requestSource int) []any {
	return buildGeneratePayloadWithBotGuard(request, language, preferences, requestID, "", contextID, temporaryChat, modelSwitched, requestSource)
}

// buildGeneratePayloadWithBotGuard builds the 99-slot payload with paired BotGuard proof fields (inner[3] and inner[4]).
func buildGeneratePayloadWithBotGuard(request GenerateRequest, language string, preferences Preferences, requestID, botguardResponse, botguardSalt string, temporaryChat, modelSwitched bool, requestSource int) []any {
	if requestSource <= 0 {
		requestSource = requestSourceBardWeb
	}
	inner := make([]any, 99)

	attachments := any(nil)
	if len(request.Files) > 0 {
		values := make([]any, 0, len(request.Files))
		for _, file := range request.Files {
			values = append(values, []any{[]any{file.URL, attachmentType(file.MimeType, file.FileName), nil, file.MimeType, file.FileID}, file.FileName, nil, nil, nil, nil, nil, nil, []any{0}})
		}
		attachments = values
	}
	promptText := ""
	if request.researchConfirm || request.CustomAppID != "" {
		promptText = request.Prompt
	}
	message := []any{promptText, 0, nil, attachments, nil, nil, 0}
	switch {
	case request.Feature == FeatureVideo:
		orientation, duration := 1, any(nil)
		if request.tools != nil && request.tools.aspectOrder > 0 {
			orientation = request.tools.aspectOrder
		}
		if request.tools != nil && request.tools.durationOrder > 0 {
			duration = request.tools.durationOrder
		}
		if request.FormatOption == 66 {
			videoOpt := []any{nil, nil, nil, orientation, 1}
			mediaBox := []any{videoOpt, nil, nil, nil, nil, nil, nil, nil, nil, nil, 3}
			message = append(message, nil, nil, []any{nil, nil, nil, nil, nil, nil, mediaBox})
		} else {
			message = append(message, nil, nil, []any{nil, nil, nil, nil, nil, nil, []any{[]any{nil, nil, duration, orientation}}})
		}
	case request.Feature == FeatureImage && (request.FormatOption == 64 || request.tools != nil && request.tools.count > 0):
		var ratio, format, count any
		if request.tools != nil && request.tools.aspectRatio != "" {
			ratio = request.tools.aspectRatio
		}
		if request.FormatOption == 64 {
			format = 1
		}
		if request.tools != nil && request.tools.count > 0 {
			count = request.tools.count
		}
		imageOpt := []any{nil, ratio, format}
		if count != nil {
			imageOpt = append(imageOpt, count)
		}
		mediaBox := []any{nil, imageOpt, nil, nil, nil, nil, nil, nil, nil, nil, 3}
		message = append(message, nil, nil, []any{nil, nil, nil, nil, nil, nil, mediaBox})
	case request.Feature == FeatureDeepResearch:
		message = append(message, nil, nil, []any{nil, nil, nil, nil, nil, nil, []any{}})
	case request.tools != nil && request.tools.aspectRatio != "":
		message = append(message, nil, nil, []any{nil, nil, nil, nil, nil, nil, []any{nil, []any{nil, request.tools.aspectRatio}}})
	}
	inner[0] = message
	inner[1] = []any{language}
	conversation := ConversationSnapshot{}
	if request.Conversation != nil {
		conversation = request.Conversation.Snapshot()
	}
	inner[17] = []any{[]any{conversation.Turns}}
	switch {
	case conversation.CID != "" && request.Branch:
		inner[2] = []any{conversation.CID, conversation.RID, conversation.RCID, nil, nil, nil, nil, nil, nil, ""}
		inner[72] = 2
	case conversation.CID != "":
		token := conversation.Token
		if temporaryChat {
			token = ""
		}
		inner[71] = []any{conversation.CID, nil, nil, nil, nil, nil, nil, token}
	}
	// Per official _.fxe rules, botguardResponse (inner[3]) and botguardSalt (inner[4]) must always be paired; omit both otherwise.
	if botguardResponse != "" && botguardSalt != "" {
		inner[3] = botguardResponse
		inner[4] = botguardSalt
	}
	inner[6] = []any{0}
	inner[7] = 1
	if request.CustomAppID != "" {
		inner[9] = []any{[]any{customMCPExtensionPrefix + request.CustomAppID, request.CustomAppName}}
	}
	inner[10] = requestSource
	inner[11] = 0
	inner[18] = 0
	if request.Gem != "" {
		inner[19] = request.Gem
	}
	inner[27] = 1
	inner[30] = []any{4, 27, 28, 16, 19, 12}
	inner[41] = []any{2}
	if preferences.Bool(preferenceSlot41) {
		inner[41] = []any{1}
	}
	inner[49] = int(request.Feature)
	if request.Feature == FeatureTask {
		inner[83] = 1
	}
	if request.tools != nil {
		inner[54] = []any{}
		if len(request.tools.sources) > 0 {
			sources := make([]any, 0, len(request.tools.sources))
			for _, option := range request.tools.sources {
				sources = append(sources, option)
			}
			inner[54] = []any{[]any{[]any{[]any{sources}}}}
		}
		inner[55] = []any{}
		if len(request.tools.options) > 0 {
			inner[55] = []any{request.tools.options}
		}
	}
	inner[53] = 0
	inner[59] = requestID
	inner[61] = []any{}
	if request.personalIntelligence {
		inner[67] = 1
		if temporaryChat || request.FormatOption != 0 || request.Feature == FeatureDeepResearch && !request.researchConfirm || request.tools != nil && request.tools.count > 0 {
			inner[67] = 0
		}
	}
	inner[68] = 1
	inner[79] = request.ModelMode
	if request.ThinkingLevel != 0 {
		inner[80] = int(request.ThinkingLevel)
	}
	inner[91] = 0
	if preferences.Bool(preferenceSlot91) {
		inner[91] = 1
	}
	inner[96] = 0
	if modelSwitched {
		inner[96] = 1
	}
	inner[98] = 1
	if temporaryChat {
		inner[45] = 1
	}
	if request.researchConfirm {
		inner[67] = nil
		inner[97] = []any{0, 0}
	}
	return inner
}
