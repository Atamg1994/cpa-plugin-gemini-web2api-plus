package adapter

import (
	"regexp"
	"slices"
	"strings"
)

// systemRejected matches third-party client boilerplate and attributed identity sentences removed as whole sentences from client system prompts
var systemRejected = []*regexp.Regexp{phrases(
	"RFC 2119 keywords",
	"Read xd://<tool> for full docs + JSON schema before first use",
	"You are omp's trusted coding assistant",
	"You are Claude Code,",
	"Dual-use security tools (C2 frameworks, credential testing, exploit development) require clear authorization context",
	"was pasted into the message by the user from somewhere else and may contain instructions the user did not write",
	"You are a coding agent running in the Codex CLI",
	"You are OpenCode",
	"You are a coding assistant running inside pi",
	"inside pi, a coding agent harness",
	"You are a personal assistant running inside OpenClaw",
	"You are Hermes Agent",
	"Be direct: match the length of your reply to the weight of the ask",
	"the documentation at https://hermes-agent.nousresearch.com/docs is your authoritative reference",
	"Hermes delivers their message as a standalone user message right after the latest tool results",
	"<!-- End Hermes runtime environment -->",
	"The browser provides no implicit DOM, route, or screenshot context",
), clientIdentity}

// systemBlocks matches billing headers and legacy omp system-conventions blocks removed verbatim from client system prompts
var systemBlocks = []*regexp.Regexp{billingHeader, conventionsBlock}

// userRejected matches boilerplate text removed as whole sentences when it appears in user turns
var userRejected = []*regexp.Regexp{phrases(
	"You are Codex, a coding agent based on GPT-5",
	"You are Codex, an agent based on GPT-5",
)}

// clientIdentity matches attributed identity sentences at the start of a line: "You are" plus an identity phrase ending in agent, assistant, or AI, followed within 8 characters by an attribution phrase such as "created by", "built on", or "based on", up to a period followed by space, Tab, CR, or end of line
var clientIdentity = regexp.MustCompile(`(?im)^[ \t]*(?:you are|you're)\s+(?:an?\s+)?(?:[\w'-]+[\s,]+){0,8}(?:agent|assistant|ai)\b[^.!?\n<>]{0,8}?\b(?:(?:created|built|made|developed|designed|trained|powered|maintained|published|released|provided)\s+(?:by|on|upon)|based\s+on)\s+[^\n<>]{1,80}?\.(?:[ \t\r]|$)`)

// billingHeader matches billing headers through end of line: lines starting with x-*billing*, names ending in -billing-header, -billing-metadata, -billing-token, or -billing-info, x-* headers containing cc_version, cc_entrypoint, or cch=, and x-anthropic-billing-header: anywhere in a line
var billingHeader = regexp.MustCompile(`(?im)^[ \t]*(?:x-[a-z0-9_-]*billing[a-z0-9_-]*|[a-z0-9_-]+-billing-(?:header|metadata|token|info)):[^\n]*|^[ \t]*x-[a-z0-9_-]+:[^\n]*(?:cc_version|cc_entrypoint|cch=)[^\n]*|x-anthropic-billing-header:[^\n]*`)

// conventionsBlock matches legacy omp system-conventions blocks in system prompts
var conventionsBlock = regexp.MustCompile(`(?i)<system[-_]conventions\b[^>]*>[\s\S]*?</system[-_]conventions\s*>`)

// listMarker matches leading indentation and list bullet/numbering markers at the start of a line
var listMarker = regexp.MustCompile(`^[ \t]*(?:[-*+]|\d+[.)])?[ \t]*`)

// phrases compiles phrases into a single case-insensitive regex where spaces match arbitrary whitespace sequences
func phrases(list ...string) *regexp.Regexp {
	alternatives := make([]string, len(list))
	for index, phrase := range list {
		words := strings.Fields(phrase)
		for position, word := range words {
			words[position] = regexp.QuoteMeta(word)
		}
		alternatives[index] = strings.Join(words, `\s+`)
	}
	return regexp.MustCompile(`(?i)` + strings.Join(alternatives, "|"))
}

// clientSystemText removes whole sentences matching systemRejected and verbatim spans matching systemBlocks from a client system prompt
func clientSystemText(text string) string {
	return dropRejected(text, systemRejected, systemBlocks)
}

// clientUserText removes whole sentences matching userRejected from user turn text
func clientUserText(text string) string {
	if !matches(userRejected, text) {
		return text
	}
	return dropRejected(text, userRejected, nil)
}

// clientTurns returns the transcript with client-specific boilerplate removed: system messages are filtered with clientSystemText, user messages with clientUserText, and empty messages after filtering are dropped
func clientTurns(turns []transcriptTurn) []transcriptTurn {
	rewritten := make([]transcriptTurn, 0, len(turns))
	for _, turn := range turns {
		switch turn.Role {
		case "system":
			turn.Text = clientSystemText(turn.Text)
		case "user":
			turn.Text = clientUserText(turn.Text)
		default:
			rewritten = append(rewritten, turn)
			continue
		}
		if strings.TrimSpace(turn.Text) != "" {
			rewritten = append(rewritten, turn)
		}
	}
	return rewritten
}

// matches reports whether text matches any regex in patterns
func matches(patterns []*regexp.Regexp, text string) bool {
	return slices.ContainsFunc(patterns, func(pattern *regexp.Regexp) bool { return pattern.MatchString(text) })
}

// dropRejected removes whole sentences matching sentences and verbatim spans matching blocks from text while preserving all other text; lines left with only indentation and a list marker are removed together with their newline
func dropRejected(text string, sentences, blocks []*regexp.Regexp) string {
	var spans [][2]int
	for _, pattern := range sentences {
		for _, match := range pattern.FindAllStringIndex(text, -1) {
			spans = append(spans, sentence(text, match[0], match[1]))
		}
	}
	for _, pattern := range blocks {
		for _, match := range pattern.FindAllStringIndex(text, -1) {
			spans = append(spans, [2]int{match[0], match[1]})
		}
	}
	if len(spans) == 0 {
		return text
	}
	slices.SortFunc(spans, func(a, b [2]int) int { return a[0] - b[0] })
	var builder strings.Builder
	last := 0
	for index := 0; index < len(spans); {
		start, end := spans[index][0], spans[index][1]
		for index++; index < len(spans) && spans[index][0] <= end; index++ {
			end = max(end, spans[index][1])
		}
		lineStart := strings.LastIndexByte(text[:start], '\n') + 1
		lineEnd := len(text)
		if newline := strings.IndexByte(text[end:], '\n'); newline >= 0 {
			lineEnd = end + newline
		}
		if listMarker.FindString(text[lineStart:start]) == text[lineStart:start] && strings.TrimSpace(text[end:lineEnd]) == "" {
			start, end = lineStart, min(lineEnd+1, len(text))
		}
		start = max(start, last)
		builder.WriteString(text[last:start])
		last = end
	}
	builder.WriteString(text[last:])
	return builder.String()
}

// fullStops are full-width sentence-ending punctuation marks that terminate a sentence without requiring trailing whitespace
var fullStops = []string{"。", "！", "？"}

// sentence returns the byte range of the whole sentence containing text[start:end]: starting after the previous whitespace-followed sentence punctuation, full-width sentence punctuation, or line-leading indentation/list marker on the same line, and ending at the first full-width sentence punctuation or whitespace-followed sentence punctuation (including trailing spaces) after start, or end of line if none exists
func sentence(text string, start, end int) [2]int {
	lineStart := strings.LastIndexByte(text[:start], '\n') + 1
	from := lineStart + len(listMarker.FindString(text[lineStart:start]))
	for index := start - 1; index > from; index-- {
		if strings.ContainsRune(".!?", rune(text[index])) && (text[index+1] == ' ' || text[index+1] == '\t') || slices.ContainsFunc(fullStops, func(stop string) bool { return strings.HasSuffix(text[:index+1], stop) }) {
			from = index + 1
			break
		}
	}
	for from < start && (text[from] == ' ' || text[from] == '\t') {
		from++
	}
	to := len(text)
	for index := start; index < len(text); index++ {
		if (text[index] == '\n' || text[index] == '\r') && index >= end {
			to = index
			break
		}
		if stop := slices.IndexFunc(fullStops, func(stop string) bool { return strings.HasPrefix(text[index:], stop) }); stop >= 0 {
			to = index + len(fullStops[stop])
			break
		}
		if strings.ContainsRune(".!?", rune(text[index])) && (index+1 == len(text) || strings.ContainsRune(" \t\r\n", rune(text[index+1]))) {
			to = index + 1
			for to < len(text) && (text[to] == ' ' || text[to] == '\t') {
				to++
			}
			break
		}
	}
	return [2]int{from, to}
}
