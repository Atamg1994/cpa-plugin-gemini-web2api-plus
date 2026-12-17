package adapter

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/gin-gonic/gin"
)

// openAIAudioOutput converts a generated audio track into Chat message.audio and returns the candidate output without that track for text rendering
func openAIAudioOutput(id string, output CandidateOutput, transcript string, options *ChatAudioOptions) (gin.H, CandidateOutput, error) {
	index := -1
	for position, media := range output.Media {
		if media.Type == gemini.MediaGeneratedAudio {
			index = position
			break
		}
	}
	if index < 0 {
		return nil, output, nil
	}
	audio := output.Media[index]
	output.Media = append(append([]gemini.Media(nil), output.Media[:index]...), output.Media[index+1:]...)
	_, data, ok := splitDataURL(audio.URL)
	if !ok {
		return nil, output, fmt.Errorf("generated audio has not been downloaded yet")
	}
	if options != nil && options.Format != "" && options.Format != "mp3" {
		raw, err := base64.StdEncoding.DecodeString(data)
		if err != nil {
			return nil, output, err
		}
		converted, _, err := transcodeMP3(raw, options.Format)
		if err != nil {
			return nil, output, err
		}
		data = base64.StdEncoding.EncodeToString(converted)
	}
	return gin.H{"id": "audio_" + id, "data": data, "expires_at": time.Now().Add(time.Hour).Unix(), "transcript": transcript}, output, nil
}

// citationSources returns deduplicated sources in first-appearance order along with the source index for each citation
func citationSources(citations []gemini.Citation) ([]gemini.Citation, []int) {
	sources := make([]gemini.Citation, 0, len(citations))
	indexes := make([]int, len(citations))
	seen := make(map[string]int, len(citations))
	for position, citation := range citations {
		index, ok := seen[citation.URL]
		if !ok {
			index = len(sources)
			seen[citation.URL] = index
			sources = append(sources, citation)
		}
		indexes[position] = index
	}
	return sources, indexes
}

// runeByteOffset returns the byte offset of the runes-th rune in text
func runeByteOffset(text string, runes int) int {
	if runes <= 0 {
		return 0
	}
	offset := 0
	for index := 0; index < runes && offset < len(text); index++ {
		_, size := utf8.DecodeRuneInString(text[offset:])
		offset += size
	}
	return offset
}

// geminiGroundingMetadata returns sources, cited segments, and search entry points in the Gemini API Google Search grounding format
func geminiGroundingMetadata(text string, citations []gemini.Citation) gin.H {
	sources, indexes := citationSources(citations)
	chunks := make([]gin.H, 0, len(sources))
	for _, source := range sources {
		web := gin.H{"uri": source.URL, "title": source.Title}
		if source.Publisher != "" {
			web["domain"] = source.Publisher
		}
		chunks = append(chunks, gin.H{"web": web})
	}
	type segmentKey struct{ start, end int }
	supports := make([]gin.H, 0, len(citations))
	positions := make(map[segmentKey]int)
	length := utf8.RuneCountInString(text)
	for position, citation := range citations {
		start, end := citation.Start, citation.End
		if start < 0 || end <= start || end > length {
			continue
		}
		key := segmentKey{start, end}
		if existing, ok := positions[key]; ok {
			indices := supports[existing]["groundingChunkIndices"].([]int)
			supports[existing]["groundingChunkIndices"] = append(indices, indexes[position])
			continue
		}
		startByte, endByte := runeByteOffset(text, start), runeByteOffset(text, end)
		positions[key] = len(supports)
		supports = append(supports, gin.H{
			"segment":               gin.H{"startIndex": startByte, "endIndex": endByte, "text": text[startByte:endByte]},
			"groundingChunkIndices": []int{indexes[position]},
		})
	}
	return gin.H{"webSearchQueries": []string{}, "groundingChunks": chunks, "groundingSupports": supports}
}

// anthropicSearchID returns a server_tool_use ID derived from the response ID
func anthropicSearchID(responseID string) string {
	digest := sha256.Sum256([]byte(responseID + ":web_search"))
	return "srvtoolu_" + base64.RawURLEncoding.EncodeToString(digest[:18])
}

// anthropicSearchBlocks returns the server_tool_use and web_search_tool_result blocks for web_search
func anthropicSearchBlocks(responseID string, citations []gemini.Citation) []gin.H {
	sources, _ := citationSources(citations)
	results := make([]gin.H, 0, len(sources))
	for _, source := range sources {
		results = append(results, gin.H{
			"type": "web_search_result", "url": source.URL, "title": source.Title,
			"encrypted_content": base64.StdEncoding.EncodeToString([]byte(source.Snippet)), "page_age": nil,
		})
	}
	id := anthropicSearchID(responseID)
	return []gin.H{
		{"type": "server_tool_use", "id": id, "name": "web_search", "input": gin.H{"query": ""}},
		{"type": "web_search_tool_result", "tool_use_id": id, "content": results},
	}
}

// citedTextBlock is a text segment annotated with web_search_result_location citations
type citedTextBlock struct {
	Text      string
	Citations []map[string]any
}

// anthropicCitedText splits text into blocks by citation spans, attaching web_search_result_location to cited segments
func anthropicCitedText(text string, citations []gemini.Citation) []citedTextBlock {
	runes := []rune(text)
	type span struct {
		start, end int
		citations  []map[string]any
	}
	spans := make([]span, 0, len(citations))
	for _, citation := range citations {
		start, end := citation.Start, citation.End
		if start < 0 || end <= start || end > len(runes) {
			continue
		}
		location := map[string]any{
			"type": "web_search_result_location", "url": citation.URL, "title": citation.Title,
			"encrypted_index": base64.StdEncoding.EncodeToString([]byte(citation.URL)), "cited_text": string(runes[start:end]),
		}
		merged := false
		for index := range spans {
			if spans[index].start == start && spans[index].end == end {
				spans[index].citations = append(spans[index].citations, location)
				merged = true
				break
			}
		}
		if !merged {
			spans = append(spans, span{start: start, end: end, citations: []map[string]any{location}})
		}
	}
	sort.SliceStable(spans, func(left, right int) bool { return spans[left].start < spans[right].start })
	blocks := make([]citedTextBlock, 0, len(spans)*2+1)
	cursor := 0
	for _, item := range spans {
		if item.start < cursor {
			continue
		}
		if item.start > cursor {
			blocks = append(blocks, citedTextBlock{Text: string(runes[cursor:item.start])})
		}
		blocks = append(blocks, citedTextBlock{Text: string(runes[item.start:item.end]), Citations: item.citations})
		cursor = item.end
	}
	if cursor < len(runes) {
		blocks = append(blocks, citedTextBlock{Text: string(runes[cursor:])})
	}
	if len(blocks) == 0 {
		blocks = append(blocks, citedTextBlock{Text: strings.TrimSpace(text)})
	}
	return blocks
}
