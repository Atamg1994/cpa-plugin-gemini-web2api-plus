package adapter

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// stopCutter truncates candidate 0's text stream on stop sequences: holds trailing text that could start a stop sequence until the next chunk and emits only text before a match
type stopCutter struct {
	sequences []string
	text      string
	sent      int
	matched   string
	// cutAt is the byte offset in text where the matched stop sequence starts
	cutAt int
	// toolCalls indicates the reply may contain call blocks; stop sequences apply only before the call blocks
	toolCalls bool
}

// newStopCutter returns a stopCutter for non-empty stop sequences, or nil if none exist
func newStopCutter(sequences []string) *stopCutter {
	sequences = slices.DeleteFunc(slices.Clone(sequences), func(sequence string) bool { return sequence == "" })
	if len(sequences) == 0 {
		return nil
	}
	return &stopCutter{sequences: sequences}
}

// cut updates state with candidate 0's text snapshot, returning newly safe text and whether a stop sequence matched; recalculates from the start if the snapshot rewrites already-emitted text
func (s *stopCutter) cut(text string) (string, bool) {
	if s.matched != "" {
		return "", false
	}
	if !strings.HasPrefix(text, s.text[:s.sent]) {
		s.sent = 0
	}
	s.text = text
	limit := len(text)
	if s.toolCalls {
		if location := firstCallStart(text); location != nil {
			limit = location[0]
		}
	}
	end := len(text)
	for _, sequence := range s.sequences {
		if index := strings.Index(text[:limit], sequence); index >= 0 && (s.matched == "" || index < end) {
			end, s.matched, s.cutAt = index, sequence, index
		}
	}
	if s.matched == "" && limit == len(text) {
		for _, sequence := range s.sequences {
			for size := min(len(sequence)-1, len(text)); size > 0; size-- {
				if utf8.RuneStart(sequence[size]) && strings.HasSuffix(text, sequence[:size]) {
					end = min(end, len(text)-size)
					break
				}
			}
		}
	}
	if end <= s.sent {
		return "", s.matched != ""
	}
	delta := text[s.sent:end]
	s.sent = end
	return delta, s.matched != ""
}

// rest returns any trailing text still held when generation finishes
func (s *stopCutter) rest() string {
	if s.matched != "" {
		return ""
	}
	return s.text[s.sent:]
}

// stopSequences parses the OpenAI stop parameter, accepting a string or an array of strings
func stopSequences(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return []string{single}, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("stop must be a string or an array of strings")
	}
	return list, nil
}
