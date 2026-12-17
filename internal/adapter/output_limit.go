package adapter

import (
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/tokencount"
)

// outputLimit truncates candidate 0 thought and text output at the request's output limit: cumulative tokens are estimated from local incremental counts and exact snapshot counts locate the truncation point when exceeded
type outputLimit struct {
	max  int
	used int
	// hit indicates the output limit has been reached
	hit bool
}

// newOutputLimit returns an outputLimit with limit max, or nil when max <= 0
func newOutputLimit(max int) *outputLimit {
	if max <= 0 {
		return nil
	}
	return &outputLimit{max: max}
}

// apply checks the limit after a candidate 0 thought or text event is applied to accumulator; if exceeded, it truncates the segment within the limit, rewrites the event, and returns the rewritten event and whether the limit was reached
func (l *outputLimit) apply(accumulator *EventAccumulator, event gemini.Event) (gemini.Event, bool) {
	if event.Candidate != 0 || event.Kind != gemini.EventText && event.Kind != gemini.EventThought {
		return event, false
	}
	l.used += tokencount.Text(event.Delta)
	if event.Operation != gemini.SnapshotAppend || l.used > l.max {
		primary := accumulator.Primary()
		l.used = tokencount.Text(primary.Text) + tokencount.Text(primary.Thought)
	}
	if l.used <= l.max {
		return event, false
	}
	l.hit = true
	output := accumulator.candidate(0)
	field, other := &output.Text, output.Thought
	if event.Kind == gemini.EventThought {
		field, other = &output.Thought, output.Text
	}
	before := len(*field) - len(event.Delta)
	*field = tokenPrefix(*field, l.max-tokencount.Text(other))
	if event.Operation == gemini.SnapshotAppend {
		event.Delta = (*field)[min(max(before, 0), len(*field)):]
	} else {
		event.Delta, event.Snapshot = "", *field
	}
	return event, true
}

// tokenPrefix returns the longest prefix of text whose local token count does not exceed limit, cut on a rune boundary
func tokenPrefix(text string, limit int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(text)
	low, high := 0, len(runes)
	for low < high {
		middle := (low + high + 1) / 2
		if tokencount.Text(string(runes[:middle])) <= limit {
			low = middle
		} else {
			high = middle - 1
		}
	}
	return string(runes[:low])
}
