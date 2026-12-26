package gemini

import "sync"

// ConversationSnapshot holds the serializable web conversation tuple, continuation token, last turn's model mode, and turn count so far.
type ConversationSnapshot struct {
	CID  string
	RID  string
	RCID string
	// Token is the continuation token from reply payload[2]["26"].
	Token     string
	ModelMode int
	Turns     int
	// Saved indicates the conversation is not a Temporary Chat, so continuations also avoid Temporary Chat.
	Saved bool
	// ThinkingLevel is the actual thinking level sent on this turn, populated only on GenerateRequest.OnSession snapshots.
	ThinkingLevel ThinkingLevel
}

// ConversationState stores thread-safe web conversation state.
type ConversationState struct {
	mu        sync.RWMutex
	cid       string
	rid       string
	rcid      string
	token     string
	modelMode int
	turns     int
	saved     bool
}

// NewConversationState creates an empty web conversation state.
func NewConversationState() *ConversationState {
	return &ConversationState{}
}

// NewConversationStateFrom creates a web conversation state initialized from an existing snapshot.
func NewConversationStateFrom(snapshot ConversationSnapshot) *ConversationState {
	state := &ConversationState{}
	state.Update(snapshot)
	return state
}

// Snapshot returns a copy of the current conversation state.
func (s *ConversationState) Snapshot() ConversationSnapshot {
	if s == nil {
		return ConversationSnapshot{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return ConversationSnapshot{CID: s.cid, RID: s.rid, RCID: s.rcid, Token: s.token, ModelMode: s.modelMode, Turns: s.turns, Saved: s.saved}
}

// Update atomically replaces non-empty conversation fields.
func (s *ConversationState) Update(snapshot ConversationSnapshot) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if snapshot.CID != "" {
		s.cid = snapshot.CID
	}
	if snapshot.RID != "" {
		s.rid = snapshot.RID
	}
	if snapshot.RCID != "" {
		s.rcid = snapshot.RCID
	}
	if snapshot.Token != "" {
		s.token = snapshot.Token
	}
	if snapshot.ModelMode != 0 {
		s.modelMode = snapshot.ModelMode
	}
	if snapshot.Turns != 0 {
		s.turns = snapshot.Turns
	}
	if snapshot.Saved {
		s.saved = true
	}
}
