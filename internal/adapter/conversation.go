package adapter

import (
	"context"
	"fmt"
	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
	"golang.org/x/sync/semaphore"
	"sync"
	"sync/atomic"
	"time"
)

// conversationRegistry stores immutable response snapshots and linear session locks; when the request store is configured, sessions are persisted to the sessions table and restored on restart
type conversationRegistry struct {
	states map[string]conversationEntry
	locks  map[string]*conversationLock
	ttl    time.Duration
	lastGC time.Time
	store  *requestdb.Store
	// temporary tracks regular-chat CIDs sent for accounts without history persistence; deleted from web history once no longer continued
	temporary map[string]temporaryChat
	// active tracks reference counts of in-flight CIDs so periodic cleanup skips active conversations
	active  map[string]int
	pruning atomic.Bool
	mu      sync.Mutex
}

// temporaryChat records the owning account, model info, and last completion time of a web conversation pending deletion
type temporaryChat struct {
	accountID string
	mode      int
	variant   string
	level     gemini.ThinkingLevel
	touched   time.Time
}

type conversationEntry struct {
	snapshot      gemini.ConversationSnapshot
	accountID     string
	contextTokens int
	expiresAt     time.Time
}

type conversationLock struct {
	slot *semaphore.Weighted
	refs int
}

var conversations = conversationRegistry{
	states:    make(map[string]conversationEntry),
	locks:     make(map[string]*conversationLock),
	ttl:       30 * time.Minute,
	temporary: make(map[string]temporaryChat),
	active:    make(map[string]int),
}

// continueSession is the web conversation continuation toggle from settings; when disabled, each request starts a new web conversation
var continueSession atomic.Bool

// SetContinueSession sets the web conversation continuation toggle
func SetContinueSession(enabled bool) {
	continueSession.Store(enabled)
}

// ConfigureSessionTTL sets the TTL for explicit conversation states
func ConfigureSessionTTL(ttl time.Duration) {
	conversations.mu.Lock()
	defer conversations.mu.Unlock()
	conversations.ttl = ttl
}

func (r *conversationRegistry) get(key string) (*gemini.ConversationState, string, int, bool) {
	if key == "" {
		return nil, "", 0, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.states[key]
	if !ok || time.Now().After(entry.expiresAt) {
		delete(r.states, key)
		return nil, "", 0, false
	}
	entry.expiresAt = time.Now().Add(r.ttl)
	r.states[key] = entry
	return gemini.NewConversationStateFrom(entry.snapshot), entry.accountID, entry.contextTokens, true
}

// isLatest reports whether snapshot is the latest turn reply in its web conversation
func (r *conversationRegistry) isLatest(snapshot gemini.ConversationSnapshot) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	latest, ok := r.states[snapshot.CID]
	return !ok || latest.snapshot.RCID == snapshot.RCID
}

func (r *conversationRegistry) put(state *gemini.ConversationState, accountID string, contextTokens int, keys ...string) {
	if state == nil {
		return
	}
	r.mu.Lock()
	now := time.Now()
	r.cleanupLocked(now)
	entry := conversationEntry{
		snapshot: state.Snapshot(), accountID: accountID, contextTokens: contextTokens, expiresAt: now.Add(r.ttl),
	}
	for _, key := range keys {
		if key != "" {
			r.states[key] = entry
		}
	}
	store := r.store
	if _, temporary := r.temporary[entry.snapshot.CID]; temporary {
		store = nil
	}
	r.mu.Unlock()
	if store == nil {
		return
	}
	sessions := make([]requestdb.StoredSession, 0, len(keys))
	for _, key := range keys {
		if key != "" {
			sessions = append(sessions, requestdb.StoredSession{
				Key: key, CID: entry.snapshot.CID, RID: entry.snapshot.RID, RCID: entry.snapshot.RCID, Token: entry.snapshot.Token,
				ModelMode: entry.snapshot.ModelMode, Turns: entry.snapshot.Turns, Account: accountID, ContextTokens: contextTokens, ExpiresAt: entry.expiresAt,
			})
		}
	}
	store.SaveSessions(sessions)
}

// markTemporary registers a conversation to be deleted from web history after generation completes
func (r *conversationRegistry) markTemporary(snapshot gemini.ConversationSnapshot, accountID string) {
	r.markTemporaryChat(snapshot, accountID, "", 0)
}

// markTemporaryChat registers a conversation for web-history deletion, preserving existing non-zero model info when re-registered for the same CID
func (r *conversationRegistry) markTemporaryChat(snapshot gemini.ConversationSnapshot, accountID string, variant string, level gemini.ThinkingLevel) {
	if snapshot.CID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	existing := r.temporary[snapshot.CID]
	mode := snapshot.ModelMode
	if mode == 0 {
		mode = existing.mode
	}
	if variant == "" {
		variant = existing.variant
	}
	if level == 0 {
		level = existing.level
	}
	r.temporary[snapshot.CID] = temporaryChat{
		accountID: accountID,
		mode:      mode,
		variant:   variant,
		level:     level,
		touched:   time.Now(),
	}
}

// isTemporary reports whether a conversation is registered as a temporary regular chat pending deletion
func (r *conversationRegistry) isTemporary(cid string) bool {
	if cid == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.temporary[cid]
	return ok
}

// hold marks CID as currently in use by a generation request and returns a release function that decrements the reference count on exit
func (r *conversationRegistry) hold(cid string) func() {
	if cid == "" {
		return func() {}
	}
	r.mu.Lock()
	if r.active == nil {
		r.active = make(map[string]int)
	}
	r.active[cid]++
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		if r.active[cid] <= 1 {
			delete(r.active, cid)
		} else {
			r.active[cid]--
		}
		r.mu.Unlock()
	}
}

// takeTemporary extracts conversations pending deletion that are no longer continued (finished >1m ago, no active requests, and no unexpired continuation entries), or all if all is true
func (r *conversationRegistry) takeTemporary(now time.Time, all bool) map[string]temporaryChat {
	r.mu.Lock()
	defer r.mu.Unlock()
	live := make(map[string]bool)
	for _, entry := range r.states {
		if now.Before(entry.expiresAt) {
			live[entry.snapshot.CID] = true
		}
	}
	taken := make(map[string]temporaryChat)
	for cid, chat := range r.temporary {
		if all || !live[cid] && r.active[cid] == 0 && now.Sub(chat.touched) > time.Minute {
			taken[cid] = chat
			delete(r.temporary, cid)
		}
	}
	return taken
}

// deleteChats deletes conversations from each owning account's web history via the sidebar deletion flow (GzXR5e, qWymEb, and Q4Gw3c for associated async tasks)
func deleteChats(ctx context.Context, pool *balancer.AccountPool, chats map[string]temporaryChat) {
	for cid, chat := range chats {
		client := pool.Client(chat.accountID)
		if client == nil {
			continue
		}
		if err := client.DeleteConversation(ctx, cid, chat.mode, chat.variant, chat.level); err != nil {
			logging.Warn(chat.accountID, "Failed to delete web conversation", "conversation", cid, "error", err)
			continue
		}
		logging.Info(chat.accountID, "Deleted web conversation", "conversation", cid)
	}
}

// CleanupTemporaryChats deletes uncontinued temporary conversations from web history every minute until ctx is done
func CleanupTemporaryChats(ctx context.Context, pool *balancer.AccountPool) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			deleteChats(ctx, pool, conversations.takeTemporary(now, false))
		}
	}
}

// DeleteTemporaryChats deletes all temporary conversations from web history; called on service shutdown
func DeleteTemporaryChats(ctx context.Context, pool *balancer.AccountPool) {
	deleteChats(ctx, pool, conversations.takeTemporary(time.Now(), true))
}

// configureCooldownStore persists account and model cooldowns to the store and restores any active cooldowns from the previous run
func configureCooldownStore(pool *balancer.AccountPool, store *requestdb.Store) {
	if store == nil {
		return
	}
	stored, err := store.Cooldowns(context.Background(), time.Now())
	if err != nil {
		logging.Warn(logging.SourceService, "Failed to load cooldowns", "error", err)
	}
	cooldowns := make([]balancer.Cooldown, 0, len(stored))
	for _, value := range stored {
		cooldowns = append(cooldowns, balancer.Cooldown{Account: value.Account, Model: value.Model, Until: value.Until, Reason: value.Reason})
	}
	pool.RestoreCooldowns(cooldowns)
	pool.OnCooldownChange(func(cooldowns []balancer.Cooldown) {
		values := make([]requestdb.StoredCooldown, 0, len(cooldowns))
		for _, value := range cooldowns {
			values = append(values, requestdb.StoredCooldown{Account: value.Account, Model: value.Model, Until: value.Until, Reason: value.Reason})
		}
		if err := store.SaveCooldowns(context.Background(), values); err != nil {
			logging.Warn(logging.SourceService, "Failed to save cooldowns", "error", err)
		}
	})
	if len(cooldowns) > 0 {
		logging.Info(logging.SourceService, "Restored cooldowns", "count", len(cooldowns))
	}
}

// configureSessionStore persists session registrations to the store and restores unexpired sessions from the previous run
func configureSessionStore(pool *balancer.AccountPool, store *requestdb.Store) {
	if store == nil {
		return
	}
	conversations.mu.Lock()
	conversations.store = store
	conversations.mu.Unlock()
	if !continueSession.Load() {
		return
	}
	sessions, err := store.Sessions(context.Background(), time.Now())
	if err != nil {
		logging.Warn(logging.SourceService, "Failed to load sessions", "error", err)
		return
	}
	conversations.mu.Lock()
	for _, session := range sessions {
		conversations.states[session.Key] = conversationEntry{
			snapshot: gemini.ConversationSnapshot{
				CID: session.CID, RID: session.RID, RCID: session.RCID, Token: session.Token, ModelMode: session.ModelMode, Turns: session.Turns,
			},
			accountID: session.Account, contextTokens: session.ContextTokens, expiresAt: session.ExpiresAt,
		}
	}
	conversations.mu.Unlock()
	if len(sessions) > 0 {
		logging.Info(logging.SourceService, "Restored sessions", "count", len(sessions))
		go bindRestoredSessions(pool, sessions)
	}
}

// DetachStorage detaches session registry and shared store references before closing store, preventing in-process runtime rebuilds from writing to a closed store
func DetachStorage(store *requestdb.Store) {
	if store == nil {
		return
	}
	sharedStore.CompareAndSwap(store, nil)
	conversations.mu.Lock()
	if conversations.store == store {
		conversations.store = nil
	}
	conversations.mu.Unlock()
}

// bindRestoredSessions binds restored sessions back to their owning account once its client is created, stopping once the session expires
func bindRestoredSessions(pool *balancer.AccountPool, sessions []requestdb.StoredSession) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for len(sessions) > 0 {
		now := time.Now()
		pending := sessions[:0]
		for _, session := range sessions {
			switch {
			case now.After(session.ExpiresAt):
			case pool.Client(session.Account) != nil:
				pool.BindSession(session.Key, session.Account)
			default:
				pending = append(pending, session)
			}
		}
		sessions = pending
		if len(sessions) > 0 {
			<-ticker.C
		}
	}
}

// acquire acquires exclusive access to a linear conversation for the lifetime of a request
func (r *conversationRegistry) acquire(ctx context.Context, key string) (func(), error) {
	if key == "" {
		return func() {}, nil
	}

	r.mu.Lock()
	lock := r.locks[key]
	if lock == nil {
		lock = &conversationLock{slot: semaphore.NewWeighted(1)}
		r.locks[key] = lock
	}
	lock.refs++
	r.mu.Unlock()

	releaseReference := func() {
		r.mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(r.locks, key)
		}
		r.mu.Unlock()
	}
	if err := lock.slot.Acquire(ctx, 1); err != nil {
		releaseReference()
		return nil, err
	}
	return func() {
		lock.slot.Release(1)
		releaseReference()
	}, nil
}

func (r *conversationRegistry) cleanupLocked(now time.Time) {
	if !r.lastGC.IsZero() && now.Sub(r.lastGC) < time.Minute {
		return
	}
	for key, entry := range r.states {
		if now.After(entry.expiresAt) {
			delete(r.states, key)
		}
	}
	maxTempAge := max(2*r.ttl, 2*time.Hour)
	for cid, chat := range r.temporary {
		if now.Sub(chat.touched) > maxTempAge {
			delete(r.temporary, cid)
		}
	}
	r.lastGC = now
	if store := r.store; store != nil && r.pruning.CompareAndSwap(false, true) {
		go func() {
			defer r.pruning.Store(false)
			if err := store.PruneSessions(context.Background(), now); err != nil {
				logging.Warn(logging.SourceService, "Failed to prune sessions", "error", err)
			}
		}()
	}
}

// continuationInputError returns an error if the request carries extended continuation inputs while web conversation continuation is disabled; fields are name/value pairs, returning nil if enabled or all values are empty
func continuationInputError(fields ...string) error {
	if continueSession.Load() {
		return nil
	}
	for index := 0; index+1 < len(fields); index += 2 {
		if fields[index+1] != "" {
			return fmt.Errorf("%s requires web conversation continuation: enable \"Continue web conversation\" (GEMINI_CONTINUE_SESSION=true) in settings, or send the full conversation on each turn", fields[index])
		}
	}
	return nil
}

// conversationKey returns the web conversation key requested for continuation, or empty when web conversation continuation is disabled
func conversationKey(previousResponseID string, conversationID string, headerValue string) string {
	if !continueSession.Load() {
		return ""
	}
	if previousResponseID != "" {
		return previousResponseID
	}
	if conversationID != "" {
		return conversationID
	}
	return headerValue
}
