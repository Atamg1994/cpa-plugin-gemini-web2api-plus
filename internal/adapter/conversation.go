package adapter

import (
	"context"
	"fmt"
	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
	"golang.org/x/sync/semaphore"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// conversationRegistry stores immutable response snapshots and linear session locks; when the ledger DB is configured, sessions are persisted to the sessions table and restored on restart
type conversationRegistry struct {
	states map[string]conversationEntry
	locks  map[string]*conversationLock
	ttl    time.Duration
	lastGC time.Time
	store  *requestdb.Store
	// temporary holds regular chats sent by accounts that do not save to web history, keyed by CID, to be deleted from web history once no longer continued
	temporary map[string]temporaryChat
	// active tracks reference counts of in-flight CIDs so periodic cleanup skips active sessions
	active     map[string]int
	bindCancel context.CancelFunc
	pruning    atomic.Bool
	mu         sync.Mutex
}

// temporaryChat records the owning account, model info, and last completion time of a web chat pending deletion
type temporaryChat struct {
	accountID string
	mode      int
	variant   string
	level     gemini.ThinkingLevel
	touched   time.Time
	retries   int
}

type conversationEntry struct {
	snapshot      gemini.ConversationSnapshot
	accountID     string
	contextTokens int
	toolTokens    int
	hasTools      bool // effective tools associated with the history key; only used to restrict tool-less v3 continuations
	expiresAt     time.Time
	pendingTip    *tipClaim // only for CID entries; nil means the web chat tip is confirmed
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

// continueSession reflects the "Continue web session" setting; when disabled, every request starts a new web chat
var continueSession atomic.Bool

// SetContinueSession sets the "Continue web session" toggle
func SetContinueSession(enabled bool) {
	continueSession.Store(enabled)
}

// ConfigureSessionTTL sets the TTL for explicit session states
func ConfigureSessionTTL(ttl time.Duration) {
	conversations.mu.Lock()
	defer conversations.mu.Unlock()
	conversations.ttl = ttl
}

func (r *conversationRegistry) get(key string) (*gemini.ConversationState, string, int, bool) {
	entry, ok := r.lookup(key, false)
	if !ok {
		return nil, "", 0, false
	}
	return gemini.NewConversationStateFrom(entry.snapshot), entry.accountID, entry.contextTokens, true
}

// Validating tool history and renewing TTL happen under the same lock; rejected compaction requests must not refresh the session.
func (r *conversationRegistry) lookup(key string, rejectToolHistory bool) (conversationEntry, bool) {
	if key == "" {
		return conversationEntry{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, ok := r.states[key]
	now := time.Now()
	if !ok || now.After(entry.expiresAt) {
		delete(r.states, key)
		return conversationEntry{}, false
	}
	if rejectToolHistory && entry.hasTools {
		return conversationEntry{}, false
	}
	entry.expiresAt = now.Add(r.ttl)
	r.states[key] = entry
	return entry, true
}

// tipClaim is also the sole proof of send ordering; with overlapping requests, a single success cannot prove final web ordering.
type tipClaim struct{ solo bool }

var uncertainTip = &tipClaim{}

// beginContinuation continues linearly only from a confirmed web chat tip. After sending, upstream may have advanced even if the client cancels; only the next successfully registered reply can re-confirm the tip.
func (r *conversationRegistry) beginContinuation(parent gemini.ConversationSnapshot) (branch bool, claim *tipClaim, err error) {
	if parent.CID == "" {
		return false, nil, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	tip, known := r.states[parent.CID]
	solo := r.active[parent.CID] <= 1
	linear := known && tip.pendingTip == nil && time.Now().Before(tip.expiresAt) && solo &&
		tip.snapshot.RID == parent.RID && tip.snapshot.RCID == parent.RCID
	if !linear && (parent.RID == "" || parent.RCID == "") {
		return false, nil, &gemini.ProtocolError{HTTPStatus: 409, Message: "Unable to confirm the previous reply; send the full conversation to rebuild the session", Cause: gemini.ErrConversationLost}
	}
	claim = &tipClaim{solo: solo}
	if known {
		tip.pendingTip = claim
		r.states[parent.CID] = tip
	}
	return !linear, claim, nil
}

// rememberWinner registers the accepted reply after a successful request. Explicit linear session aliases advance every turn while history keys and previous response IDs keep pointing to their original snapshots.
func (r *conversationRegistry) rememberWinner(pool *balancer.AccountPool, result generationResult, accountID, alias string) {
	if result.ConversationID == "" { // continuation disabled, guest, or upstream omitted conversation ID
		return
	}
	keys := []string{result.ResponseID, result.ConversationID}
	if alias != "" {
		keys = append(keys, alias)
	}
	usage := result.Accumulator.Usage
	r.putEntry(conversationEntry{
		snapshot:      result.Accumulator.Session,
		accountID:     accountID,
		contextTokens: usage.PromptTokens + usage.CompletionTokens + 1,
		toolTokens:    result.ToolTokens,
	}, result.claim, keys...)
	for _, key := range keys {
		pool.BindSession(key, accountID)
	}
}

func (r *conversationRegistry) put(state *gemini.ConversationState, accountID string, contextTokens int, keys ...string) {
	r.putClaim(state, accountID, contextTokens, nil, keys...)
}

func (r *conversationRegistry) putClaim(state *gemini.ConversationState, accountID string, contextTokens int, claim *tipClaim, keys ...string) {
	if state == nil {
		return
	}
	r.putEntry(conversationEntry{snapshot: state.Snapshot(), accountID: accountID, contextTokens: contextTokens}, claim, keys...)
}

func (r *conversationRegistry) putEntry(entry conversationEntry, claim *tipClaim, keys ...string) {
	r.mu.Lock()
	now := time.Now()
	r.cleanupLocked(now)
	entry.expiresAt = now.Add(r.ttl)
	for _, key := range keys {
		if key != "" {
			v := entry
			if key == entry.snapshot.CID {
				current := r.states[key].pendingTip
				if claim != current || claim != nil && !claim.solo {
					v.pendingTip = uncertainTip
				}
			}
			r.states[key] = v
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
				ModelMode: entry.snapshot.ModelMode, Turns: entry.snapshot.Turns, Account: entry.accountID, ContextTokens: entry.contextTokens, ToolTokens: entry.toolTokens, ExpiresAt: entry.expiresAt,
			})
		}
	}
	store.SaveSessions(sessions)
}

// markTemporary registers a chat to be deleted from web history once generation finishes
func (r *conversationRegistry) markTemporary(snapshot gemini.ConversationSnapshot, accountID string) {
	r.markTemporaryChat(snapshot, accountID, "", 0)
}

// MarkTemporaryChat registers a chat to be deleted from web history and persists it to the pending_chats table, preserving non-zero model info on re-registration.
func MarkTemporaryChat(snapshot gemini.ConversationSnapshot, accountID string, variant string, level gemini.ThinkingLevel) {
	conversations.markTemporaryChat(snapshot, accountID, variant, level)
}

// markTemporaryChat registers a chat to be deleted from web history and persists it to the pending_chats table, preserving non-zero model info on re-registration.
func (r *conversationRegistry) markTemporaryChat(snapshot gemini.ConversationSnapshot, accountID string, variant string, level gemini.ThinkingLevel) {
	if snapshot.CID == "" {
		return
	}
	r.mu.Lock()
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
	store := r.store
	r.mu.Unlock()
	if store == nil {
		return
	}
	if err := store.SavePendingChat(context.Background(), requestdb.PendingChat{CID: snapshot.CID, Account: accountID, Mode: mode, Variant: variant, Level: int(level)}); err != nil {
		logging.Warn(accountID, "Failed to save pending temporary chat deletion", "conversation", snapshot.CID, "error", err)
	}
}

// isTemporary reports whether the session is registered as a temporary regular chat pending deletion
func (r *conversationRegistry) isTemporary(cid string) bool {
	if cid == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.temporary[cid]
	return ok
}

// hold marks a CID as in use by an active generation request and returns a release function that decrements the reference count on exit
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

// takeTemporary removes and returns chats pending deletion that are no longer continued (finished over 1 minute ago, no active requests, and no unexpired continuation entries pointing to them); when all is true, returns all of them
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

// deleteChats deletes chats from their owning accounts' web history following the web sidebar flow (GzXR5e, qWymEb, and Q4Gw3c for associated async tasks) and removes succeeded records from pending_chats; on non-shutdown errors or unready accounts, retries up to three times before keeping the record for next startup.
func deleteChats(ctx context.Context, pool *balancer.AccountPool, chats map[string]temporaryChat, retryOnFailure bool) {
	conversations.mu.Lock()
	store := conversations.store
	conversations.mu.Unlock()
	for cid, chat := range chats {
		err := errAccountNotReady
		if client := pool.Client(chat.accountID); client != nil {
			err = client.DeleteConversation(ctx, cid, chat.mode, chat.variant, chat.level)
		}
		if err != nil {
			logging.Warn(chat.accountID, "Failed to delete web chat", "conversation", cid, "error", err)
			if retryOnFailure && ctx.Err() == nil && chat.retries < 3 {
				conversations.mu.Lock()
				if _, exists := conversations.temporary[cid]; !exists {
					chat.retries++
					conversations.temporary[cid] = chat
				}
				conversations.mu.Unlock()
			}
			continue
		}
		if store != nil {
			if err := store.RemovePendingChat(ctx, cid); err != nil {
				logging.Warn(chat.accountID, "Failed to remove pending temporary chat record", "conversation", cid, "error", err)
			}
		}
		logging.Info(chat.accountID, "Deleted web chat", "conversation", cid)
	}
}

var errAccountNotReady = fmt.Errorf("account not ready")

// restorePendingChats reloads un-deleted temporary chats persisted in store so cleanup removes them once accounts are ready.
func restorePendingChats(store *requestdb.Store) {
	chats, err := store.PendingChats(context.Background())
	if err != nil {
		logging.Warn(logging.SourceService, "Failed to load pending temporary chat deletions", "error", err)
		return
	}
	conversations.mu.Lock()
	defer conversations.mu.Unlock()
	now := time.Now()
	for _, chat := range chats {
		if _, exists := conversations.temporary[chat.CID]; !exists {
			conversations.temporary[chat.CID] = temporaryChat{accountID: chat.Account, mode: chat.Mode, variant: chat.Variant, level: gemini.ThinkingLevel(chat.Level), touched: now}
		}
	}
	if len(chats) > 0 {
		logging.Info(logging.SourceService, "Restored pending temporary chat deletions", "count", len(chats))
	}
}

// CleanupTemporaryChats deletes uncontinued temporary chats from web history every minute until ctx is done
func CleanupTemporaryChats(ctx context.Context, pool *balancer.AccountPool) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			deleteChats(ctx, pool, conversations.takeTemporary(now, false), true)
		}
	}
}

// DeleteTemporaryChats deletes all temporary chats from web history on service shutdown
func DeleteTemporaryChats(ctx context.Context, pool *balancer.AccountPool) {
	deleteChats(ctx, pool, conversations.takeTemporary(time.Now(), true), false)
}

// configureCooldownStore persists account and model cooldowns to the ledger DB and restores active cooldowns from the previous run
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

// configureSessionStore persists session registrations to the ledger DB and restores unexpired sessions from the previous run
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
			accountID: session.Account, contextTokens: session.ContextTokens, toolTokens: session.ToolTokens, expiresAt: session.ExpiresAt,
			// The ledger does not store tool info. After restart, tool-less requests must match v2/v4 rather than continuing via v3 alone.
			hasTools:   isHistoryKey(session.Key),
			pendingTip: uncertainTip, // For CID entries, disk state cannot prove upstream has no cancelled turns.
		}
	}
	var bindCtx context.Context
	if len(sessions) > 0 {
		if conversations.bindCancel != nil {
			conversations.bindCancel()
		}
		bindCtx, conversations.bindCancel = context.WithCancel(context.Background())
	}
	conversations.mu.Unlock()
	if len(sessions) > 0 {
		logging.Info(logging.SourceService, "Restored sessions", "count", len(sessions))
		go bindRestoredSessions(bindCtx, pool, sessions)
	}
}

// DetachStorage clears references from the session registry and global store before closing store, preventing in-process runtime rebuilds from writing to a closed store
func DetachStorage(store *requestdb.Store) {
	if store == nil {
		return
	}
	sharedStore.CompareAndSwap(store, nil)
	conversations.mu.Lock()
	var cancel context.CancelFunc
	if conversations.store == store {
		conversations.store = nil
		cancel = conversations.bindCancel
		conversations.bindCancel = nil
	}
	conversations.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// bindRestoredSessions binds restored sessions back to their owning accounts once those accounts' clients are created, stopping when sessions expire or the runtime closes
func bindRestoredSessions(ctx context.Context, pool *balancer.AccountPool, sessions []requestdb.StoredSession) {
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
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}
}

// acquire obtains exclusive ownership of a linear session for the duration of a request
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

// continuationInputError returns an error for extended continuation inputs supplied while "Continue web session" is disabled; fields alternates input names and values, returning nil if enabled or all inputs are empty
func continuationInputError(fields ...string) error {
	if continueSession.Load() {
		return nil
	}
	for index := 0; index+1 < len(fields); index += 2 {
		if fields[index+1] != "" {
			return fmt.Errorf("%s requires web session continuation: enable \"Continue web session\" in settings (GEMINI_CONTINUE_SESSION=true), or send the full conversation on each turn", fields[index])
		}
	}
	return nil
}

// Uses an internal namespace so mutable aliases of the same name do not overwrite immutable response snapshots.
const sessionAliasPrefix = "\x1falias:"

// resolveAlias returns the key to read for this turn and the alias to update on success. Bare keys from older versions serve only as migration starting points; real CIDs always read and write under their raw key.
func (r *conversationRegistry) resolveAlias(key string) (lookup, alias string) {
	raw, isAlias := strings.CutPrefix(key, sessionAliasPrefix)
	if !isAlias {
		return key, ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if old, ok := r.states[raw]; ok && now.Before(old.expiresAt) && !strings.HasPrefix(raw, sessionAliasPrefix) {
		if old.snapshot.CID == raw {
			return raw, ""
		}
		if current, ok := r.states[key]; !ok || !now.Before(current.expiresAt) {
			return raw, key
		}
	}
	return key, key
}

// conversationKey returns the web chat continuation key for the request, or empty when web session continuation is disabled
func conversationKey(previousResponseID string, conversationID string, headerValue string) string {
	if !continueSession.Load() {
		return ""
	}
	if previousResponseID != "" {
		return previousResponseID
	}
	if conversationID != "" {
		return sessionAliasPrefix + conversationID
	}
	if headerValue != "" {
		return sessionAliasPrefix + headerValue
	}
	return ""
}
