package balancer

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

// apiKeyContextKey is the context key for the request's API key.
type apiKeyContextKey struct{}

// ContextWithAPIKey attaches the request's API key to ctx so the pool selects only from accounts bound to that key.
func ContextWithAPIKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, apiKeyContextKey{}, key)
}

// HistoryPrincipal isolates implicit history lookup by authenticated API key.
// It never returns the credential itself; requests without key auth share the
// default local namespace.
func HistoryPrincipal(ctx context.Context) string {
	key, _ := ctx.Value(apiKeyContextKey{}).(string)
	if key == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("gemini-web2api/history/v1:" + key))
	return hex.EncodeToString(sum[:])
}

// promptTokensContextKey is the context key for the request's input token count.
type promptTokensContextKey struct{}

// ContextWithPromptTokens attaches the input token count to ctx so the pool excludes accounts and guest sessions whose context window cannot fit it.
func ContextWithPromptTokens(ctx context.Context, tokens *atomic.Int64) context.Context {
	return context.WithValue(ctx, promptTokensContextKey{}, tokens)
}

// SetAPIKeyAccounts configures allowed account IDs per API key; unlisted keys may use all accounts.
func (p *AccountPool) SetAPIKeyAccounts(accounts map[string][]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.apiKeyAccounts = maps.Clone(accounts)
	p.notifyLocked()
}

// scopeExcluded returns excluded combined with accounts outside the request scope (pinned request account, or API key, model bindings, and context window capacity).
func (p *AccountPool) scopeExcluded(ctx context.Context, modelID string, excluded map[string]struct{}) map[string]struct{} {
	key, _ := ctx.Value(apiKeyContextKey{}).(string)
	p.mu.Lock()
	defer p.mu.Unlock()
	if requested := requestAccount(ctx); requested != "" {
		result := maps.Clone(excluded)
		if result == nil {
			result = make(map[string]struct{})
		}
		for _, entry := range p.entries {
			if entry.AccountID != requested {
				result[entry.AccountID] = struct{}{}
			}
		}
		return result
	}
	keyScope, keyBound := p.apiKeyAccounts[key]
	keyBound = keyBound && key != ""
	modelScope, modelBound := p.modelBinding(modelID)
	var tokens int64
	if value, ok := ctx.Value(promptTokensContextKey{}).(*atomic.Int64); ok && value != nil {
		tokens = value.Load()
	}
	if !keyBound && !modelBound && tokens == 0 {
		return excluded
	}
	result := maps.Clone(excluded)
	if result == nil {
		result = make(map[string]struct{})
	}
	for _, entry := range p.entries {
		narrow := entry.Client != nil && entry.Client.ContextWindow() > 0 && int64(entry.Client.ContextWindow()) < tokens
		if keyBound && !slices.Contains(keyScope, entry.AccountID) || modelBound && !slices.Contains(modelScope, entry.AccountID) || narrow {
			result[entry.AccountID] = struct{}{}
		}
	}
	return result
}

// AllowsAccountForModel reports whether accountID is permitted by the request context and target model bindings.
func (p *AccountPool) AllowsAccountForModel(ctx context.Context, accountID string, modelID string) bool {
	var key string
	if ctx != nil {
		key, _ = ctx.Value(apiKeyContextKey{}).(string)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if keyScope, keyBound := p.apiKeyAccounts[key]; keyBound && key != "" && !slices.Contains(keyScope, accountID) {
		return false
	}
	if modelScope, modelBound := p.modelBinding(modelID); modelBound && !slices.Contains(modelScope, accountID) {
		return false
	}
	return true
}

// SetModelAccounts configures allowed account IDs per model; unlisted models may use all accounts.
func (p *AccountPool) SetModelAccounts(accounts map[string][]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.modelAccounts = make(map[string][]string, len(accounts))
	for model, ids := range accounts {
		p.modelAccounts[gemini.NormalizeModelID(model)] = ids
	}
	p.notifyLocked()
}

// modelBinding returns the accounts bound to modelID after canonicalizing both configured and requested model IDs; caller holds p.mu.
func (p *AccountPool) modelBinding(modelID string) ([]string, bool) {
	current := gemini.CanonicalModelID(modelID)
	for model, ids := range p.modelAccounts {
		if gemini.CanonicalModelID(model) == current {
			return ids, true
		}
	}
	return nil, false
}

// SetAccountOrder sets the priority order of account IDs for fill-first routing; unlisted accounts follow in registration order.
func (p *AccountPool) SetAccountOrder(accountIDs []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.order = slices.Clone(accountIDs)
	p.sortLocked()
	p.notifyLocked()
}

// sortLocked sorts entries by p.order and then registration order; caller holds p.mu.
func (p *AccountPool) sortLocked() {
	rank := func(entry *accountEntry) int {
		if index := slices.Index(p.order, entry.AccountID); index >= 0 {
			return index
		}
		return len(p.order)
	}
	slices.SortFunc(p.entries, func(left, right *accountEntry) int {
		return cmp.Or(rank(left)-rank(right), left.registered-right.registered)
	})
}

// TryAcquireIdle immediately acquires a request slot on an unexcluded, schedulable account with no in-flight requests, returning nil if none is available.
func (p *AccountPool) TryAcquireIdle(ctx context.Context, modelID string, excludedAccountIDs map[string]struct{}) (*gemini.Client, string, func()) {
	outside := p.scopeExcluded(ctx, modelID, nil)
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for _, entry := range p.entries {
		_, excluded := excludedAccountIDs[entry.AccountID]
		_, out := outside[entry.AccountID]
		if excluded || out || entry.guest() || !p.schedulable(entry, now, modelID) || entry.Client.Pending() > 0 {
			continue
		}
		if release, ok := entry.Client.TryAcquireRequest(); ok {
			entry.LastUsed = now
			syncUsageDispatches(entry)
			entry.dispatches++
			return entry.Client, entry.AccountID, release
		}
	}
	return nil, "", nil
}
