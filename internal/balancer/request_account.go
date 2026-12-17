package balancer

import (
	"context"
	"slices"
)

// requestAccountContextKey is the context key for the explicitly requested account.
type requestAccountContextKey struct{}

// ContextWithAccount returns a context pinned to the specified account ID so the pool selects only that account.
func ContextWithAccount(ctx context.Context, accountID string) context.Context {
	return context.WithValue(ctx, requestAccountContextKey{}, accountID)
}

// requestAccount returns the account specified by the request, or empty if none.
func requestAccount(ctx context.Context) string {
	accountID, _ := ctx.Value(requestAccountContextKey{}).(string)
	return accountID
}

// AccountAllowed reports whether the account exists and whether the request's API key is permitted to use it.
func (p *AccountPool) AccountAllowed(ctx context.Context, accountID string) (exists bool, allowed bool) {
	key, _ := ctx.Value(apiKeyContextKey{}).(string)
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entry(accountID)
	if entry == nil || entry.guest() {
		return false, false
	}
	scope, bound := p.apiKeyAccounts[key]
	return true, !bound || key == "" || slices.Contains(scope, accountID)
}
