package balancer

import (
	"errors"
	"slices"
)

// ErrAccountNotFound indicates the account does not exist in the pool.
var ErrAccountNotFound = errors.New("account not found")

// ClearCooldown clears a cooldown for an account and persists cooldown records; an empty model clears the account-level cooldown, otherwise the model-specific cooldown.
func (p *AccountPool) ClearCooldown(accountID string, model string) error {
	p.mu.Lock()
	entry := p.entry(accountID)
	if entry == nil {
		p.mu.Unlock()
		return ErrAccountNotFound
	}
	if model == "" {
		entry.Cooldown = cooldown{}
	} else {
		entry.deleteModelCooldown(model)
	}
	target := entry.cooldownModelKey(model)
	if remaining := slices.DeleteFunc(p.restored[accountID], func(value Cooldown) bool {
		return entry.cooldownModelKey(value.Model) == target
	}); len(remaining) > 0 {
		p.restored[accountID] = remaining
	} else {
		delete(p.restored, accountID)
	}
	p.notifyLocked()
	p.mu.Unlock()
	p.persistCooldowns()
	return nil
}
