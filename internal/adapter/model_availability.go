package adapter

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/gin-gonic/gin"
)

// modelRecoveryWindow is the queue wait limit when all accounts are in cooldown: wait if the earliest account recovers within this duration, otherwise return 429
const modelRecoveryWindow = time.Minute

func recoveryWindow(pool *balancer.AccountPool) time.Duration {
	return max(modelRecoveryWindow, pool.CooldownDuration())
}

// errCatalogNotReady indicates that no accounts are ready or have loaded a model catalog yet
var errCatalogNotReady = &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: "No model catalog is ready yet: accounts and the guest session are still loading"}

var localMCPReasonFn atomic.Pointer[func() (int, string)]

// SetLocalMCPReason registers the callback reporting HTTP status and reason when a -local model is unavailable.
func SetLocalMCPReason(fn func() (int, string)) {
	if fn == nil {
		localMCPReasonFn.Store(nil)
		return
	}
	localMCPReasonFn.Store(&fn)
}

// localModelError returns an informative error when a requested -task-local model has an eligible base Task model but is currently unavailable; non-Task -local names return nil to fall through to 404.
func localModelError(ctx context.Context, pool *balancer.AccountPool, modelName string) error {
	id := gemini.NormalizeModelID(config.MapModel(modelName))
	if !strings.HasSuffix(id, gemini.LocalModelSuffix) {
		return nil
	}
	base := strings.TrimSuffix(id, gemini.LocalModelSuffix)
	if base == "" {
		return nil
	}
	if !pool.ModelAvailability(ctx, base).Known {
		return nil
	}
	derivable := false
	for _, account := range pool.CatalogAccountsFor(ctx) {
		model, err := account.Client.ResolveModel(base)
		if err != nil {
			continue
		}
		if model.Gem == "" && !model.TemporaryChat && model.Feature == gemini.FeatureTask {
			derivable = true
			break
		}
	}
	if !derivable {
		return nil
	}
	if fn := localMCPReasonFn.Load(); fn != nil {
		if status, reason := (*fn)(); reason != "" {
			return &gemini.ProtocolError{HTTPStatus: status, Message: fmt.Sprintf("Model %q is unavailable: %s", modelName, reason)}
		}
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusBadRequest, Message: fmt.Sprintf("Model %q is unavailable: local MCP tools are disabled", modelName)}
}

// hiddenModelError returns a 403 error if the model is disabled in settings for public APIs, or nil otherwise
func hiddenModelError(pool *balancer.AccountPool, modelName string) error {
	rawID := gemini.NormalizeModelID(modelName)
	mapped := config.MapModel(modelName)
	mappedID := gemini.NormalizeModelID(mapped)
	if config.IsModelHidden(rawID, false) || config.IsModelHidden(mappedID, false) {
		return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Model %q is disabled in settings and not exposed in the API", modelName)}
	}
	hidden := false
	for _, account := range pool.CatalogAccounts() {
		model, err := account.Client.ResolveModel(mapped)
		if err != nil {
			continue
		}
		if !config.IsModelHidden(model.ID, model.PredefinedGem) {
			return nil
		}
		hidden = true
	}
	if hidden {
		return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Model %q is disabled in settings and not exposed in the API", modelName)}
	}
	return nil
}

// modelKnown checks whether a model is recognized: 403 if disabled in settings or disjoint from the request's account scope, 503 if no catalog exists yet or pending accounts have not loaded catalogs, 403 if available only on a higher subscription tier, and 404 otherwise
func modelKnown(ctx context.Context, pool *balancer.AccountPool, modelName string) error {
	if err := hiddenModelError(pool, modelName); err != nil {
		return err
	}
	availability := pool.ModelAvailability(ctx, config.MapModel(modelName))
	if availability.Known {
		return nil
	}
	if !availability.Catalog && availability.Scoped == 0 {
		keyScope := pool.ModelAvailability(ctx, "")
		if keyScope.Scoped > 0 {
			return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Accounts bound to model %q are outside the available accounts for this request", modelName)}
		}
		if len(keyScope.Pending) > 0 {
			keyScope.Known = false
			return catalogError(modelName, keyScope, "")
		}
		return errCatalogNotReady
	}
	if !availability.Catalog || len(availability.Pending) > 0 {
		return catalogError(modelName, availability, "")
	}
	if err := tierError(ctx, pool, modelName); err != nil {
		return err
	}
	if err := localModelError(ctx, pool, modelName); err != nil {
		return err
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusNotFound, Message: modelNotFoundMessage(ctx, pool, modelName)}
}

// tierError returns a 403 error when a model is only available on a higher subscription tier: either locked as an upgrade in the scoped accounts' catalogs or seen only in out-of-scope accounts of another tier; returns nil otherwise
func tierError(ctx context.Context, pool *balancer.AccountPool, modelName string) error {
	id := gemini.ModelGroup(config.MapModel(modelName))
	catalogs := gemini.AccountCatalogs()
	counts := make(map[string]int)
	scoped := make(map[string]bool)
	for _, account := range pool.CatalogAccountsFor(ctx) {
		scoped[account.ID] = true
		if catalog, ok := catalogs[account.ID]; ok {
			counts[cmp.Or(catalog.Tier, "guest")]++
		}
	}
	var current []string
	for _, tier := range slices.Sorted(maps.Keys(counts)) {
		current = append(current, fmt.Sprintf("%s: %d", tier, counts[tier]))
	}
	locked := false
	var required []string
	for _, account := range slices.Sorted(maps.Keys(catalogs)) {
		catalog := catalogs[account]
		tier := cmp.Or(catalog.Tier, "guest")
		if scoped[account] {
			locked = locked || slices.ContainsFunc(catalog.Locked, func(lockedID string) bool { return gemini.ModelGroup(lockedID) == id })
		}
		if _, sameTier := counts[tier]; sameTier {
			continue
		}
		if slices.ContainsFunc(catalog.Entries, func(entry gemini.CatalogEntry) bool { return gemini.ModelGroup(entry.ID) == id }) && !slices.Contains(required, tier) {
			required = append(required, tier)
		}
	}
	switch {
	case len(required) > 0:
		return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Model %q requires an account on subscription tier %s (current account tiers: %s)", modelName, strings.Join(required, ", "), strings.Join(current, ", "))}
	case locked:
		return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Model %q requires a higher subscription tier and is shown as an upgrade on the current account (current account tiers: %s)", modelName, strings.Join(current, ", "))}
	}
	return nil
}

// catalogError returns an error describing why the model could not be recognized from catalogs, nil if recognized, or 404 with notFound if no loaded catalog contains it
func catalogError(modelName string, availability balancer.ModelAvailability, notFound string) error {
	switch {
	case availability.Known:
		return nil
	case !availability.Catalog:
		return errCatalogNotReady
	case len(availability.Pending) > 0:
		return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: fmt.Sprintf("Model %q is not in the model catalogs read so far; %s not loaded the catalog yet (%s)", modelName, accountCount(len(availability.Pending), "has", "have"), strings.Join(slices.Compact(slices.Sorted(slices.Values(availability.PendingStates))), ", "))}
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusNotFound, Message: notFound}
}

// accountCount returns the English phrase "n account(s) <verb>", with single and plural as the verb forms
func accountCount(n int, single string, plural string) string {
	if n == 1 {
		return "1 account " + single
	}
	return fmt.Sprintf("%d accounts %s", n, plural)
}

// withCauses appends public causes in parentheses to message
func withCauses(message string, causes []string) string {
	if len(causes) == 0 {
		return message
	}
	return message + " (" + strings.Join(causes, "; ") + ")"
}

// cooldownError returns a 429 error when all accounts supporting the model are cooling down; the recovery time is communicated only via Retry-After and the trailing retry message
func cooldownError(modelName string, causes []string) error {
	return &gemini.ProtocolError{HTTPStatus: http.StatusTooManyRequests, Message: withCauses(fmt.Sprintf("Rate limit exceeded: every Gemini Web account that serves model %q is cooling down", modelName), causes)}
}

// noAccountError returns an error when no account is available: 429 if all are cooling down, otherwise a retryable 503
func noAccountError(ctx context.Context, pool *balancer.AccountPool, modelName string) error {
	if pool.RetryAfter(ctx, modelName).IsZero() {
		return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: "No Gemini Web account is available", Retryable: true}
	}
	return cooldownError(modelName, pool.ModelAvailability(ctx, modelName).Causes)
}

// awaitModel waits or returns an error before scheduling a model: delegates hidden or unrecognized models to modelKnown, returns 503 with causes if all supporting accounts are unready, and waits if all are in cooldown and the earliest recovers within modelRecoveryWindow (otherwise 429)
func awaitModel(c *gin.Context, pool *balancer.AccountPool, modelName string) error {
	if err := hiddenModelError(pool, modelName); err != nil {
		return err
	}
	modelID := config.MapModel(modelName)
	for {
		changed := pool.Changed()
		availability := pool.ModelAvailability(c.Request.Context(), modelID)
		switch {
		case availability.Ready:
			return nil
		case !availability.Catalog || !availability.Known:
			if err := modelKnown(c.Request.Context(), pool, modelName); err != nil {
				return err
			}
			return catalogError(modelName, availability, fmt.Sprintf("Model %q is not in the model catalogs of accounts bound to the current API key", modelName))
		}
		recoverAt := pool.RetryAfter(c.Request.Context(), modelID)
		if recoverAt.IsZero() {
			return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: withCauses(fmt.Sprintf("No Gemini Web account can serve model %q right now", modelName), availability.Causes)}
		}
		wait := time.Until(recoverAt)
		if wait > recoveryWindow(pool) {
			return cooldownError(modelName, availability.Causes)
		}
		if wait < 100*time.Millisecond {
			wait = 100 * time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-c.Request.Context().Done():
			timer.Stop()
			return &gemini.ProtocolError{HTTPStatus: logging.StatusClientClosed, Message: "Client disconnected while waiting for an account to recover"}
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}
