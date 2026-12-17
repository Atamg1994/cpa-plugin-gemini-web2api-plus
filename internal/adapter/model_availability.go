package adapter

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/config"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/gin-gonic/gin"
)

// modelRecoveryWindow is how long requests queue when all accounts are cooling down: waits if the earliest account recovers within this window, otherwise returns 429
const modelRecoveryWindow = time.Minute

// errCatalogNotReady is returned when no account or guest session has a model catalog ready
var errCatalogNotReady = &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: "Account and guest session model catalogs are not ready yet; please retry shortly"}

// hiddenModelError returns a 403 error if the model is disabled in settings for the public API, or nil otherwise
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

// modelKnown validates whether a model is recognized: 403 if disabled in settings, 503 if no catalogs exist or some accounts are still loading catalogs, 403 if restricted to a higher subscription tier, or 404 otherwise
func modelKnown(pool *balancer.AccountPool, modelName string) error {
	if err := hiddenModelError(pool, modelName); err != nil {
		return err
	}
	availability := pool.ModelAvailability(context.Background(), config.MapModel(modelName))
	if availability.Known {
		return nil
	}
	if !availability.Catalog || len(availability.Pending) > 0 {
		return catalogError(modelName, availability, "")
	}
	if err := tierError(pool, modelName); err != nil {
		return err
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusNotFound, Message: modelNotFoundMessage(pool, modelName)}
}

// tierError returns a 403 error when a model is only available on a higher subscription tier (locked upgrade item or seen only in other-tier catalogs), or nil otherwise
func tierError(pool *balancer.AccountPool, modelName string) error {
	id := gemini.CanonicalModelID(config.MapModel(modelName))
	catalogs := gemini.AccountCatalogs()
	counts := make(map[string]int)
	for _, account := range pool.Status().Accounts {
		if catalog, ok := catalogs[account.AccountID]; ok {
			counts[cmp.Or(catalog.Tier, "guest")]++
		}
	}
	var current []string
	for _, tier := range slices.Sorted(maps.Keys(counts)) {
		current = append(current, fmt.Sprintf("%s (%d)", tier, counts[tier]))
	}
	locked := false
	var required []string
	for _, account := range slices.Sorted(maps.Keys(catalogs)) {
		catalog := catalogs[account]
		tier := cmp.Or(catalog.Tier, "guest")
		locked = locked || slices.Contains(catalog.Locked, id)
		if slices.ContainsFunc(catalog.Entries, func(entry gemini.CatalogEntry) bool { return entry.ID == id }) && !slices.Contains(required, tier) {
			required = append(required, tier)
		}
	}
	switch {
	case len(required) > 0:
		return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Model %q requires an account on tier %s; current account tiers: %s", modelName, strings.Join(required, ", "), strings.Join(current, ", "))}
	case locked:
		return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("Model %q requires a higher subscription tier (shown as an upgrade option on current accounts); current account tiers: %s", modelName, strings.Join(current, ", "))}
	}
	return nil
}

// catalogError returns an error describing why a model is unrecognized based on catalog state, nil if known, or 404 with notFound if absent from all loaded catalogs
func catalogError(modelName string, availability balancer.ModelAvailability, notFound string) error {
	switch {
	case availability.Known:
		return nil
	case !availability.Catalog:
		return errCatalogNotReady
	case len(availability.Pending) > 0:
		return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: fmt.Sprintf("Model %q is not in loaded catalogs; accounts still loading catalogs: %s", modelName, strings.Join(availability.Pending, "; "))}
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusNotFound, Message: notFound}
}

// cooldownError returns a 429 error when all accounts supporting the model are cooling down
func cooldownError(modelName string, wait time.Duration, reasons []string) error {
	message := fmt.Sprintf("All accounts for model %q are cooling down; recovers in %s", modelName, wait.Round(time.Second))
	if len(reasons) > 0 {
		message += ": " + strings.Join(reasons, "; ")
	}
	return &gemini.ProtocolError{HTTPStatus: http.StatusTooManyRequests, Message: message}
}

// noAccountError returns 429 with recovery time when all accounts are cooling down, or a retryable 503 otherwise
func noAccountError(ctx context.Context, pool *balancer.AccountPool, modelName string) error {
	recoverAt := pool.RetryAfter(ctx, modelName)
	if recoverAt.IsZero() {
		return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: "No accounts available", Retryable: true}
	}
	return cooldownError(modelName, time.Until(recoverAt), pool.ModelAvailability(ctx, modelName).Reasons)
}

// awaitModel checks whether a model can be scheduled: validates via modelKnown, returns 503 with reasons if unready, waits if all accounts are cooling down within modelRecoveryWindow, or returns 429 otherwise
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
			if err := modelKnown(pool, modelName); err != nil {
				return err
			}
			return catalogError(modelName, availability, fmt.Sprintf("Model %q is not in the catalog of accounts bound to this API key", modelName))
		}
		recoverAt := pool.RetryAfter(c.Request.Context(), modelID)
		if recoverAt.IsZero() {
			return &gemini.ProtocolError{HTTPStatus: http.StatusServiceUnavailable, Message: fmt.Sprintf("No accounts currently available for model %q: %s", modelName, strings.Join(availability.Reasons, "; "))}
		}
		wait := time.Until(recoverAt)
		if wait > modelRecoveryWindow {
			return cooldownError(modelName, wait, availability.Reasons)
		}
		timer := time.NewTimer(wait)
		select {
		case <-c.Request.Context().Done():
			timer.Stop()
			return &gemini.ProtocolError{HTTPStatus: logging.StatusClientClosed, Message: "Client disconnected while waiting for account recovery"}
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}
