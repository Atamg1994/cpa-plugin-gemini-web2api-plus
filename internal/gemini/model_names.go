package gemini

import (
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// DefaultModelID is the public model ID that resolves to each account's official default model.
const DefaultModelID = "gemini-default"

// CatalogEntry holds the public ID and model hash at a position key in an account's catalog; Alternate is the other ID when the position alternates between two names.
type CatalogEntry struct {
	Position  string `json:"position"`
	ID        string `json:"id"`
	Hash      string `json:"hash,omitempty"`
	Alternate string `json:"alternate,omitempty"`
}

// AccountCatalog records an account's most recently observed catalog: tier, entries by position key, and locked public IDs.
type AccountCatalog struct {
	Tier    string         `json:"tier"`
	Entries []CatalogEntry `json:"entries"`
	Locked  []string       `json:"locked,omitempty"`
}

// ModelRename records a rename where a position's public ID changed while its model hash stayed the same.
type ModelRename struct {
	Current string `json:"current"`
	Hash    string `json:"hash"`
}

// ModelNameStore persists public ID rename records and each account's most recently observed catalog.
type ModelNameStore interface {
	LoadModelNames() (renames map[string]ModelRename, catalogs map[string]AccountCatalog, err error)
	SaveModelNames(accountID string, catalog AccountCatalog, renames map[string]ModelRename) error
}

// modelNames holds in-process rename records (old ID to current ID and model hash) and each account's most recently observed catalog.
var modelNames struct {
	sync.RWMutex
	renames  map[string]ModelRename
	catalogs map[string]AccountCatalog
	store    ModelNameStore
}

// LoadModelNames loads rename records with model hashes and recent per-account catalogs from store, and persists subsequent catalog observations back to store.
func LoadModelNames(store ModelNameStore) error {
	loaded, catalogs, err := store.LoadModelNames()
	if err != nil {
		return err
	}
	renames := make(map[string]ModelRename, len(loaded))
	for old, rename := range loaded {
		if rename.Current != "" && rename.Hash != "" {
			renames[old] = rename
		}
	}
	modelNames.Lock()
	defer modelNames.Unlock()
	modelNames.renames, modelNames.catalogs, modelNames.store = renames, catalogs, store
	return nil
}

// DetachModelNameStore clears the reference to store before closing it, preventing an in-process runtime rebuild from writing to a closed store.
func DetachModelNameStore(store ModelNameStore) {
	if store == nil {
		return
	}
	modelNames.Lock()
	if modelNames.store == store {
		modelNames.store = nil
	}
	modelNames.Unlock()
}

// NormalizeModelID trims whitespace, strips Gemini API's models/ prefix, the community google/ prefix, and Claude Code's [1m] 1M-context suffix, and lowercases the model ID.
func NormalizeModelID(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.TrimSuffix(value, "[1m]")
	value = strings.TrimPrefix(value, "models/")
	return strings.TrimPrefix(value, "google/")
}

// CanonicalModelID returns the normalized model ID, mapped to its current ID if a rename record exists.
func CanonicalModelID(value string) string {
	id := NormalizeModelID(value)
	if rename, ok := renamedModel(id); ok {
		return rename.Current
	}
	return id
}

// renamedModel returns the current ID and model hash for a renamed old ID.
func renamedModel(id string) (ModelRename, bool) {
	modelNames.RLock()
	defer modelNames.RUnlock()
	rename, ok := modelNames.renames[id]
	return rename, ok
}

// alternateModel returns the current ID alternating at the same position as id in the account's most recently observed catalog.
func alternateModel(accountID, id string) (string, bool) {
	id = NormalizeModelID(id)
	modelNames.RLock()
	defer modelNames.RUnlock()
	for _, entry := range modelNames.catalogs[accountID].Entries {
		if entry.Alternate == id && entry.Hash != "" {
			return entry.ID, true
		}
	}
	return "", false
}

// ModelRenames returns a copy of rename records keyed by old ID with current ID and model hash.
func ModelRenames() map[string]ModelRename {
	modelNames.RLock()
	defer modelNames.RUnlock()
	return maps.Clone(modelNames.renames)
}

// AccountCatalogs returns a copy of each account's most recently observed catalog.
func AccountCatalogs() map[string]AccountCatalog {
	modelNames.RLock()
	defer modelNames.RUnlock()
	return maps.Clone(modelNames.catalogs)
}

// ObserveCatalog passes the account's current catalog and tier to observeCatalog; no-op before initialization.
func (c *Client) ObserveCatalog() {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return
	}
	observeCatalog(c.accountID, c.tierFor(bootstrap), bootstrap.Catalog)
}

// observeCatalog records an account's observed catalog: comparing against the previous catalog at the same tier, if a position key keeps the same hash while its ID changes from A to B (with A absent from the new catalog and B absent from the old), it records a rename and updates any existing same-hash renames pointing to A to point to B; if B already has a same-hash rename to A, the catalog is alternating between two names so A is recorded as the position's Alternate ID instead; finally saves the current catalog.
func observeCatalog(accountID, tier string, catalog ModelCatalog) {
	current := AccountCatalog{Tier: tier, Locked: slices.Clone(catalog.locked)}
	ids := make(map[string]bool)
	for _, model := range catalog.models {
		if model.Position == "" || model.Gem != "" {
			continue
		}
		id := strings.ToLower(model.ID)
		current.Entries = append(current.Entries, CatalogEntry{Position: model.Position, ID: id, Hash: model.Hash})
		ids[id] = true
	}
	modelNames.Lock()
	defer modelNames.Unlock()
	if modelNames.renames == nil {
		modelNames.renames = make(map[string]ModelRename)
	}
	if modelNames.catalogs == nil {
		modelNames.catalogs = make(map[string]AccountCatalog)
	}
	previous, seen := modelNames.catalogs[accountID]
	if seen && previous.Tier == tier {
		previousIDs := make(map[string]bool)
		for _, entry := range previous.Entries {
			previousIDs[entry.ID] = true
		}
		for _, entry := range previous.Entries {
			index := slices.IndexFunc(current.Entries, func(next CatalogEntry) bool { return next.Position == entry.Position })
			if index < 0 {
				continue
			}
			next := current.Entries[index]
			if next.ID == entry.ID {
				if entry.Hash != "" && entry.Hash == next.Hash {
					current.Entries[index].Alternate = entry.Alternate
				}
				continue
			}
			if entry.Hash == "" || next.Hash == "" || entry.Hash != next.Hash {
				continue
			}
			existing := modelNames.renames[entry.ID]
			reverse := modelNames.renames[next.ID]
			switch {
			case ids[entry.ID] || previousIDs[next.ID] || existing.Current == next.ID && existing.Hash == next.Hash:
				continue
			case reverse.Current == entry.ID && reverse.Hash == next.Hash:
				current.Entries[index].Alternate = entry.ID
				continue
			}
			for old, rename := range modelNames.renames {
				if rename.Current == entry.ID && rename.Hash == entry.Hash {
					modelNames.renames[old] = ModelRename{Current: next.ID, Hash: next.Hash}
				}
			}
			modelNames.renames[entry.ID] = ModelRename{Current: next.ID, Hash: next.Hash}
			delete(modelNames.renames, next.ID)
			logging.Info(accountID, "model renamed", "old_id", entry.ID, "new_id", next.ID, "hash", next.Hash)
		}
	}
	modelNames.catalogs[accountID] = current
	if modelNames.store != nil {
		if err := modelNames.store.SaveModelNames(accountID, current, modelNames.renames); err != nil {
			logging.Warn(accountID, "failed to save model catalog and rename records", "error", err)
		}
	}
}
