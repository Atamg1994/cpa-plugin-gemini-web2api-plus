package gemini

import (
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// DefaultModelID is the public model ID resolved to each account's official default model.
const DefaultModelID = "gemini-default"

// CatalogEntry records the public model ID and hash at a position key in an account catalog.
type CatalogEntry struct {
	Position string `json:"position"`
	ID       string `json:"id"`
	Hash     string `json:"hash,omitempty"`
}

// AccountCatalog records an account's most recently fetched catalog: tier, position entries, locked IDs, and the last temporary-chat reported model name.
type AccountCatalog struct {
	Tier           string         `json:"tier"`
	Entries        []CatalogEntry `json:"entries"`
	Locked         []string       `json:"locked,omitempty"`
	TemporaryModel string         `json:"temporary_model,omitempty"`
}

// ModelRename records a rename where a position's model hash stayed identical across same-tier catalogs while its public ID changed; Current is the active ID.
type ModelRename struct {
	Current string `json:"current"`
}

// ModelNameStore persists public ID rename mappings and each account's latest catalog snapshot.
type ModelNameStore interface {
	LoadModelNames() (renames map[string]ModelRename, catalogs map[string]AccountCatalog, err error)
	SaveModelNames(accountID string, catalog AccountCatalog, renames map[string]ModelRename) error
}

// modelNames holds in-memory rename mappings (old ID -> current ID), each account's latest catalog, and derived same-model equivalence groups.
var modelNames struct {
	sync.RWMutex
	renames  map[string]ModelRename
	catalogs map[string]AccountCatalog
	// groups maps each public ID to all sorted equivalent IDs across rename pairs and matching tier+position+hash entries.
	groups map[string][]string
	store  ModelNameStore
}

// LoadModelNames loads rename mappings and account catalogs from store and persists subsequent catalog observations back to store.
func LoadModelNames(store ModelNameStore) error {
	loaded, catalogs, err := store.LoadModelNames()
	if err != nil {
		return err
	}
	renames := make(map[string]ModelRename, len(loaded))
	for old, rename := range loaded {
		if rename.Current != "" {
			renames[old] = rename
		}
	}
	modelNames.Lock()
	defer modelNames.Unlock()
	modelNames.renames, modelNames.catalogs, modelNames.store = renames, catalogs, store
	rebuildGroups()
	return nil
}

// DetachModelNameStore clears the persisted model-name store reference if it matches store.
func DetachModelNameStore(store ModelNameStore) {
	if store == nil {
		return
	}
	modelNames.Lock()
	defer modelNames.Unlock()
	if modelNames.store == store {
		modelNames.store = nil
	}
}

// rebuildGroups recomputes modelNames.groups from modelNames.renames and modelNames.catalogs.
// Caller must hold modelNames write lock.
func rebuildGroups() {
	parent := make(map[string]string)
	var find func(string) string
	find = func(id string) string {
		if parent[id] == "" || parent[id] == id {
			parent[id] = id
			return id
		}
		root := find(parent[id])
		parent[id] = root
		return root
	}
	union := func(a, b string) {
		ra, rb := find(a), find(b)
		if ra != rb {
			parent[max(ra, rb)] = min(ra, rb)
		}
	}
	for old, rename := range modelNames.renames {
		union(old, rename.Current)
	}
	first := make(map[string]string)
	for _, catalog := range modelNames.catalogs {
		for _, entry := range catalog.Entries {
			if entry.Hash == "" {
				continue
			}
			key := catalog.Tier + "\x00" + entry.Position + "\x00" + entry.Hash
			if seen, ok := first[key]; ok {
				union(seen, entry.ID)
			} else {
				first[key] = entry.ID
			}
		}
	}
	members := make(map[string][]string)
	for id := range parent {
		root := find(id)
		members[root] = append(members[root], id)
	}
	modelNames.groups = make(map[string][]string)
	for _, ids := range members {
		if len(ids) < 2 {
			continue
		}
		slices.Sort(ids)
		for _, id := range ids {
			modelNames.groups[id] = ids
		}
	}
}

// NormalizeModelID trims whitespace, strips the Gemini API models/ prefix, the google/ prefix, and Claude Code's [1m] suffix, and lowercases the ID.
func NormalizeModelID(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.TrimSuffix(value, "[1m]")
	value = strings.TrimPrefix(value, "models/")
	return strings.TrimPrefix(value, "google/")
}

// CanonicalModelID returns the normalized model ID, resolved to its current ID when renamed.
func CanonicalModelID(value string) string {
	id := NormalizeModelID(value)
	if rename, ok := renamedModel(id); ok {
		return rename.Current
	}
	return id
}

// SameModelIDs returns all sorted public IDs referring to the same underlying model as value (always including itself).
func SameModelIDs(value string) []string {
	id := NormalizeModelID(value)
	modelNames.RLock()
	defer modelNames.RUnlock()
	if ids, ok := modelNames.groups[id]; ok {
		return slices.Clone(ids)
	}
	return []string{id}
}

// ModelGroup returns the canonical group identifier for value (the lexicographically smallest ID in SameModelIDs).
func ModelGroup(value string) string {
	return SameModelIDs(value)[0]
}

// renamedModel returns the rename record for an old model ID if present.
func renamedModel(id string) (ModelRename, bool) {
	modelNames.RLock()
	defer modelNames.RUnlock()
	rename, ok := modelNames.renames[id]
	return rename, ok
}

// ModelRenames returns a copy of rename mappings keyed by old model ID.
func ModelRenames() map[string]ModelRename {
	modelNames.RLock()
	defer modelNames.RUnlock()
	return maps.Clone(modelNames.renames)
}

// AccountCatalogs returns a copy of each account's latest recorded catalog.
func AccountCatalogs() map[string]AccountCatalog {
	modelNames.RLock()
	defer modelNames.RUnlock()
	return maps.Clone(modelNames.catalogs)
}

// ObserveCatalog records the client's current catalog and tier when already initialized.
func (c *Client) ObserveCatalog() {
	bootstrap, err := c.bootstrapSnapshot()
	if err != nil {
		return
	}
	observeCatalog(c.accountID, c.tierFor(bootstrap), bootstrap.Catalog)
}

// RememberedTemporaryModel returns the last persisted temporary-chat model name for accountID, or empty if none.
func RememberedTemporaryModel(accountID string) string {
	modelNames.RLock()
	defer modelNames.RUnlock()
	return modelNames.catalogs[accountID].TemporaryModel
}

// SaveTemporaryModel records and persists the model name reported by temporary-chat responses for accountID.
func SaveTemporaryModel(accountID, name string) {
	name = strings.TrimSpace(name)
	if accountID == "" || name == "" {
		return
	}
	modelNames.Lock()
	if modelNames.renames == nil {
		modelNames.renames = make(map[string]ModelRename)
	}
	if modelNames.catalogs == nil {
		modelNames.catalogs = make(map[string]AccountCatalog)
	}
	current := modelNames.catalogs[accountID]
	if current.TemporaryModel == name {
		modelNames.Unlock()
		return
	}
	current.TemporaryModel = name
	modelNames.catalogs[accountID] = current
	store := modelNames.store
	var renamesSnap map[string]ModelRename
	if store != nil {
		renamesSnap = maps.Clone(modelNames.renames)
	}
	modelNames.Unlock()
	if store != nil {
		if err := store.SaveModelNames(accountID, current, renamesSnap); err != nil {
			logging.Warn(accountID, "failed to save model catalog and rename mappings", "error", err)
		}
	}
}

// observeCatalog records an account's observed catalog and updates rename mappings and same-model groups.
// Renames are only recorded when comparing same-tier catalogs at identical position+hash with disjoint old/new IDs.
func observeCatalog(accountID, tier string, catalog ModelCatalog) {
	current := AccountCatalog{Tier: tier, Locked: slices.Clone(catalog.locked)}
	ids := make(map[string]bool)
	for _, model := range catalog.models {
		if model.Position == "" || model.Gem != "" || model.TemporaryChat {
			continue
		}
		id := strings.ToLower(model.ID)
		current.Entries = append(current.Entries, CatalogEntry{Position: model.Position, ID: id, Hash: model.Hash})
		ids[id] = true
	}
	modelNames.Lock()
	if modelNames.renames == nil {
		modelNames.renames = make(map[string]ModelRename)
	}
	if modelNames.catalogs == nil {
		modelNames.catalogs = make(map[string]AccountCatalog)
	}
	if previous, seen := modelNames.catalogs[accountID]; seen {
		current.TemporaryModel = previous.TemporaryModel
		if previous.Tier == tier {
			recordRenames(accountID, previous, current, ids)
		}
	}
	modelNames.catalogs[accountID] = current
	rebuildGroups()
	store := modelNames.store
	var renamesSnap map[string]ModelRename
	if store != nil {
		renamesSnap = maps.Clone(modelNames.renames)
	}
	modelNames.Unlock()
	if store != nil {
		if err := store.SaveModelNames(accountID, current, renamesSnap); err != nil {
			logging.Warn(accountID, "failed to save model catalog and rename mappings", "error", err)
		}
	}
}

// recordRenames compares previous and current catalogs for an account and updates rename mappings in modelNames.
// Caller must hold modelNames write lock.
func recordRenames(accountID string, previous AccountCatalog, current AccountCatalog, ids map[string]bool) {
	previousIDs := make(map[string]bool)
	for _, entry := range previous.Entries {
		previousIDs[entry.ID] = true
	}
	target := func(id string) string {
		if rename, ok := modelNames.renames[id]; ok {
			return rename.Current
		}
		return id
	}
	for _, entry := range previous.Entries {
		index := slices.IndexFunc(current.Entries, func(next CatalogEntry) bool { return next.Position == entry.Position })
		if index < 0 {
			continue
		}
		next := current.Entries[index]
		if next.ID == entry.ID || entry.Hash == "" || entry.Hash != next.Hash || ids[entry.ID] || previousIDs[next.ID] {
			continue
		}
		if target(entry.ID) == target(next.ID) {
			continue
		}
		for old, rename := range modelNames.renames {
			if rename.Current == entry.ID {
				modelNames.renames[old] = ModelRename{Current: next.ID}
			}
		}
		modelNames.renames[entry.ID] = ModelRename{Current: next.ID}
		delete(modelNames.renames, next.ID)
		logging.Info(accountID, "model renamed", "old_id", entry.ID, "new_id", next.ID, "hash", next.Hash)
	}
}
