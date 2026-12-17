package gemini

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
)

// GemModelPrefix is the public model ID prefix for Gems in the model catalog.
const GemModelPrefix = "gem-"

// listGemsRPC is the batchexecute RPC used by Gemini Web to list Gems.
const listGemsRPC = "CNgdBe"

// Gem represents a Gemini Web Gem, either system-predefined or user-created.
type Gem struct {
	ID          string
	Name        string
	Description string
	Predefined  bool
}

// fetchGems concurrently fetches all three Gem lists matching web page load and merges them in order: 2 (user-created), 1 (other available Gems), 3 (Google predefined Gems).
func (c *Client) fetchGems(ctx context.Context, bootstrap Bootstrap) ([]Gem, error) {
	kinds := []struct {
		value      int
		predefined bool
	}{{2, false}, {1, false}, {3, true}}
	batches := make([][]Gem, len(kinds))
	errs := make([]error, len(kinds))
	var wg sync.WaitGroup
	wg.Add(len(kinds))
	for index, kind := range kinds {
		go func() {
			defer wg.Done()
			request, err := json.Marshal([]any{kind.value, []any{bootstrap.Language}, 0})
			if err != nil {
				errs[index] = err
				return
			}
			payload, err := c.batchExecute(ctx, bootstrap, batchRequest{
				rpcID: listGemsRPC, payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[0]",
			})
			if err != nil {
				errs[index] = err
				return
			}
			batches[index] = parseGems(payload, kind.predefined)
		}()
	}
	wg.Wait()
	var gems []Gem
	for index := range kinds {
		if errs[index] != nil {
			return nil, errs[index]
		}
		gems = append(gems, batches[index]...)
	}
	return gems, nil
}

// parseGems parses Gem rows from CNgdBe payload slot 2: [ID, [name, description, ...], [instructions]].
// List migration states (payload[4][0]: 4=MIGRATED, 5=RETIRED) or item states (meta[16][0]: 3=MIGRATED, 4=RETIRED, plus 2=READ_ONLY for user-created Gems) indicate unavailable Gems and are excluded.
func parseGems(payload []any, predefined bool) []Gem {
	if state, ok := intAt(payload, 4, 0); ok && state >= 4 {
		return nil
	}
	rows, _ := arrayAt(payload, 2)
	gems := make([]Gem, 0, len(rows))
	for _, raw := range rows {
		row, _ := raw.([]any)
		id, _ := stringAt(row, 0)
		meta, _ := arrayAt(row, 1)
		name, _ := stringAt(meta, 0)
		if strings.TrimSpace(id) == "" || strings.TrimSpace(name) == "" {
			continue
		}
		if state, ok := intAt(meta, 16, 0); ok && (state >= 3 || (!predefined && state == 2)) {
			continue
		}
		description, _ := stringAt(meta, 1)
		gems = append(gems, Gem{ID: id, Name: name, Description: description, Predefined: predefined})
	}
	return gems
}

// gems returns the Gem entries currently in the catalog.
func (c ModelCatalog) gems() []Gem {
	var gems []Gem
	for _, model := range c.models {
		if model.Gem != "" {
			gems = append(gems, Gem{ID: model.Gem, Name: model.DisplayName, Description: model.Description, Predefined: model.PredefinedGem})
		}
	}
	return gems
}

// addGems adds Gems to the catalog using the account's default model as a base with public ID gem-<Gem ID>, keeping only the first occurrence across lists.
func (c *ModelCatalog) addGems(gems []Gem) {
	if c.defaultIndex < 0 || c.defaultIndex >= len(c.models) {
		return
	}
	base := c.models[c.defaultIndex]
	for _, gem := range gems {
		if _, exists := c.lookup[strings.ToLower(GemModelPrefix+gem.ID)]; exists {
			continue
		}
		entry := base
		entry.ID, entry.DisplayName, entry.Description, entry.Default, entry.Gem, entry.PredefinedGem = GemModelPrefix+gem.ID, gem.Name, gem.Description, false, gem.ID, gem.Predefined
		c.add(entry)
	}
}
