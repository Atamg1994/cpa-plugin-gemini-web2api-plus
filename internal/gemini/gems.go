package gemini

import (
	"context"
	"encoding/json"
	"strings"
)

// GemModelPrefix is the public model ID prefix for Gems in the catalog.
const GemModelPrefix = "gem-"

// listGemsRPC is the batchexecute RPC used by the web frontend to list Gems.
const listGemsRPC = "CNgdBe"

// Gem represents a Gemini Web Gem, either system-predefined or user-created.
type Gem struct {
	ID          string
	Name        string
	Description string
	Predefined  bool
}

// fetchGems loads Gems in the same order as the web page: list type 2 for user-created Gems, 1 for other Gems available to the account, and 3 for Google-predefined Gems on the Gems manager page.
func (c *Client) fetchGems(ctx context.Context, bootstrap Bootstrap) ([]Gem, error) {
	var gems []Gem
	for _, kind := range []struct {
		value      int
		predefined bool
	}{{2, false}, {1, false}, {3, true}} {
		request, err := json.Marshal([]any{kind.value, []any{bootstrap.Language}, 0})
		if err != nil {
			return nil, err
		}
		payload, err := c.batchExecute(ctx, bootstrap, batchRequest{
			rpcID: listGemsRPC, payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[0]",
		})
		if err != nil {
			return nil, err
		}
		gems = append(gems, parseGems(payload, kind.predefined)...)
	}
	return gems, nil
}

// parseGems parses Gem rows from item 3 of the CNgdBe payload: [ID, [name, description], [instructions]].
func parseGems(payload []any, predefined bool) []Gem {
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
		description, _ := stringAt(meta, 1)
		gems = append(gems, Gem{ID: id, Name: name, Description: description, Predefined: predefined})
	}
	return gems
}

// gems returns all Gems in the catalog.
func (c ModelCatalog) gems() []Gem {
	var gems []Gem
	for _, model := range c.models {
		if model.Gem != "" {
			gems = append(gems, Gem{ID: model.Gem, Name: model.DisplayName, Description: model.Description, Predefined: model.PredefinedGem})
		}
	}
	return gems
}

// addGems adds Gems to the catalog based on the account's default model with public ID gem-<Gem ID>; if the same Gem appears in multiple lists, only the first occurrence is added.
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
