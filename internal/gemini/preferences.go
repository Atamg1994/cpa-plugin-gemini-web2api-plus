package gemini

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
)

const preferencesRPC = "ESY5D"

// preferenceFields lists the field numbers requested when loading account preferences on the Gemini Web home page.
var preferenceFields = []int{
	2, 3, 7, 8, 9, 10, 11, 16, 18, 19, 20, 23, 24, 25, 26, 27, 28, 29, 31, 32, 33, 34, 35, 37,
	39, 40, 41, 42, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 64,
	65, 66, 67, 68, 70, 72, 77, 78, 79, 87, 89, 91, 92, 93, 94, 96, 97, 99, 100, 101, 102, 103, 104, 105,
	106, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119, 121, 122, 123, 124, 126, 127, 128, 129, 130, 131, 132,
	133, 136, 137, 138, 139, 140, 141, 145, 146, 147, 148, 152, 154, 155, 158, 160, 161, 162, 163, 165, 166, 171, 174, 175,
	176, 177, 178, 179, 180, 181, 182, 183, 184, 185, 187, 188, 189, 191, 192, 193, 194, 195, 197, 198, 199, 200, 201, 202,
	203, 204, 205, 206, 207, 210, 211, 215, 217, 221, 222, 223, 228, 232, 233, 234, 235, 236, 238, 239, 244, 245, 247, 248,
	249, 250, 251, 252, 254, 255, 256, 257, 259, 260, 261, 265, 266, 270, 272, 280, 287, 291, 293, 296, 297, 301, 312, 315, 316, 317, 318, 319, 320,
}

const (
	// preferenceSlot41 is the account preference field controlling slot 41 of the generate payload.
	preferenceSlot41 = 25
	// preferenceSlot91 is the account preference field controlling slot 91 of the generate payload.
	preferenceSlot91 = 261
	// preferenceUploadTerms is the Unix timestamp (seconds) when the account last accepted upload terms.
	preferenceUploadTerms = 145
	// preferenceTaskOnboarded is the preference field indicating the account has completed Task onboarding.
	preferenceTaskOnboarded = 222
	// preferenceSelectedModel is the hash of the model currently selected in the web model picker, preselected on page load.
	preferenceSelectedModel = 100
)

// Preferences represents the account preferences message returned by ESY5D, where out-of-range fields reside in the trailing sparse map.
type Preferences []any

// Field returns the preference value for the given field number.
func (p Preferences) Field(number int) any {
	values := []any(p)
	if len(values) > 0 {
		if sparse, ok := values[len(values)-1].(map[string]any); ok {
			if value, ok := sparse[strconv.Itoa(number)]; ok {
				return value
			}
			values = values[:len(values)-1]
		}
	}
	if number < 1 || number > len(values) {
		return nil
	}
	return values[number-1]
}

// with returns a copy of Preferences with field number set to value.
func (p Preferences) with(number int, value any) Preferences {
	values := slices.Clone([]any(p))
	if len(values) > 0 {
		if sparse, ok := values[len(values)-1].(map[string]any); ok {
			if number < len(values) {
				values[number-1] = value
				return values
			}
			sparse = maps.Clone(sparse)
			sparse[strconv.Itoa(number)] = value
			values[len(values)-1] = sparse
			return values
		}
	}
	for len(values) < number {
		values = append(values, nil)
	}
	values[number-1] = value
	return values
}

// Bool returns the boolean preference for field number, or false if missing.
func (p Preferences) Bool(number int) bool {
	value, _ := p.Field(number).(bool)
	return value
}

// fetchPreferences fetches account preferences using the home page field list.
func (c *Client) fetchPreferences(ctx context.Context, bootstrap Bootstrap) (Preferences, error) {
	return c.fetchPreferencesWithID(ctx, bootstrap, 0)
}

// fetchPreferencesWithID is like fetchPreferences using a preallocated _reqid.
func (c *Client) fetchPreferencesWithID(ctx context.Context, bootstrap Bootstrap, reqID int64) (Preferences, error) {
	request, err := json.Marshal([]any{nil, preferenceFields})
	if err != nil {
		return nil, err
	}
	payload, err := c.batchExecute(ctx, bootstrap, batchRequest{rpcID: preferencesRPC, payload: string(request), sourcePath: "/app", language: bootstrap.Language, extension: "[]", reqID: reqID})
	if err != nil {
		return nil, err
	}
	preferences, _ := arrayAt(payload, 0)
	return Preferences(preferences), nil
}

// selectedModelMode returns the mode of the model preselected on the web page, falling back to the account default model if preference 100 is missing or unknown.
func selectedModelMode(catalog ModelCatalog, preferences Preferences) int {
	if hash, ok := preferences.Field(preferenceSelectedModel).(string); ok {
		if model, err := catalog.Resolve(hash); err == nil {
			return model.Mode
		}
	}
	if model, err := catalog.Default(); err == nil {
		return model.Mode
	}
	return 0
}
