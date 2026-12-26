// Package pricing estimates equivalent USD costs for Gemini Web requests using published Gemini API unit prices.
package pricing

import (
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

// LongContext is the input token threshold for long-context tier pricing; requests exceeding it are billed at long-context rates.
const LongContext = 200_000

// Price holds USD unit prices for a model: token prices are per million tokens, Long prefixes denote long-context tier prices (0 means flat), Media is the price per generated image/video output token, and Song is the flat price per successful song generation request.
type Price struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	LongInput  float64 `json:"long_input,omitempty"`
	LongOutput float64 `json:"long_output,omitempty"`
	Media      float64 `json:"media,omitempty"`
	Song       float64 `json:"song,omitempty"`
	from       time.Time
}

// pacific is the Pacific Time zone used by effective dates on the Gemini API pricing page.
var pacific = time.FixedZone("PST", -8*3600)

// gemini4Raise is the effective timestamp on the Gemini API pricing page when promotional pricing ends and standard pricing begins for Gemini 4 Carbon and Argon (2026-12-01 PST).
var gemini4Raise = time.Date(2026, 12, 1, 0, 0, 0, 0, pacific)

// flash3Raise is the effective timestamp on the Gemini API pricing page for the Gemini 3.8 Flash and 3.6 Flash price increase (2027-01-01 PST).
var flash3Raise = time.Date(2027, 1, 1, 0, 0, 0, 0, pacific)

// flash3 holds unit prices for Gemini 3.8 Flash and 3.6 Flash: promotional until 2026-12-31, standard thereafter.
var flash3 = []Price{{Input: 0.75, Output: 3.75}, {from: flash3Raise, Input: 1.50, Output: 7.50}}

// gemini4 holds unit prices for Gemini 4 Carbon and Argon: promotional until 2026-11-30, standard thereafter.
var gemini4 = []Price{{Input: 2, Output: 10}, {from: gemini4Raise, Input: 4, Output: 20}}

// geminiHydrogen holds unit prices for Gemini 4 Hydrogen and Gemini Helium.
var geminiHydrogen = []Price{{Input: 1.50, Output: 7.50}}

// geminiNeon holds unit prices for Gemini 4 Neon and Gemini Neon.
var geminiNeon = []Price{{Input: 3, Output: 15}}

// prices maps Gemini Web model IDs to chronological unit prices from the corresponding Gemini API models; output prices include reasoning tokens; video maps to Gemini Omni 1.2 Flash and music maps to Lyria 3.5.
var prices = map[string][]Price{
	"gemini-3.8-flash":       flash3,
	"gemini-3.6-flash":       flash3,
	"gemini-3.5-flash-lite":  {{Input: 0.30, Output: 2.50}},
	"gemini-3.1-pro":         {{Input: 2, Output: 12, LongInput: 4, LongOutput: 18}},
	"gemini-4-argon":         gemini4,
	"gemini-4-carbon":        gemini4,
	"gemini-carbon":          gemini4,
	"gemini-4-hydrogen":      geminiHydrogen,
	"gemini-helium":          geminiHydrogen,
	"gemini-4-neon":          geminiNeon,
	"gemini-neon":            geminiNeon,
	"gemini-3.1-flash-image": {{Input: 0.50, Output: 3, Media: 60}},
	"gemini-video":           {{Input: 1.50, Output: 9, Media: 12}},
	"gemini-music":           {{Song: 0.08}},
}

// generatorPrefix is the upstream generator name prefix for image generation, billed as gemini-3.1-flash-image.
const generatorPrefix = "imagen_"

// Lookup returns the unit price effective at time at and whether the model has pricing: checks the model ID itself first, then its canonical ID after renames; the -task suffix does not affect pricing.
func Lookup(model string, at time.Time) (Price, bool) {
	if strings.HasPrefix(model, generatorPrefix) {
		model = gemini.ImageModelID
	}
	tiers, ok := prices[strings.TrimSuffix(gemini.NormalizeModelID(model), "-task")]
	if !ok {
		tiers, ok = prices[strings.TrimSuffix(gemini.CanonicalModelID(model), "-task")]
	}
	var value Price
	for _, tier := range tiers {
		if !at.Before(tier.from) {
			value = tier
		}
	}
	return value, ok
}

// Cost estimates the USD cost from unit prices: long selects the long-context tier, and token counts and succeeded (successful request count) may be aggregated across requests in the same tier.
func (price Price) Cost(long bool, input, reasoning, reply, succeeded int64) float64 {
	if price.LongInput > 0 && long {
		price.Input, price.Output = price.LongInput, price.LongOutput
	}
	replyPrice := price.Output
	if price.Media > 0 {
		replyPrice = price.Media
	}
	return (float64(input)*price.Input+float64(reasoning)*price.Output+float64(reply)*replyPrice)/1e6 + float64(succeeded)*price.Song
}

// Served returns the unit price for a request record: prefers the actually serving provider model if priced, otherwise falls back to the requested model.
func Served(model, provider string, at time.Time) (Price, bool) {
	if price, ok := Lookup(provider, at); ok {
		return price, true
	}
	return Lookup(model, at)
}
