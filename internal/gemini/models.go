package gemini

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Model represents a web model discovered during account initialization.
type Model struct {
	ID          string
	DisplayName string
	// ServedNames holds upstream-reported model names (without thinking level suffixes) from the hl=en catalog and account UI language catalog; derived entries inherit the source model's values.
	ServedNames  []string
	Description  string
	Hash         string
	Capabilities []string
	Mode         int
	Default      bool
	// ThinkingLevels lists the selectable thinking levels for this model in the web model menu.
	ThinkingLevels []ThinkingLevel
	// RoutingVariants stores the routingVariantId declared at index 13 of otAQ7b policy options per thinking level, written to model extension header field 26 (index 25).
	RoutingVariants map[ThinkingLevel]string
	// Feature is the web tool selected in generate requests for this ID; zero for standard chat models.
	Feature Feature
	// FormatOption is the forced option ID in the tool menu (e.g., 64 for GIF format); zero uses the default option.
	FormatOption int
	// Gem is the Gem ID for Gem entries, written to generate request slot 19.
	Gem string
	// PredefinedGem indicates this entry is a Google-predefined Gem of CNgdBe type 3.
	PredefinedGem bool
	// Variant is the variant key for models sharing a mode in the model policy; such models also use this key as their Hash.
	Variant string
	// Position is the stable position key in the catalog (surface + mode, variant key, or tool ID), unchanged across renames.
	Position string
	// CustomAppID is the mounted Gemini Custom MCP app ID for this derived entry; empty for standard models.
	CustomAppID string
	// CustomAppName is the display name of the mounted Gemini Custom MCP app.
	CustomAppName string
	// TemporaryChat marks a derived entry routed via Temporary Chat that checks the actual reported model name.
	TemporaryChat bool
	// AliasOf points to the same-route base model ID for derived catalog entries.
	AliasOf string
}

// CustomApp identifies a mounted Gemini Web Custom MCP connector app.
type CustomApp struct {
	ID   string
	Name string
}

const customMCPExtensionPrefix = "custom_mcp__"

// formatCustomAppPrompt prepends the @<appName> trigger expected by Gemini Web Custom MCP models when not already present.
func formatCustomAppPrompt(appName, prompt string) string {
	trimmed := strings.TrimSpace(appName)
	if trimmed == "" {
		return prompt
	}
	prefix := "@" + trimmed + "  "
	if strings.HasPrefix(prompt, "@"+trimmed) {
		return prompt
	}
	return prefix + prompt
}

// DefaultTemporaryModelName is the initial model name reported by Gemini Web Temporary Chat.
const DefaultTemporaryModelName = "3.5 Flash-Lite"

// LocalModelSuffix is appended to derived model IDs backed by a Gemini Custom MCP app.
const LocalModelSuffix = "-local"

// ImageModelID is the public model ID for the Gemini Web Create image tool.
const ImageModelID = "gemini-3.1-flash-image"

// GIFModelID is the public model ID for the GIF mode of Gemini Web's Create image tool.
const GIFModelID = "gemini-gif"

// VideoGIFModelID is the public model ID for the GIF mode of Gemini Web's Create video tool.
const VideoGIFModelID = "gemini-video-gif"

// featureTool describes a Gemini Web composer tool exposed under its own public model ID and orchestrated by the account's default model.
type featureTool struct {
	id          string
	displayName string
	description string
	feature     Feature
	// capabilities lists all capability IDs required in the account capability list payload[17] to enable this tool.
	capabilities []int
	// formatOption is the forced format option ID in the tool submenu (0 uses the upstream default).
	formatOption int
}

// featureTools lists web tools exposed as standalone public model IDs.
var featureTools = []featureTool{
	{ImageModelID, "Nano Banana 2", "Gemini Web image generation and editing", FeatureImage, []int{82}, 0},
	{"gemini-video", "Video", "Gemini Web video generation", FeatureVideo, []int{71, 140}, 0},
	{GIFModelID, "GIF", "Gemini Web animated GIF generation", FeatureImage, []int{82}, 64},
	{VideoGIFModelID, "Video GIF", "Gemini Web video-to-GIF generation", FeatureVideo, []int{71, 140}, 66},
	{"gemini-music", "Music", "Gemini Web music generation", FeatureMusic, []int{139}, 0},
	{"gemini-canvas", "Canvas", "Gemini Web Canvas documents and code", FeatureCanvas, []int{51}, 0},
	{"gemini-deep-research", "Deep Research", "Gemini Web Deep Research reports", FeatureDeepResearch, []int{50}, 0},
	{"gemini-guided-learning", "Guided Learning", "Gemini Web Guided Learning", FeatureLearning, []int{117}, 0},
}

// ModelCatalog holds the models currently available to a single account.
type ModelCatalog struct {
	models       []Model
	lookup       map[string]int
	defaultIndex int
	// options holds option groups per tool from payload[19].
	options map[Feature][]toolOption
	// personalIntelligence indicates payload[21] provides the Personal Intelligence toggle (absent for guests and accounts without it).
	personalIntelligence bool
	// locked lists public model IDs that are locked in the model policy and require a higher tier.
	locked []string
}

// toolOption is one item in a web tool option group; id is written to generate slot 55, and source indicates membership in the Sources multi-select group (group slot 2 == 2).
type toolOption struct {
	id       int
	group    string
	label    string
	selected bool
	source   bool
}

// aspectRatioPattern matches the first 16:9 or 1536x1024 style aspect ratio in text.
var aspectRatioPattern = regexp.MustCompile(`(\d+)\s*[:xX×]\s*(\d+)`)

// exactSizePattern matches a complete 1536x1024 or 16:9 size or aspect ratio.
var exactSizePattern = regexp.MustCompile(`^(\d+)\s*[:xX×]\s*(\d+)$`)

// exactRatioPattern matches a complete 16:9 aspect ratio.
var exactRatioPattern = regexp.MustCompile(`^(\d+)\s*:\s*(\d+)$`)

// parseToolOptions parses tool option groups from payload[19].
func parseToolOptions(payload []any) map[Feature][]toolOption {
	options := make(map[Feature][]toolOption)
	groups, _ := arrayAt(payload, 19)
	for _, rawGroup := range groups {
		group, _ := rawGroup.([]any)
		feature, ok := intAt(group, 0)
		kind, _ := intAt(group, 2)
		name, _ := stringAt(group, 3)
		items, _ := arrayAt(group, 7)
		if !ok {
			continue
		}
		for _, rawItem := range items {
			item, _ := rawItem.([]any)
			id, ok := intAt(item, 0)
			if !ok {
				continue
			}
			label, _ := stringAt(item, 3)
			selected, _ := valueAt(item, 2)
			options[Feature(feature)] = append(options[Feature(feature)], toolOption{id: id, group: name, label: label, selected: selected == true, source: kind == 2})
		}
	}
	return options
}

// nativeImageRatios lists image aspect ratios generated natively by upstream outside the web UI menu.
var nativeImageRatios = []string{"2:3", "21:9", "1:8", "8:1"}

// imageAspectRatios lists all supported image generation aspect ratios (menu and native) for matching size and aspect_ratio targets.
var imageAspectRatios = []string{"1:1", "9:16", "3:4", "4:3", "16:9", "2:3", "21:9", "1:8", "8:1"}

// toolChoice holds the selected tool options for a generate request: options written to slot 55, sources for the Sources group, selected aspectRatio label, 1-based menu indices for aspectOrder and durationOrder, and selected image count.
type toolChoice struct {
	options       []int
	sources       []int
	aspectRatio   string
	aspectOrder   int
	durationOrder int
	count         int
}

// toolSelectionWith builds the selected options for a tool: group defaults, closest Aspect ratio match when requested, forced formatOption when set, and imageCount when the catalog exposes a Count group; nil when the tool has no option groups.
func (c ModelCatalog) toolSelectionWith(feature Feature, aspectRatio string, formatOption int, imageCount int) *toolChoice {
	options, ok := c.options[feature]
	if !ok {
		return nil
	}
	overrideGroup := ""
	if formatOption > 0 {
		for _, option := range options {
			if option.id == formatOption {
				overrideGroup = option.group
				break
			}
		}
	}
	countOptionID := 0
	countGroup := ""
	if feature == FeatureImage && formatOption == 0 && imageCount >= 1 && imageCount <= 10 {
		targetID := 69 + imageCount
		for _, option := range options {
			if option.id == targetID {
				countOptionID = option.id
				countGroup = option.group
				break
			}
		}
	}
	requested, hasRatio := parseAspectRatio(aspectRatio)
	choice := &toolChoice{options: make([]int, 0)}
	closest, closestDistance, closestOrder := toolOption{id: -1}, math.Inf(1), 0
	order := make(map[string]int)
	for _, option := range options {
		order[option.group]++
		if formatOption > 0 && option.id == formatOption {
			choice.options = append(choice.options, option.id)
			continue
		}
		if overrideGroup != "" && option.group == overrideGroup {
			continue
		}
		if formatOption == 66 && option.group == "Duration" {
			continue
		}
		if formatOption == 64 && option.group == "Count" {
			continue
		}
		if countOptionID > 0 && option.id == countOptionID {
			choice.options = append(choice.options, option.id)
			choice.count = imageCount
			continue
		}
		if countGroup != "" && option.group == countGroup {
			continue
		}
		ratio, isRatio := parseAspectRatio(option.label)
		if hasRatio && option.group == "Aspect ratio" && isRatio {
			if formatOption == 64 && option.id != 59 && option.id != 63 {
				continue
			}
			if distance := math.Abs(math.Log(ratio / requested)); distance < closestDistance {
				closest, closestDistance, closestOrder = option, distance, order[option.group]
			}
			continue
		}
		if formatOption == 64 && option.group == "Aspect ratio" && option.id != 59 && option.id != 63 {
			continue
		}
		if option.selected {
			choice.options = append(choice.options, option.id)
			if option.source {
				choice.sources = append(choice.sources, option.id)
			}
			switch option.group {
			case "Aspect ratio":
				choice.aspectOrder = order[option.group]
			case "Duration":
				choice.durationOrder = order[option.group]
			}
		}
	}
	if closest.id >= 0 {
		choice.options = append(choice.options, closest.id)
		choice.aspectRatio, choice.aspectOrder = closest.label, closestOrder
		if formatOption == 0 && slices.Contains(nativeImageRatios, aspectRatio) {
			choice.aspectRatio = aspectRatio
		}
	}
	return choice
}

// parseAspectRatio parses the first aspect ratio in value.
func parseAspectRatio(value string) (float64, bool) {
	match := aspectRatioPattern.FindStringSubmatch(value)
	if match == nil {
		return 0, false
	}
	width, _ := strconv.ParseFloat(match[1], 64)
	height, _ := strconv.ParseFloat(match[2], 64)
	if width == 0 || height == 0 {
		return 0, false
	}
	return width / height, true
}

// ParseAspectRatio parses an entire string as an aspect ratio (accepting only W:H if requireColon is true, otherwise WxH and W:H), returning the float ratio, reduced W:H form, and validity.
func ParseAspectRatio(value string, requireColon bool) (float64, string, bool) {
	trimmed := strings.TrimSpace(value)
	pattern := exactSizePattern
	if requireColon {
		pattern = exactRatioPattern
	}
	match := pattern.FindStringSubmatch(trimmed)
	if match == nil {
		return 0, "", false
	}
	width, errW := strconv.ParseInt(match[1], 10, 64)
	height, errH := strconv.ParseInt(match[2], 10, 64)
	if errW != nil || errH != nil || width <= 0 || height <= 0 {
		return 0, "", false
	}
	divisor, rest := width, height
	for rest != 0 {
		divisor, rest = rest, divisor%rest
	}
	return float64(width) / float64(height), fmt.Sprintf("%d:%d", width/divisor, height/divisor), true
}

// NearestImageAspectRatio returns the supported image aspect ratio with the smallest logarithmic distance to ratio.
func NearestImageAspectRatio(ratio float64) string {
	best, bestDistance := "", math.Inf(1)
	for _, label := range imageAspectRatios {
		candidate, _ := parseAspectRatio(label)
		if distance := math.Abs(math.Log(candidate / ratio)); distance < bestDistance {
			best, bestDistance = label, distance
		}
	}
	return best
}

// List returns a stably sorted copy of the catalog models.
func (c ModelCatalog) List() []Model {
	models := append([]Model(nil), c.models...)
	for index := range models {
		models[index].Capabilities = append([]string(nil), models[index].Capabilities...)
	}
	return models
}

// Resolve looks up a model by current catalog (public ID, official name, or hash), SameModelIDs equivalence group, and gemini-default; IDs may carry models/ or google/ prefixes.
func (c ModelCatalog) Resolve(value string) (Model, error) {
	id := NormalizeModelID(value)
	if index, ok := c.lookup[id]; ok {
		return c.models[index], nil
	}
	for _, same := range SameModelIDs(id) {
		if index, ok := c.lookup[same]; ok {
			return c.models[index], nil
		}
	}
	if id == DefaultModelID {
		return c.Default()
	}
	return Model{}, fmt.Errorf("model %q not found in account catalog", value)
}

// Locked returns the public IDs of models that are locked in the model policy and require a higher tier.
func (c ModelCatalog) Locked() []string {
	return slices.Clone(c.locked)
}

// Default returns the officially marked default model.
func (c ModelCatalog) Default() (Model, error) {
	if c.defaultIndex < 0 || c.defaultIndex >= len(c.models) {
		return Model{}, fmt.Errorf("Gemini Web model catalog has no default model")
	}
	return c.models[c.defaultIndex], nil
}

// MatchesBaseOrDefaultHash reports whether a conversation poll's model hash matches this model, the base model of the same mode, or the official default model.
func (c ModelCatalog) MatchesBaseOrDefaultHash(model Model, hash string) bool {
	if hash == "" {
		return false
	}
	if hash == model.Hash {
		return true
	}
	for _, entry := range c.models {
		if entry.Variant == "" && entry.Mode == model.Mode && entry.Hash == hash {
			return true
		}
	}
	if def, err := c.Default(); err == nil && def.Hash == hash {
		return true
	}
	return false
}

var modelSlugPattern = regexp.MustCompile(`[^a-z0-9.]+`)

// catalogLanguage is the UI language used for model catalog requests so model names and public IDs stay independent of account UI language.
const catalogLanguage = "en"

// modelID derives a stable public ID from an official display name.
func modelID(displayName string) string {
	slug := strings.Trim(modelSlugPattern.ReplaceAllString(strings.ToLower(displayName), "-"), "-")
	if strings.HasPrefix(slug, "gemini-") {
		return slug
	}
	return "gemini-" + slug
}

// modelName extracts the model name and description from a web menu item: whichever of title or subtitle contains short (e.g. Flash) is the name and the other is the description, defaulting to title as name.
func modelName(short, title, subtitle string) (name, description string) {
	if strings.Contains(subtitle, short) && !strings.Contains(title, short) {
		return subtitle, title
	}
	return title, subtitle
}

// parseModelCatalog builds a unique model catalog from an otAQ7b response: model rows from payload[15] plus variant-keyed models from payload[24] policy, with the default model from the payload[0] mode (or the first row if absent).
func parseModelCatalog(payload []any) (ModelCatalog, error) {
	rows, ok := arrayAt(payload, 15)
	if !ok || len(rows) == 0 {
		return ModelCatalog{}, fmt.Errorf("Gemini Web model catalog is empty")
	}

	defaultMode, _ := intAt(payload, 0)
	chatPolicy := parsePolicy(payload, 1)
	models := make([]Model, 0, len(rows))
	for _, rawRow := range rows {
		row, ok := rawRow.([]any)
		if !ok {
			continue
		}
		hash, _ := stringAt(row, 0)
		short, _ := stringAt(row, 1)
		title, _ := stringAt(row, 11)
		if title == "" {
			title, _ = stringAt(row, 19)
		}
		mode, _ := intAt(row, 17)
		if hash == "" || title == "" || mode == 0 {
			continue
		}
		subtitle, _ := stringAt(row, 12)
		displayName, description := modelName(short, title, subtitle)
		levels, routingVariants, _ := policyOptions(chatPolicy, mode, "")
		models = append(models, Model{
			ID:              modelID(displayName),
			DisplayName:     displayName,
			ServedNames:     []string{displayName},
			Description:     description,
			Hash:            hash,
			Capabilities:    []string{"generateContent", "streamGenerateContent"},
			Mode:            mode,
			Default:         mode == defaultMode,
			ThinkingLevels:  levels,
			RoutingVariants: routingVariants,
			Position:        fmt.Sprintf("chat/%d", mode),
		})
	}
	if len(models) == 0 {
		return ModelCatalog{}, fmt.Errorf("unrecognized Gemini Web model catalog format")
	}
	if !slices.ContainsFunc(models, func(model Model) bool { return model.Default }) {
		models[0].Default = true
	}
	var locked []string
	for _, entry := range chatPolicy {
		displayName, description := modelName(entry.short, entry.title, entry.subtitle)
		if entry.upgrade {
			locked = append(locked, strings.ToLower(modelID(displayName)))
			continue
		}
		if entry.variant == "" {
			continue
		}
		models = append(models, Model{
			ID:              modelID(displayName),
			DisplayName:     displayName,
			ServedNames:     []string{displayName},
			Description:     description,
			Hash:            entry.variant,
			Capabilities:    []string{"generateContent", "streamGenerateContent"},
			Mode:            entry.mode,
			ThinkingLevels:  entry.levels,
			RoutingVariants: cloneRoutingVariants(entry.routingVariants),
			Variant:         entry.variant,
			Position:        fmt.Sprintf("chat/%d/%s", entry.mode, entry.variant),
		})
	}

	sort.SliceStable(models, func(left, right int) bool {
		return models[left].ID < models[right].ID
	})
	_, personalIntelligence := arrayAt(payload, 21)
	catalog := ModelCatalog{models: models, lookup: make(map[string]int), defaultIndex: -1, options: parseToolOptions(payload), personalIntelligence: personalIntelligence, locked: locked}
	for index, model := range models {
		catalog.lookup[strings.ToLower(model.ID)] = index
		catalog.lookup[strings.ToLower(model.DisplayName)] = index
		catalog.lookup[strings.ToLower(model.Hash)] = index
		if model.Default {
			if catalog.defaultIndex >= 0 {
				return ModelCatalog{}, fmt.Errorf("Gemini Web model catalog has multiple default models")
			}
			catalog.defaultIndex = index
		}
	}
	if catalog.defaultIndex < 0 {
		return ModelCatalog{}, fmt.Errorf("Gemini Web model catalog has no default model")
	}
	defaultModel := models[catalog.defaultIndex]
	accountCapabilities, _ := arrayAt(payload, 17)
	for _, tool := range featureTools {
		if slices.ContainsFunc(tool.capabilities, func(capability int) bool { return !slices.Contains(accountCapabilities, any(float64(capability))) }) {
			continue
		}
		if tool.formatOption > 0 && !slices.ContainsFunc(catalog.options[tool.feature], func(option toolOption) bool { return option.id == tool.formatOption }) {
			continue
		}
		entry := defaultModel
		pos := fmt.Sprintf("tool/%d", tool.feature)
		if tool.formatOption > 0 {
			pos = fmt.Sprintf("tool/%d/%d", tool.feature, tool.formatOption)
		}
		entry.ID, entry.DisplayName, entry.Description, entry.Default, entry.Feature, entry.FormatOption, entry.Position = tool.id, tool.displayName, tool.description, false, tool.feature, tool.formatOption, pos
		if tool.feature == FeatureImage || tool.feature == FeatureVideo || tool.feature == FeatureMusic {
			entry.ThinkingLevels = nil
			entry.RoutingVariants = nil
		}
		if tool.feature == FeatureVideo && tool.formatOption == 0 {
			entry.Capabilities = append(slices.Clone(entry.Capabilities), "predictLongRunning")
		}
		catalog.add(entry)
	}
	if slices.Contains(accountCapabilities, any(float64(50))) {
		for _, entry := range models {
			entry.ID = entry.ID + "-deep-research"
			entry.DisplayName = entry.DisplayName + " Deep Research"
			entry.Description = "Gemini Web Deep Research reports"
			entry.Default = false
			entry.Feature = FeatureDeepResearch
			entry.Position = "research/" + strings.TrimPrefix(entry.Position, "chat/")
			catalog.add(entry)
		}
	}
	taskPolicy := parsePolicy(payload, 2)
	for _, entry := range models {
		levels, routingVariants, ok := policyOptions(taskPolicy, entry.Mode, entry.Variant)
		if !ok {
			continue
		}
		entry.ID, entry.DisplayName, entry.Default, entry.Feature, entry.ThinkingLevels, entry.RoutingVariants, entry.Position = entry.ID+"-task", entry.DisplayName+" Task", false, FeatureTask, levels, routingVariants, "task/"+strings.TrimPrefix(entry.Position, "chat/")
		catalog.add(entry)
	}
	return catalog, nil
}

// localize appends localized model display names from local to matching mode+variant entries' ServedNames.
func (c *ModelCatalog) localize(local ModelCatalog) {
	names := make(map[string]string)
	for _, model := range local.models {
		if model.Feature == 0 && model.Gem == "" {
			names[fmt.Sprintf("%d/%s", model.Mode, model.Variant)] = model.DisplayName
		}
	}
	for index, model := range c.models {
		if name, ok := names[fmt.Sprintf("%d/%s", model.Mode, model.Variant)]; ok && !slices.Contains(model.ServedNames, name) {
			c.models[index].ServedNames = append(slices.Clone(model.ServedNames), name)
		}
	}
}

// ChatThinkingLevels returns the selectable thinking levels for standard chat models matching model's mode and variant.
func (c ModelCatalog) ChatThinkingLevels(model Model) []ThinkingLevel {
	for _, entry := range c.models {
		if entry.Feature == 0 && entry.Gem == "" && entry.CustomAppID == "" && entry.Mode == model.Mode && entry.Variant == model.Variant {
			return entry.ThinkingLevels
		}
	}
	return nil
}

// removeTools strips trailing web tool and Task entries from the catalog, used for guest sessions where the tool menu is disabled.
func (c *ModelCatalog) removeTools() {
	for index := len(c.models) - 1; index >= 0 && c.models[index].Feature != 0; index-- {
		delete(c.lookup, strings.ToLower(c.models[index].ID))
		c.models = c.models[:index]
	}
}

// withTemporaryModel returns a catalog copy with the temporary-chat derived model updated for name (defaulting to DefaultTemporaryModelName); if name matches any account chat model name, the derived entry is omitted.
func (c ModelCatalog) withTemporaryModel(name string) ModelCatalog {
	name = strings.TrimSpace(name)
	if name == "" {
		name = DefaultTemporaryModelName
	}
	base := make([]Model, 0, len(c.models)+1)
	lookup := make(map[string]int, len(c.lookup)+2)
	defaultIndex := -1
	baseIndex := -1
	id := modelID(name)
	sameAsMenu := false
	for _, model := range c.models {
		if model.TemporaryChat {
			continue
		}
		index := len(base)
		model.Capabilities = append([]string(nil), model.Capabilities...)
		base = append(base, model)
		lookup[strings.ToLower(model.ID)] = index
		if model.Default {
			defaultIndex = index
		}
		if model.Feature == 0 && model.Gem == "" && model.CustomAppID == "" {
			lookup[strings.ToLower(model.DisplayName)] = index
			lookup[strings.ToLower(model.Hash)] = index
			if model.Mode == autoMode {
				baseIndex = index
			}
			if strings.EqualFold(model.ID, id) || slices.ContainsFunc(model.ServedNames, func(s string) bool { return strings.EqualFold(s, name) }) {
				sameAsMenu = true
			}
		}
	}
	next := ModelCatalog{
		models:               base,
		lookup:               lookup,
		defaultIndex:         defaultIndex,
		options:              c.options,
		personalIntelligence: c.personalIntelligence,
		locked:               slices.Clone(c.locked),
	}
	if sameAsMenu || len(base) == 0 {
		return next
	}
	if baseIndex < 0 {
		if defaultIndex >= 0 {
			baseIndex = defaultIndex
		} else {
			baseIndex = 0
		}
	}
	source := base[baseIndex]
	entry := Model{
		ID:            id,
		DisplayName:   name,
		ServedNames:   []string{name},
		Description:   "Gemini Web Temporary Chat model (not saved to website history)",
		Hash:          source.Hash,
		Capabilities:  []string{"generateContent", "streamGenerateContent"},
		Mode:          source.Mode,
		Variant:       source.Variant,
		Position:      "temporary",
		TemporaryChat: true,
		AliasOf:       source.ID,
	}
	next.add(entry)
	if _, exists := next.lookup[strings.ToLower(entry.DisplayName)]; !exists {
		next.lookup[strings.ToLower(entry.DisplayName)] = len(next.models) - 1
	}
	return next
}

// withCustomApp returns a catalog copy with Custom MCP derived models updated: empty app.ID removes all derived entries, while non-empty derives <model>-local entries for FeatureTask models.
func (c ModelCatalog) withCustomApp(app CustomApp) ModelCatalog {
	base := make([]Model, 0, len(c.models))
	lookup := make(map[string]int, len(c.lookup))
	for _, model := range c.models {
		if model.CustomAppID != "" {
			continue
		}
		index := len(base)
		model.Capabilities = append([]string(nil), model.Capabilities...)
		base = append(base, model)
		lookup[strings.ToLower(model.ID)] = index
		if model.Feature == 0 && model.Gem == "" && !model.TemporaryChat {
			lookup[strings.ToLower(model.DisplayName)] = index
			lookup[strings.ToLower(model.Hash)] = index
		} else if model.TemporaryChat {
			if _, exists := lookup[strings.ToLower(model.DisplayName)]; !exists {
				lookup[strings.ToLower(model.DisplayName)] = index
			}
		}
	}
	next := ModelCatalog{
		models:               base,
		lookup:               lookup,
		defaultIndex:         c.defaultIndex,
		options:              c.options,
		personalIntelligence: c.personalIntelligence,
		locked:               slices.Clone(c.locked),
	}
	if app.ID == "" {
		return next
	}
	for _, model := range base {
		if model.Gem != "" || model.TemporaryChat || model.Feature != FeatureTask {
			continue
		}
		derived := model
		derived.ID = model.ID + LocalModelSuffix
		derived.DisplayName = model.DisplayName + " Local"
		derived.Default = false
		derived.CustomAppID = app.ID
		derived.CustomAppName = app.Name
		derived.Position = "local/" + model.Position
		if derived.Description == "" {
			derived.Description = "Local workspace tools via Gemini Custom MCP"
		}
		next.add(derived)
	}
	return next
}

// add appends a web tool entry looked up only by public ID.
func (c *ModelCatalog) add(model Model) {
	model.Capabilities = append([]string(nil), model.Capabilities...)
	c.models = append(c.models, model)
	c.lookup[strings.ToLower(model.ID)] = len(c.models) - 1
}

// policyEntry is one entry under a surface in the payload[24] model policy: mode, variant key distinguishing models under the same mode, menu labels, and selectable thinking levels.
type policyEntry struct {
	mode    int
	variant string
	// upgrade indicates this entry is an upgrade prompt for a tier-locked model that opens an upgrade dialog on click.
	upgrade                bool
	short, title, subtitle string
	levels                 []ThinkingLevel
	routingVariants        map[ThinkingLevel]string
}

// parsePolicy reads payload[24] model policy entries for the given surface (1 for Chat, 2 for Task).
func parsePolicy(payload []any, surface int) []policyEntry {
	var entries []policyEntry
	policy, _ := arrayAt(payload, 24)
	rawEntries, _ := arrayAt(policy, 1)
	for _, rawEntry := range rawEntries {
		entry, _ := rawEntry.([]any)
		header, _ := arrayAt(entry, 0)
		mode, ok := intAt(header, 1)
		surfaces, _ := arrayAt(entry, 3)
		if value, _ := intAt(surfaces, 0); !ok || value != surface {
			continue
		}
		item := policyEntry{mode: mode}
		item.variant, _ = stringAt(header, 3)
		item.short, _ = stringAt(header, 4)
		item.subtitle, _ = stringAt(header, 5)
		item.title, _ = stringAt(header, 12)
		_, item.upgrade = arrayAt(header, 14)
		options, _ := arrayAt(entry, 1)
		for _, rawOption := range options {
			option, _ := rawOption.([]any)
			if level, ok := intAt(option, 0); ok {
				tl := ThinkingLevel(level)
				item.levels = append(item.levels, tl)
				if rv, _ := stringAt(option, 13); rv != "" {
					if item.routingVariants == nil {
						item.routingVariants = make(map[ThinkingLevel]string)
					}
					item.routingVariants[tl] = rv
				}
			}
		}
		entries = append(entries, item)
	}
	return entries
}

func cloneRoutingVariants(src map[ThinkingLevel]string) map[ThinkingLevel]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[ThinkingLevel]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// policyLevels returns the thinking levels for a given mode and variant key in the policy, or ok=false if absent.
func policyLevels(entries []policyEntry, mode int, variant string) (levels []ThinkingLevel, ok bool) {
	levels, _, ok = policyOptions(entries, mode, variant)
	return levels, ok
}

func policyOptions(entries []policyEntry, mode int, variant string) (levels []ThinkingLevel, routingVariants map[ThinkingLevel]string, ok bool) {
	for _, entry := range entries {
		if entry.mode == mode && entry.variant == variant {
			return entry.levels, cloneRoutingVariants(entry.routingVariants), true
		}
	}
	return nil, nil, false
}

func (m Model) routingVariant(level ThinkingLevel) string {
	if len(m.RoutingVariants) == 0 || level == 0 {
		return ""
	}
	return m.RoutingVariants[level]
}

// thinkingRank returns the relative strength rank of Low, Medium, High thinking levels.
func thinkingRank(level ThinkingLevel) int {
	switch level {
	case ThinkingMedium:
		return 1
	case ThinkingHigh:
		return 2
	default:
		return 0
	}
}

// thinkingLevel selects the strongest available thinking level not exceeding requested, or the weakest level if all exceed requested.
func (m Model) thinkingLevel(requested ThinkingLevel) ThinkingLevel {
	if len(m.ThinkingLevels) == 0 || slices.Contains(m.ThinkingLevels, requested) {
		return requested
	}
	selected, found := m.ThinkingLevels[0], false
	for _, level := range m.ThinkingLevels {
		if thinkingRank(level) <= thinkingRank(requested) && (!found || thinkingRank(level) > thinkingRank(selected)) {
			selected, found = level, true
		}
		if !found && thinkingRank(level) < thinkingRank(selected) {
			selected = level
		}
	}
	return selected
}

// clientFeatures lists feature IDs declared in slot 8 of the client extension header for signed-in pages.
var clientFeatures = []int{4, 33, 22, 5, 6, 8, 16, 19, 20, 38, 41, 43, 52}

// guestClientFeatures lists feature IDs declared in slot 8 of the client extension header for guest pages.
var guestClientFeatures = []int{4, 33, 22, 6, 16, 19, 20, 38}

// fallbackTimezone is written to the client extension header when the host timezone cannot be determined.
const fallbackTimezone = "UTC"

// hostTimezone is the host IANA timezone name written at the end of the timing slot and slot 27 of the client extension header.
var hostTimezone = localTimezone()

// buildModelHeader builds the generate session model extension header protobuf: model, UI language, chat mode, features, account tier code, thinking level, client ID, build label, request timing, and slot 27 host timezone; chatMode is 1 for Temporary Chat, 0 for saved chats, and nil when confirming a Deep Research plan.
func buildModelHeader(features []int, model Model, language string, chatMode any, tier int, thinkingLevel ThinkingLevel, clientID string, buildLabel string, timing []any) []byte {
	return buildAccountModelHeader(features, model, language, chatMode, tier, 0, thinkingLevel, clientID, buildLabel, timing)
}

// withVariantAndTimezone returns a client header with variant key at slot 24 (when non-empty) and host IANA timezone at slot 27.
func withVariantAndTimezone(header []any, variant string) []any {
	return withVariantsAndTimezone(header, variant, "")
}

// withVariantsAndTimezone sets modeVariantId at slot 24 and routingVariantId at slot 25 (when non-empty) and appends host IANA timezone at slot 27.
func withVariantsAndTimezone(header []any, variant string, routingVariant string) []any {
	for len(header) < 27 {
		header = append(header, nil)
	}
	if variant != "" {
		header[24] = variant
	}
	if routingVariant != "" {
		header[25] = routingVariant
	}
	return append(header, hostTimezone)
}

// buildGenericHeader builds the client header for batchexecute requests without slot 19 timing; mode and level slots are empty when zero, variant goes in slot 24 when non-empty, and host timezone goes in slot 27.
func buildGenericHeader(features []int, language string, clientID string, buildLabel string, mode int, variant string, level ThinkingLevel) string {
	return buildGenericHeaderWithSource(requestSourceBardWeb, features, language, clientID, buildLabel, mode, variant, level)
}

func buildGenericHeaderWithSource(requestSource int, features []int, language string, clientID string, buildLabel string, mode int, variant string, level ThinkingLevel) string {
	if requestSource <= 0 {
		requestSource = requestSourceBardWeb
	}
	var modeSlot, levelSlot any
	if mode != 0 {
		modeSlot = mode
	}
	if level != 0 {
		levelSlot = int(level)
	}
	header, _ := json.Marshal(withVariantAndTimezone([]any{requestSource, nil, nil, nil, nil, nil, language, nil, features, nil, nil, nil, nil, nil, modeSlot, levelSlot, clientID, []string{buildLabel}}, variant))
	return string(header)
}

// buildConversationHeader builds the client header for in-conversation batchexecute requests: slot 7 holds Temporary Chat state, model hash, tier, and slot 19 timing are omitted, and host timezone goes in slot 27.
func buildConversationHeader(features []int, language string, clientID string, buildLabel string, temporaryChat bool, mode int, variant string, level ThinkingLevel) string {
	return buildConversationHeaderWithSource(requestSourceBardWeb, features, language, clientID, buildLabel, temporaryChat, mode, variant, level)
}

func buildConversationHeaderWithSource(requestSource int, features []int, language string, clientID string, buildLabel string, temporaryChat bool, mode int, variant string, level ThinkingLevel) string {
	if requestSource <= 0 {
		requestSource = requestSourceBardWeb
	}
	chatMode := 0
	if temporaryChat {
		chatMode = 1
	}
	header, _ := json.Marshal(withVariantAndTimezone([]any{
		requestSource, nil, nil, nil, nil, nil, language, chatMode, slices.Concat(features, features),
		nil, nil, nil, nil, nil, mode, int(level), clientID, []string{buildLabel},
	}, variant))
	return string(header)
}

// requestTiming returns elapsed milliseconds, send timestamp (whole milliseconds of now), and host timezone for the trailing web client header slot.
func requestTiming(elapsed float64, now time.Time) []any {
	return []any{pageDuration(elapsed), pageDuration(float64(now.UnixMilli())), hostTimezone}
}

// pageDuration splits milliseconds into [seconds, nanos] per page scripts, encoding 0 as null and omitting trailing nulls.
func pageDuration(milliseconds float64) []any {
	seconds := math.Trunc(milliseconds / 1000)
	value := []any{int64(seconds), int64(math.Trunc((milliseconds - seconds*1000) * 1e6))}
	for index, item := range value {
		if item == int64(0) {
			value[index] = nil
		}
	}
	for len(value) > 0 && value[len(value)-1] == nil {
		value = value[:len(value)-1]
	}
	return value
}

// valueAt traverses a nested JSPB array along index path, returning ok=false if any level is not an array or out of bounds.
func valueAt(value any, path ...int) (any, bool) {
	for _, index := range path {
		values, ok := value.([]any)
		if !ok || index < 0 || index >= len(values) {
			return nil, false
		}
		value = values[index]
	}
	return value, true
}

// arrayAt extracts an array element along index path.
func arrayAt(value any, path ...int) ([]any, bool) {
	value, _ = valueAt(value, path...)
	result, ok := value.([]any)
	return result, ok
}

// stringAt extracts a string element along index path.
func stringAt(value any, path ...int) (string, bool) {
	value, _ = valueAt(value, path...)
	result, ok := value.(string)
	return result, ok
}

// intAt extracts a numeric element along index path and truncates it to int.
func intAt(value any, path ...int) (int, bool) {
	value, _ = valueAt(value, path...)
	result, ok := value.(float64)
	return int(result), ok
}

// numberAt extracts a numeric element along index path.
func numberAt(value any, path ...int) (float64, bool) {
	value, _ = valueAt(value, path...)
	result, ok := value.(float64)
	return result, ok
}

// boolAt extracts a boolean element along index path.
func boolAt(value any, path ...int) (bool, bool) {
	value, _ = valueAt(value, path...)
	result, ok := value.(bool)
	return result, ok
}
