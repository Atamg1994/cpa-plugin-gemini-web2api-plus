// Package fieldorder encodes dynamic objects using the official field ordering of each public protocol.
package fieldorder

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
)

// fieldOrderJSON holds the official field order tables for each public protocol output object.
//
//go:embed field_order.json
var fieldOrderJSON []byte

// fieldOrder defines the official field ordering for a public protocol output object: Global sets protocol-wide order, Kinds orders by object kind, and TypeFirst puts type first followed by alphabetical order.
type fieldOrder struct {
	Global    []string            `json:"global"`
	Kinds     map[string][]string `json:"kinds"`
	TypeFirst bool                `json:"typeFirst"`
	Opaque    []string            `json:"opaque"`
	global    map[string]int
	kinds     map[string]map[string]int
	protocol  string
}

// fieldOrders holds field orders for gemini, chat, responses, anthropic, interactions, and openai outputs.
var fieldOrders = loadFieldOrders()

// topLevel defines fixed field ordering for top-level resources and Gemini candidates, taking precedence over Global and Kinds.
var topLevel = map[string]map[string]int{
	"chat.completion":       fieldRanks([]string{"id", "object", "created", "model", "choices", "usage", "service_tier", "provider_model", "system_fingerprint"}),
	"chat.completion.chunk": fieldRanks([]string{"id", "object", "created", "model", "system_fingerprint", "choices", "provider_model", "usage"}),
	"gemini.response":       fieldRanks([]string{"candidates", "promptFeedback", "usageMetadata", "modelVersion", "responseId", "turnToken", "debugInfo"}),
	"gemini.candidate":      fieldRanks([]string{"content", "finishReason", "index", "finishMessage", "safetyRatings", "citationMetadata", "groundingMetadata", "detailedFinishReason", "urlContextMetadata"}),
	"anthropic.message":     fieldRanks([]string{"id", "type", "role", "content", "model", "stop_reason", "stop_sequence", "stop_details", "usage", "container", "context_management", "provider_finish_reason", "provider_model"}),
	"response":              fieldRanks([]string{"id", "object", "created_at", "status", "completed_at", "background", "error", "incomplete_details", "instructions", "max_output_tokens", "max_tool_calls", "model", "output", "parallel_tool_calls", "previous_response_id", "reasoning", "service_tier", "temperature", "text", "tool_choice", "tools", "top_p", "truncation", "usage", "metadata", "output_text", "provider_finish_reason", "provider_model"}),
	"interaction":           fieldRanks([]string{"created", "environment_id", "id", "model", "object", "previous_interaction_id", "status", "steps", "updated", "usage"}),
	"model":                 fieldRanks([]string{"id", "object", "created", "owned_by", "shutdown_date", "access_modes", "capabilities", "capability_options", "channels", "context_length", "default_reasoning_level", "description", "input_modalities", "input_token_limit", "max_completion_tokens", "name", "output_token_limit", "paid", "supported_generation_methods", "supported_reasoning_levels"}),
}

// loadFieldOrders parses the embedded field order table.
func loadFieldOrders() map[string]*fieldOrder {
	var orders map[string]*fieldOrder
	if err := json.Unmarshal(fieldOrderJSON, &orders); err != nil {
		panic(err)
	}
	for protocol, order := range orders {
		order.protocol = protocol
		order.global = fieldRanks(order.Global)
		order.kinds = make(map[string]map[string]int, len(order.Kinds))
		for kind, keys := range order.Kinds {
			order.kinds[kind] = fieldRanks(keys)
		}
	}
	return orders
}

// fieldRanks builds a map from field name to sort position.
func fieldRanks(keys []string) map[string]int {
	if len(keys) == 0 {
		return nil
	}
	ranks := make(map[string]int, len(keys))
	for index, key := range keys {
		ranks[key] = index
	}
	return ranks
}

// Official returns a value encoded in the official field order for protocol (gemini, chat, responses, anthropic, interactions, or openai); nested dynamic objects are ordered recursively, while structs and raw JSON pass through unchanged.
func Official(protocol string, value any) any {
	return fieldOrders[protocol].value(value, "")
}

// orderedJSON is a dynamic object encoded in official field order.
type orderedJSON struct {
	fields map[string]any
	ranks  map[string]int
	order  *fieldOrder
}

// value prepares nested dynamic objects for ordering, delegating other values to encoding/json.
func (order *fieldOrder) value(value any, parent string) any {
	if slices.Contains(order.Opaque, parent) {
		return value
	}
	switch value := value.(type) {
	case nil:
		return json.RawMessage("null")
	case gin.H:
		return order.mapValue(value, parent)
	case map[string]any:
		return order.mapValue(value, parent)
	case map[string]string:
		return orderedMap(order, value, parent)
	case map[string]json.RawMessage:
		return orderedMap(order, value, parent)
	case []gin.H:
		return orderedSlice(order, value, parent)
	case []map[string]any:
		return orderedSlice(order, value, parent)
	case []any:
		return orderedSlice(order, value, parent)
	}
	return value
}

// orderedMap orders a string-keyed map by field order, returning nil as-is to encode as null.
func orderedMap[T any](order *fieldOrder, value map[string]T, parent string) any {
	if value == nil {
		return value
	}
	fields := make(map[string]any, len(value))
	for key, item := range value {
		fields[key] = item
	}
	return order.object(fields, parent)
}

// orderedSlice orders nested values within a slice, returning nil as-is to encode as null.
func orderedSlice[T any](order *fieldOrder, value []T, parent string) any {
	if value == nil {
		return value
	}
	items := make([]any, len(value))
	for index, item := range value {
		items[index] = order.value(item, parent)
	}
	return items
}

// mapValue orders nested values within a dynamic object.
func (order *fieldOrder) mapValue(value map[string]any, parent string) any {
	if value == nil {
		return value
	}
	fields := make(map[string]any, len(value))
	for key, item := range value {
		fields[key] = order.value(item, key)
	}
	return order.object(fields, parent)
}

// MarshalJSON sorts only the keys of the current dynamic object, letting encoding/json encode field values.
func (o orderedJSON) MarshalJSON() ([]byte, error) {
	keys := slices.Collect(maps.Keys(o.fields))
	slices.SortFunc(keys, func(a, b string) int { return o.order.compare(o.ranks, a, b) })
	var buffer bytes.Buffer
	buffer.WriteByte('{')
	for index, key := range keys {
		if index > 0 {
			buffer.WriteByte(',')
		}
		name, _ := json.Marshal(key)
		item, err := json.Marshal(o.fields[key])
		if err != nil {
			return nil, err
		}
		buffer.Write(name)
		buffer.WriteByte(':')
		buffer.Write(item)
	}
	buffer.WriteByte('}')
	return buffer.Bytes(), nil
}

// object returns a dynamic field object, using fixed topLevel ordering for top-level resources and Gemini candidates.
func (order *fieldOrder) object(fields map[string]any, parent string) any {
	ranks := order.ranksFor(fields, parent)
	switch object := mapString(fields, "object"); {
	case order.protocol == "chat" && (object == "chat.completion" || object == "chat.completion.chunk"):
		ranks = topLevel[object]
	case order.protocol == "gemini" && (fields["modelVersion"] != nil || fields["candidates"] != nil || fields["promptFeedback"] != nil):
		ranks = topLevel["gemini.response"]
	case order.protocol == "gemini" && parent == "candidates":
		ranks = topLevel["gemini.candidate"]
	case order.protocol == "anthropic" && mapString(fields, "type") == "message" && mapString(fields, "role") == "assistant":
		ranks = topLevel["anthropic.message"]
	case order.protocol == "responses" && object == "response", order.protocol == "interactions" && object == "interaction", order.protocol == "openai" && object == "model":
		ranks = topLevel[object]
	}
	return orderedJSON{fields: fields, ranks: ranks, order: order}
}

// ranksFor returns the field order for an object's kind: Global takes precedence, otherwise looks up Kinds by type, object, or enclosing field name.
func (order *fieldOrder) ranksFor(object map[string]any, parent string) map[string]int {
	if order.global != nil {
		return order.global
	}
	if order.TypeFirst {
		return nil
	}
	for _, field := range []string{"type", "object"} {
		if name := mapString(object, field); name != "" {
			return order.kinds[field+":"+name]
		}
	}
	return order.kinds["key:"+parent]
}

// compare compares two fields within the same object: fields in the rank table appear in table order first, and remaining fields are sorted alphabetically.
func (order *fieldOrder) compare(ranks map[string]int, a, b string) int {
	if order.TypeFirst && (a == "type") != (b == "type") {
		if a == "type" {
			return -1
		}
		return 1
	}
	left, leftKnown := ranks[a]
	right, rightKnown := ranks[b]
	switch {
	case leftKnown && rightKnown:
		return left - right
	case leftKnown:
		return -1
	case rightKnown:
		return 1
	}
	return strings.Compare(a, b)
}

// mapString reads a string field from an object, unmarshaling raw JSON fields as JSON strings.
func mapString(object map[string]any, field string) string {
	switch value := object[field].(type) {
	case string:
		return value
	case json.RawMessage:
		var name string
		_ = json.Unmarshal(value, &name)
		return name
	}
	return ""
}
