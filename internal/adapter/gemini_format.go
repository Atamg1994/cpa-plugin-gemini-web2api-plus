package adapter

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// geminiResponseFormat represents an output format item in generationConfig.responseFormat
type geminiResponseFormat struct {
	Text *struct {
		MIMEType string          `json:"mimeType"`
		Schema   json.RawMessage `json:"schema"`
	} `json:"text"`
	Image *struct {
		AspectRatio string `json:"aspectRatio"`
		ImageSize   string `json:"imageSize"`
	} `json:"image"`
	Video json.RawMessage `json:"video"`
}

// geminiResponseFormats parses responseFormat as either a single REST object or an SDK array
func geminiResponseFormats(raw json.RawMessage) ([]geminiResponseFormat, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, nil
	}
	if trimmed[0] == '{' {
		var format geminiResponseFormat
		err := json.Unmarshal(trimmed, &format)
		return []geminiResponseFormat{format}, err
	}
	var formats []geminiResponseFormat
	err := json.Unmarshal(trimmed, &formats)
	return formats, err
}

// geminiResponseFormatValues maps responseFormat enum names to their string values
var geminiResponseFormatValues = map[string]string{
	"APPLICATION_JSON":                "application/json",
	"TEXT_PLAIN":                      "text/plain",
	"ASPECT_RATIO_ONE_BY_ONE":         "1:1",
	"ASPECT_RATIO_TWO_BY_THREE":       "2:3",
	"ASPECT_RATIO_THREE_BY_TWO":       "3:2",
	"ASPECT_RATIO_THREE_BY_FOUR":      "3:4",
	"ASPECT_RATIO_FOUR_BY_THREE":      "4:3",
	"ASPECT_RATIO_FOUR_BY_FIVE":       "4:5",
	"ASPECT_RATIO_FIVE_BY_FOUR":       "5:4",
	"ASPECT_RATIO_NINE_BY_SIXTEEN":    "9:16",
	"ASPECT_RATIO_SIXTEEN_BY_NINE":    "16:9",
	"ASPECT_RATIO_TWENTY_ONE_BY_NINE": "21:9",
	"ASPECT_RATIO_ONE_BY_EIGHT":       "1:8",
	"ASPECT_RATIO_EIGHT_BY_ONE":       "8:1",
	"ASPECT_RATIO_ONE_BY_FOUR":        "1:4",
	"ASPECT_RATIO_FOUR_BY_ONE":        "4:1",
}

// geminiResponseFormatValue maps a responseFormat enum name to its value, returning other values unchanged
func geminiResponseFormatValue(value string) string {
	if mapped, ok := geminiResponseFormatValues[value]; ok {
		return mapped
	}
	return value
}

// geminiSchemaCounts lists count fields serialized as int64 strings in Gemini Schema
var geminiSchemaCounts = map[string]bool{"minItems": true, "maxItems": true, "minLength": true, "maxLength": true, "minProperties": true, "maxProperties": true}

// geminiSchema converts a Gemini Schema (uppercase types, nullable, int64 strings) into JSON Schema
func geminiSchema(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return raw, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var schema any
	if err := decoder.Decode(&schema); err != nil {
		return nil, err
	}
	return json.Marshal(convertGeminiSchema(schema))
}

// convertGeminiSchema recursively converts a Gemini Schema node
func convertGeminiSchema(node any) any {
	schema, ok := node.(map[string]any)
	if !ok {
		return node
	}
	converted := make(map[string]any, len(schema))
	for key, value := range schema {
		switch key {
		case "type":
			if name, ok := value.(string); ok {
				if name = strings.ToLower(name); name != "type_unspecified" {
					converted[key] = name
				}
				continue
			}
		case "nullable":
			continue
		case "properties", "$defs", "definitions":
			if properties, ok := value.(map[string]any); ok {
				mapped := make(map[string]any, len(properties))
				for name, property := range properties {
					mapped[name] = convertGeminiSchema(property)
				}
				value = mapped
			}
		case "items", "additionalProperties":
			value = convertGeminiSchema(value)
		case "anyOf", "oneOf", "allOf":
			if items, ok := value.([]any); ok {
				mapped := make([]any, len(items))
				for index, item := range items {
					mapped[index] = convertGeminiSchema(item)
				}
				value = mapped
			}
		default:
			if count, ok := value.(string); ok && geminiSchemaCounts[key] {
				if _, err := strconv.ParseInt(count, 10, 64); err == nil {
					value = json.Number(count)
				}
			}
		}
		converted[key] = value
	}
	if nullable, _ := schema["nullable"].(bool); nullable {
		return map[string]any{"anyOf": []any{converted, map[string]any{"type": "null"}}}
	}
	return converted
}

// geminiOpaqueFields lists fields whose values are arbitrary JSON where keys belong to user data
var geminiOpaqueFields = map[string]bool{
	"args": true, "response": true, "parameters": true, "parametersJsonSchema": true,
	"responseSchema": true, "responseJsonSchema": true, "partMetadata": true, "schema": true,
}

// geminiCamelKeys converts message field names across all layers to lowerCamelCase per proto3 JSON rules (keeping camelCase when both forms coexist at the same level and preserving opaque JSON field values); scans once to locate keys to rename and copies all other bytes verbatim
func geminiCamelKeys(raw []byte) ([]byte, error) {
	value := bytes.TrimSpace(raw)
	if len(value) == 0 || value[0] != '{' && value[0] != '[' {
		return raw, nil
	}
	if !json.Valid(value) {
		var invalid json.RawMessage
		return nil, json.Unmarshal(value, &invalid)
	}
	scanner := camelScanner{data: value}
	scanner.value(0, false)
	if len(scanner.renames) == 0 {
		return raw, nil
	}
	slices.SortFunc(scanner.renames, func(a, b keyRename) int { return a.start - b.start })
	output := make([]byte, 0, len(value))
	last := 0
	for _, rename := range scanner.renames {
		output = append(output, value[last:rename.start]...)
		output = append(output, '"')
		output = append(output, rename.name...)
		output = append(output, '"')
		last = rename.end
	}
	return append(output, value[last:]...), nil
}

// keyRename records a key to rename: data[start:end] is the quoted original key, and name is the new key name
type keyRename struct {
	start, end int
	name       string
}

// camelScanner locates message field names in valid JSON that need conversion to lowerCamelCase
type camelScanner struct {
	data    []byte
	renames []keyRename
}

// value scans a JSON value starting at i and returns the position after it; when opaque is true, it skips without recording renames
func (s *camelScanner) value(i int, opaque bool) int {
	i = s.space(i)
	switch s.data[i] {
	case '{':
		return s.object(i, opaque)
	case '[':
		i = s.space(i + 1)
		if s.data[i] == ']' {
			return i + 1
		}
		for {
			i = s.space(s.value(i, opaque))
			if s.data[i] == ']' {
				return i + 1
			}
			i++
		}
	case '"':
		return s.text(i)
	}
	for i < len(s.data) && !strings.ContainsRune(",}] \t\r\n", rune(s.data[i])) {
		i++
	}
	return i
}

// object scans an object starting at i: marks member names containing underscores for renaming if no camelCase sibling exists at the same level, skipping opaque field values
func (s *camelScanner) object(i int, opaque bool) int {
	type member struct {
		start, end int
		name       string
	}
	var members []member
	i = s.space(i + 1)
	for s.data[i] != '}' {
		start := i
		i = s.text(i)
		var name string
		_ = json.Unmarshal(s.data[start:i], &name)
		members = append(members, member{start, i, name})
		i = s.space(i)
		i = s.space(s.value(i+1, opaque || geminiOpaqueFields[geminiJSONName(name)]))
		if s.data[i] == ',' {
			i = s.space(i + 1)
		}
	}
	if opaque {
		return i + 1
	}
	for _, item := range members {
		camel := geminiJSONName(item.name)
		if camel == item.name || slices.ContainsFunc(members, func(other member) bool { return other.name == camel }) {
			continue
		}
		s.renames = append(s.renames, keyRename{item.start, item.end, camel})
	}
	return i + 1
}

// text returns the position immediately after the quoted string starting at i
func (s *camelScanner) text(i int) int {
	j := i + 1
	for {
		quote := j + bytes.IndexByte(s.data[j:], '"')
		escapes := 0
		for k := quote - 1; s.data[k] == '\\'; k-- {
			escapes++
		}
		if escapes%2 == 0 {
			return quote + 1
		}
		j = quote + 1
	}
}

// space returns the index of the first non-whitespace byte at or after i
func (s *camelScanner) space(i int) int {
	for i < len(s.data) && (s.data[i] == ' ' || s.data[i] == '\t' || s.data[i] == '\r' || s.data[i] == '\n') {
		i++
	}
	return i
}

// geminiJSONName converts a proto field name to its JSON name
func geminiJSONName(name string) string {
	if !strings.Contains(name, "_") {
		return name
	}
	var builder strings.Builder
	upper := false
	for _, char := range strings.TrimLeft(name, "_") {
		if char == '_' {
			upper = true
			continue
		}
		if upper {
			char, upper = unicode.ToUpper(char), false
		}
		builder.WriteRune(char)
	}
	if builder.Len() == 0 {
		return name
	}
	return builder.String()
}
