package adapter

import "encoding/json"

// responsesInputCount returns the number of items in Responses input, counting a string input as 1
func responsesInputCount(raw json.RawMessage) int {
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) == nil {
		return len(items)
	}
	if len(raw) > 0 {
		return 1
	}
	return 0
}

// geminiToolCount returns the total count of function declarations and built-in tools in Gemini tools
func geminiToolCount(raw json.RawMessage) int {
	var tools []map[string]json.RawMessage
	if json.Unmarshal(raw, &tools) != nil {
		return 0
	}
	count := 0
	for _, tool := range tools {
		for key, value := range tool {
			var declarations []json.RawMessage
			if key == "functionDeclarations" || key == "function_declarations" {
				if json.Unmarshal(value, &declarations) == nil {
					count += len(declarations)
				}
				continue
			}
			count++
		}
	}
	return count
}
