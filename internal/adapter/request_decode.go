package adapter

import (
	"encoding/json"
	"io"
	"strings"

	"github.com/gin-gonic/gin"
)

func decodeRequest(c *gin.Context, target interface{}) error {
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return err
	}
	return json.Unmarshal(body, target)
}

// decodeGeminiRequest reads a native Gemini request, accepting both snake_case and camelCase field names per proto3 JSON rules
func decodeGeminiRequest(c *gin.Context, target interface{}) error {
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return err
	}
	if body, err = geminiCamelKeys(body); err != nil {
		return err
	}
	return json.Unmarshal(body, target)
}

func setUnsupportedParameters(c *gin.Context, parameters []string) {
	if len(parameters) == 0 {
		return
	}
	c.Header("X-Gemini-Web2API-Unsupported-Parameters", strings.Join(parameters, ","))
}
