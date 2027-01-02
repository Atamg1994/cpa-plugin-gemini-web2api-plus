package adapter

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/gin-gonic/gin"
)

// geminiCacheTTL is the default explicit cache TTL when neither ttl nor expireTime is specified, matching the Gemini API default of 1 hour
const geminiCacheTTL = time.Hour

// maxGeminiCaches caps in-memory explicit cache entries, evicting soonest-to-expire entries first.
const maxGeminiCaches = 256

// geminiCache holds an explicit cache: cached system instruction, contents, tools, and resource metadata
type geminiCache struct {
	name        string
	model       string
	displayName string
	created     time.Time
	updated     time.Time
	expires     time.Time
	tokens      int
	request     GeminiGenerateContentRequest
}

// geminiCaches stores explicit caches by resource name; expired caches are evicted on access and creation
var geminiCaches = struct {
	sync.Mutex
	items map[string]*geminiCache
}{items: make(map[string]*geminiCache)}

// geminiCacheRequest represents a cachedContents create or update request
type geminiCacheRequest struct {
	Model             string          `json:"model"`
	DisplayName       string          `json:"displayName"`
	Contents          []GeminiContent `json:"contents"`
	SystemInstruction *GeminiContent  `json:"systemInstruction"`
	Tools             json.RawMessage `json:"tools"`
	ToolConfig        json.RawMessage `json:"toolConfig"`
	TTL               string          `json:"ttl"`
	ExpireTime        string          `json:"expireTime"`
}

// expiration computes expireTime or now+ttl; ok is false if neither is set, and returns an error if both are set
func (request geminiCacheRequest) expiration(now time.Time) (time.Time, bool, error) {
	if request.ExpireTime != "" && request.TTL != "" {
		return time.Time{}, false, fmt.Errorf("Invalid value at 'cached_content' (oneof), oneof field 'expiration' is already set. Cannot set both 'ttl' and 'expireTime'")
	}
	if request.ExpireTime != "" {
		value, err := time.Parse(time.RFC3339Nano, request.ExpireTime)
		if err != nil {
			return time.Time{}, false, fmt.Errorf("expireTime: %w", err)
		}
		return value, true, nil
	}
	if request.TTL != "" {
		ttl, err := time.ParseDuration(request.TTL)
		if err != nil || ttl <= 0 {
			return time.Time{}, false, fmt.Errorf("ttl %q must be a positive duration such as \"300s\"", request.TTL)
		}
		return now.Add(ttl), true, nil
	}
	return time.Time{}, false, nil
}

// geminiCacheName normalizes a cache resource name, accepting cachedContents/{id} or {id}
func geminiCacheName(value string) string {
	return "cachedContents/" + strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(value), "/"), "cachedContents/")
}

// lookupGeminiCache returns a copy of an unexpired cache, deleting expired caches on lookup
func lookupGeminiCache(name string) (*geminiCache, bool) {
	geminiCaches.Lock()
	defer geminiCaches.Unlock()
	cache, ok := geminiCaches.items[geminiCacheName(name)]
	if !ok {
		return nil, false
	}
	if !time.Now().Before(cache.expires) {
		delete(geminiCaches.items, cache.name)
		return nil, false
	}
	snapshot := *cache
	return &snapshot, true
}

// geminiCacheObject holds CachedContent resource metadata with fields ordered by proto field number
type geminiCacheObject struct {
	Name          string `json:"name"`
	Model         string `json:"model"`
	CreateTime    string `json:"createTime"`
	UpdateTime    string `json:"updateTime"`
	ExpireTime    string `json:"expireTime"`
	DisplayName   string `json:"displayName,omitempty"`
	UsageMetadata struct {
		TotalTokenCount int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
}

// object returns the CachedContent resource metadata
func (cache *geminiCache) object() geminiCacheObject {
	object := geminiCacheObject{
		Name: cache.name, Model: "models/" + cache.model, DisplayName: cache.displayName,
		CreateTime: cache.created.Format(time.RFC3339Nano), UpdateTime: cache.updated.Format(time.RFC3339Nano), ExpireTime: cache.expires.Format(time.RFC3339Nano),
	}
	object.UsageMetadata.TotalTokenCount = cache.tokens
	return object
}

// applyGeminiCache prepends cached system instruction, contents, and tools to the request and inherits cached toolConfig if unset; writes 404 and returns false if missing or expired
func applyGeminiCache(c *gin.Context, name string, request *GeminiGenerateContentRequest) (*geminiCache, bool) {
	if strings.TrimSpace(name) == "" {
		return nil, true
	}
	cache, ok := lookupGeminiCache(name)
	if !ok {
		writeGeminiError(c, http.StatusNotFound, "NOT_FOUND", fmt.Sprintf("cachedContent %q was not found or has expired", geminiCacheName(name)))
		return nil, false
	}
	cached := cache.request
	if cached.SystemInstruction != nil {
		system := *cached.SystemInstruction
		if request.SystemInstruction != nil {
			system.Parts = append(slices.Clone(system.Parts), request.SystemInstruction.Parts...)
		}
		request.SystemInstruction = &system
	}
	request.Contents = append(slices.Clone(cached.Contents), request.Contents...)
	if tools := mergeGeminiTools(cached.Tools, request.Tools); tools != nil {
		request.Tools = tools
	}
	if len(request.ToolConfig) == 0 || string(request.ToolConfig) == "null" {
		request.ToolConfig = cached.ToolConfig
	}
	request.CachedContent = ""
	return cache, true
}

// mergeGeminiTools returns cached tool groups followed by request tool groups, or nil if both are empty
func mergeGeminiTools(cached, requested json.RawMessage) json.RawMessage {
	var groups, more []json.RawMessage
	_ = json.Unmarshal(cached, &groups)
	_ = json.Unmarshal(requested, &more)
	if len(groups)+len(more) == 0 {
		return nil
	}
	merged, _ := json.Marshal(append(groups, more...))
	return merged
}

// cacheUsage writes the cached token count into usageMetadata.cachedContentTokenCount
func (cache *geminiCache) cacheUsage(usage gin.H) gin.H {
	if cache != nil && usage != nil {
		usage["cachedContentTokenCount"] = cache.tokens
	}
	return usage
}

// GeminiCacheCreateHandler stores cached content and counts its tokens using the generation prompt encoding
func GeminiCacheCreateHandler(pool *balancer.AccountPool) gin.HandlerFunc {
	return func(c *gin.Context) {
		var request geminiCacheRequest
		if err := decodeGeminiRequest(c, &request); err != nil {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
		model := strings.TrimPrefix(strings.TrimSpace(request.Model), "models/")
		if model == "" {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "cachedContent model is required")
			return
		}
		if err := modelKnown(c.Request.Context(), pool, model); err != nil {
			writeGeminiError(c, upstreamStatus(err), geminiUpstreamStatus(err), err.Error())
			return
		}
		now := time.Now().UTC()
		expires, ok, err := request.expiration(now)
		if err != nil {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
		if !ok {
			expires = now.Add(geminiCacheTTL)
		}
		cached := GeminiGenerateContentRequest{Contents: request.Contents, SystemInstruction: request.SystemInstruction, Tools: request.Tools, ToolConfig: request.ToolConfig}
		if len(cached.Contents) == 0 && (cached.SystemInstruction == nil || len(cached.SystemInstruction.Parts) == 0) {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "cachedContent requires contents or systemInstruction")
			return
		}
		tokens, err := geminiPromptTokens(c, pool, cached)
		if err != nil {
			writeGeminiError(c, upstreamStatus(err), geminiUpstreamStatus(err), err.Error())
			return
		}
		cache := &geminiCache{
			name: "cachedContents/" + strings.ToLower(rand.Text()), model: model, displayName: request.DisplayName,
			created: now, updated: now, expires: expires.UTC(), tokens: tokens, request: cached,
		}
		geminiCaches.Lock()
		maps.DeleteFunc(geminiCaches.items, func(_ string, item *geminiCache) bool { return !now.Before(item.expires) })
		for len(geminiCaches.items) >= maxGeminiCaches {
			var oldestKey string
			var oldestExp time.Time
			for k, item := range geminiCaches.items {
				if oldestKey == "" || item.expires.Before(oldestExp) {
					oldestKey, oldestExp = k, item.expires
				}
			}
			if oldestKey == "" {
				break
			}
			delete(geminiCaches.items, oldestKey)
		}
		geminiCaches.items[cache.name] = cache
		object := cache.object()
		geminiCaches.Unlock()
		c.JSON(http.StatusOK, object)
	}
}

// GeminiCacheListHandler lists unexpired caches paginated newest-first by creation time
func GeminiCacheListHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		size := 10
		if raw := c.Query("pageSize"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 0 {
				writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "pageSize must be a non-negative integer")
				return
			}
			if value > 0 {
				size = min(value, 1000)
			}
		}
		now := time.Now()
		geminiCaches.Lock()
		maps.DeleteFunc(geminiCaches.items, func(_ string, cache *geminiCache) bool { return !now.Before(cache.expires) })
		items := slices.Collect(maps.Values(geminiCaches.items))
		slices.SortFunc(items, func(a, b *geminiCache) int { return cmpCache(a, b) })
		start := 0
		if token := c.Query("pageToken"); token != "" {
			start = slices.IndexFunc(items, func(cache *geminiCache) bool { return cache.name == token }) + 1
			if start == 0 {
				geminiCaches.Unlock()
				writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid pageToken")
				return
			}
		}
		page := items[start:min(start+size, len(items))]
		objects := make([]geminiCacheObject, len(page))
		for index, cache := range page {
			objects[index] = cache.object()
		}
		geminiCaches.Unlock()
		response := gin.H{}
		if len(objects) > 0 {
			response["cachedContents"] = objects
		}
		if start+size < len(items) {
			response["nextPageToken"] = page[len(page)-1].name
		}
		c.JSON(http.StatusOK, response)
	}
}

// cmpCache orders caches newest-first by creation time, breaking ties by name
func cmpCache(a, b *geminiCache) int {
	if order := b.created.Compare(a.created); order != 0 {
		return order
	}
	return strings.Compare(a.name, b.name)
}

// GeminiCacheGetHandler returns cache resource metadata
func GeminiCacheGetHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		cache, ok := lookupGeminiCache(c.Param("cache"))
		if !ok {
			writeGeminiCacheNotFound(c)
			return
		}
		c.JSON(http.StatusOK, cache.object())
	}
}

// GeminiCacheUpdateHandler updates cache expiration and displayName per updateMask, or updates whichever of those fields are present when updateMask is omitted
func GeminiCacheUpdateHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		var request geminiCacheRequest
		if err := decodeGeminiRequest(c, &request); err != nil {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
		now := time.Now().UTC()
		expires, hasExpiration, err := request.expiration(now)
		if err != nil {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
		expiration, displayName := hasExpiration, request.DisplayName != ""
		if mask := c.Query("updateMask"); mask != "" {
			expiration, displayName = false, false
			for _, path := range strings.Split(mask, ",") {
				switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(path), "_", "")) {
				case "ttl", "expiretime", "expiration":
					expiration = true
				case "displayname":
					displayName = true
				default:
					writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("updateMask field %q cannot be updated; updatable fields are ttl, expireTime and displayName", path))
					return
				}
			}
			if expiration && !hasExpiration {
				writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "updateMask names the expiration but the request has no ttl or expireTime")
				return
			}
		}
		if !expiration && !displayName {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "cachedContent update requires ttl, expireTime or displayName")
			return
		}
		geminiCaches.Lock()
		cache, ok := geminiCaches.items[geminiCacheName(c.Param("cache"))]
		if ok && !now.Before(cache.expires) {
			delete(geminiCaches.items, cache.name)
			ok = false
		}
		if ok {
			if expiration {
				cache.expires = expires.UTC()
			}
			if displayName {
				cache.displayName = request.DisplayName
			}
			cache.updated = now
		}
		var object geminiCacheObject
		if ok {
			object = cache.object()
		}
		geminiCaches.Unlock()
		if !ok {
			writeGeminiCacheNotFound(c)
			return
		}
		c.JSON(http.StatusOK, object)
	}
}

// GeminiCacheDeleteHandler deletes a cache
func GeminiCacheDeleteHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		cache, ok := lookupGeminiCache(c.Param("cache"))
		if !ok {
			writeGeminiCacheNotFound(c)
			return
		}
		geminiCaches.Lock()
		delete(geminiCaches.items, cache.name)
		geminiCaches.Unlock()
		c.JSON(http.StatusOK, gin.H{})
	}
}

// writeGeminiCacheNotFound writes the official 403 error when a cachedContent resource is missing or expired
func writeGeminiCacheNotFound(c *gin.Context) {
	writeGeminiError(c, http.StatusForbidden, "PERMISSION_DENIED", "CachedContent not found (or permission denied)")
}
