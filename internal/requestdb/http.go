package requestdb

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/gin-gonic/gin"
)

// usageMaxSpan is the maximum allowed time range for a single usage query.
const usageMaxSpan = 93 * 24 * time.Hour

// usageMaxBuckets is the maximum allowed bucket count for a single usage query.
const usageMaxBuckets = 1500

// usageBucketSizes lists manually selectable bucket durations.
var usageBucketSizes = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 24 * time.Hour}

// writeError writes an admin API error response.
func writeError(c *gin.Context, status int, code string, message string) {
	c.JSON(status, gin.H{"error": gin.H{"code": code, "message": message}})
}

// autoUsageBucket chooses an automatic bucket duration based on the time span length.
func autoUsageBucket(span time.Duration) time.Duration {
	switch {
	case span <= 2*time.Hour:
		return time.Minute
	case span <= 12*time.Hour:
		return 5 * time.Minute
	case span <= 8*24*time.Hour:
		return time.Hour
	}
	return 24 * time.Hour
}

// parseUsageRange parses from and to, validating their ordering and maximum span.
func parseUsageRange(values url.Values) (time.Time, time.Time, error) {
	from, err := time.Parse(time.RFC3339, values.Get("from"))
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("from must be an RFC 3339 timestamp")
	}
	to, err := time.Parse(time.RFC3339, values.Get("to"))
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("to must be an RFC 3339 timestamp")
	}
	if !from.Before(to) {
		return time.Time{}, time.Time{}, fmt.Errorf("from must be earlier than to")
	}
	if to.Sub(from) > usageMaxSpan {
		return time.Time{}, time.Time{}, fmt.Errorf("time range cannot exceed 93 days")
	}
	return from.UTC(), to.UTC(), nil
}

// parseUsageFilters parses comma-separated filter values per dimension, ignoring empty and duplicate values.
func parseUsageFilters(values url.Values) UsageFilters {
	filters := UsageFilters{}
	for _, dimension := range UsageDimensions {
		for _, value := range values[dimension] {
			for _, item := range strings.Split(value, ",") {
				if item = strings.TrimSpace(item); item != "" && !slices.Contains(filters[dimension], item) {
					filters[dimension] = append(filters[dimension], item)
				}
			}
		}
	}
	return filters
}

// UsageHandler handles GET /api/usage, returning a usage report for the requested time range.
func UsageHandler(store *Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		values := c.Request.URL.Query()
		from, to, err := parseUsageRange(values)
		if err != nil {
			writeError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		query := UsageQuery{From: from, To: to, Location: time.UTC, Filters: parseUsageFilters(values), Stack: "model"}
		if name := values.Get("tz"); name != "" {
			if query.Location, err = time.LoadLocation(name); err != nil {
				writeError(c, http.StatusBadRequest, "invalid_request", "tz must be an IANA timezone name")
				return
			}
		}
		query.Bucket = autoUsageBucket(to.Sub(from))
		if value := values.Get("bucket"); value != "" && value != "auto" {
			seconds, err := strconv.Atoi(value)
			query.Bucket = time.Duration(seconds) * time.Second
			if err != nil || !slices.Contains(usageBucketSizes, query.Bucket) {
				writeError(c, http.StatusBadRequest, "invalid_request", "bucket must be auto, 60, 300, 900, 3600, or 86400")
				return
			}
		}
		if to.Sub(from)/query.Bucket > usageMaxBuckets {
			writeError(c, http.StatusBadRequest, "invalid_request", fmt.Sprintf("bucket count exceeds %d; choose a larger bucket size", usageMaxBuckets))
			return
		}
		if value := values.Get("stack"); value != "" {
			if !slices.Contains(UsageDimensions, value) {
				writeError(c, http.StatusBadRequest, "invalid_request", "stack must be model, account, protocol, or state")
				return
			}
			query.Stack = value
		}
		report, err := store.Usage(c.Request.Context(), query)
		if err != nil {
			writeError(c, http.StatusInternalServerError, "usage_failed", err.Error())
			return
		}
		c.JSON(http.StatusOK, report)
	}
}

// parseUsageRecordQuery parses time range, filters, status code, search query, and pagination params for request records.
func parseUsageRecordQuery(values url.Values) (UsageRecordQuery, error) {
	from, to, err := parseUsageRange(values)
	if err != nil {
		return UsageRecordQuery{}, err
	}
	query := UsageRecordQuery{
		From: from, To: to, Filters: parseUsageFilters(values),
		Search: strings.TrimSpace(values.Get("q")), Limit: 50,
	}
	if value := values.Get("cursor"); value != "" {
		if query.Before, err = decodeUsageCursor(value); err != nil {
			return UsageRecordQuery{}, err
		}
	}
	if value := values.Get("status"); value != "" {
		if query.Status, err = strconv.Atoi(value); err != nil || query.Status < 100 || query.Status > 599 {
			return UsageRecordQuery{}, fmt.Errorf("status must be a valid HTTP status code")
		}
	}
	if value := values.Get("limit"); value != "" {
		if query.Limit, err = strconv.Atoi(value); err != nil || query.Limit < 1 || query.Limit > 200 {
			return UsageRecordQuery{}, fmt.Errorf("limit must be between 1 and 200")
		}
	}
	return query, nil
}

// RecordsHandler handles GET /api/usage/records, returning a page of request records in reverse chronological order.
func RecordsHandler(store *Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		query, err := parseUsageRecordQuery(c.Request.URL.Query())
		if err != nil {
			writeError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		page, err := store.Records(c.Request.Context(), query)
		if err != nil {
			writeError(c, http.StatusInternalServerError, "usage_records_failed", err.Error())
			return
		}
		c.JSON(http.StatusOK, page)
	}
}

// ExportHandler handles GET /api/usage/records.csv, streaming all matching request records in range as a CSV attachment.
func ExportHandler(store *Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		query, err := parseUsageRecordQuery(c.Request.URL.Query())
		if err != nil {
			writeError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		name := fmt.Sprintf("usage-%s-%s.csv", query.From.Format("20060102T150405Z"), query.To.Format("20060102T150405Z"))
		c.Header("Content-Type", "text/csv; charset=utf-8")
		c.Header("Content-Disposition", `attachment; filename="`+name+`"`)
		c.Header("Cache-Control", "no-store")
		c.Status(http.StatusOK)
		if err := store.ExportRecords(c.Request.Context(), query, c.Writer); err != nil {
			logging.Warn(logging.SourceService, "failed to export request records", "error", err)
		}
	}
}

// BodyHandler handles GET /api/requests/:id/body, returning the saved truncated request/response bodies.
func BodyHandler(store *Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		body, err := store.RequestBody(c.Request.Context(), c.Param("id"))
		if errors.Is(err, ErrRequestBodyNotFound) {
			writeError(c, http.StatusNotFound, "request_body_not_found", err.Error())
			return
		}
		if err != nil {
			writeError(c, http.StatusInternalServerError, "request_body_failed", err.Error())
			return
		}
		c.JSON(http.StatusOK, body)
	}
}
