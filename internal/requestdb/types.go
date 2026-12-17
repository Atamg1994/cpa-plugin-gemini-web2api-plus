package requestdb

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// ErrRequestBodyNotFound indicates no request body was saved for the request.
var ErrRequestBodyNotFound = errors.New("request body not found")

// UsageDimensions lists dimensions available for usage filtering and grouping; names match columns on requests and rollup tables.
var UsageDimensions = []string{"model", "account", "protocol", "state"}

// UsageFilters restricts aggregated requests by dimension; multiple values within a dimension are ORed.
type UsageFilters map[string][]string

// UsageQuery specifies the time range, bucket size, timezone, filters, and stack dimension for usage stats.
type UsageQuery struct {
	From     time.Time
	To       time.Time
	Bucket   time.Duration
	Location *time.Location
	Filters  UsageFilters
	Stack    string
}

// UsageLatency summarizes mean and percentile latencies for a set of requests.
type UsageLatency struct {
	AvgMS float64 `json:"avg_ms"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
}

// UsageStats summarizes outcomes, tokens, and latencies for a set of requests; tool_calls count as succeeded.
type UsageStats struct {
	Requests        int64        `json:"requests"`
	Succeeded       int64        `json:"succeeded"`
	Failed          int64        `json:"failed"`
	Canceled        int64        `json:"canceled"`
	RateLimited     int64        `json:"rate_limited"`
	InputTokens     int64        `json:"input_tokens"`
	ReasoningTokens int64        `json:"reasoning_tokens"`
	ReplyTokens     int64        `json:"reply_tokens"`
	TotalTokens     int64        `json:"total_tokens"`
	Duration        UsageLatency `json:"duration"`
	FirstEvent      UsageLatency `json:"first_event"`
	QueueAvgMS      float64      `json:"queue_avg_ms"`
	LastAt          *time.Time   `json:"last_at,omitempty"`
}

// UsageBucket holds a single time bucket's stats, equivalent Gemini API USD cost, and count of priced requests.
type UsageBucket struct {
	At             time.Time `json:"at"`
	Cost           float64   `json:"cost"`
	PricedRequests int64     `json:"priced_requests"`
	UsageStats
}

// UsageGroup holds stats for one dimension value.
type UsageGroup struct {
	Key string `json:"key"`
	UsageStats
}

// UsagePair holds stats for an account-and-model combination.
type UsagePair struct {
	Account string `json:"account"`
	Model   string `json:"model"`
	UsageStats
}

// UsageSeries holds per-bucket request and token counts for one dimension value in a stacked chart; Other aggregates remaining values outside top ranks.
type UsageSeries struct {
	Key      string  `json:"key"`
	Other    bool    `json:"other,omitempty"`
	Requests []int64 `json:"requests"`
	Tokens   []int64 `json:"tokens"`
}

// UsageRecent summarizes requests and tokens over the last few minutes for current throughput.
type UsageRecent struct {
	Minutes  int   `json:"minutes"`
	Requests int64 `json:"requests"`
	Tokens   int64 `json:"tokens"`
}

// UsageReport returns summary totals, previous period, current throughput, equivalent cost, bucketed trends, stacked series, breakdowns, and filter options for the usage dashboard.
type UsageReport struct {
	From                   time.Time               `json:"from"`
	To                     time.Time               `json:"to"`
	BucketSeconds          int64                   `json:"bucket_seconds"`
	GeneratedAt            time.Time               `json:"generated_at"`
	LatestAt               *time.Time              `json:"latest_at,omitempty"`
	Totals                 UsageStats              `json:"totals"`
	Previous               UsageStats              `json:"previous"`
	Cost                   float64                 `json:"cost"`
	PreviousCost           float64                 `json:"previous_cost"`
	PricedRequests         int64                   `json:"priced_requests"`
	PreviousPricedRequests int64                   `json:"previous_priced_requests"`
	Recent                 UsageRecent             `json:"recent"`
	Buckets                []UsageBucket           `json:"buckets"`
	StackBy                string                  `json:"stack_by"`
	Series                 []UsageSeries           `json:"series"`
	Groups                 map[string][]UsageGroup `json:"groups"`
	Pairs                  []UsagePair             `json:"pairs"`
	Options                map[string][]string     `json:"options"`
}

// UsageRecordQuery specifies time range, filters, status code, keyword search, and pagination cursor for request records.
type UsageRecordQuery struct {
	From    time.Time
	To      time.Time
	Filters UsageFilters
	Status  int
	Search  string
	Before  *UsageCursor
	Limit   int
}

// UsageCursor identifies the pagination position for request records; the next page starts with older records after this one.
type UsageCursor struct {
	Time time.Time
	ID   string
}

// encodeUsageCursor encodes a pagination cursor into a URL-safe string.
func encodeUsageCursor(cursor UsageCursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(cursor.Time.UnixMilli(), 10) + "|" + cursor.ID))
}

// decodeUsageCursor decodes a pagination cursor produced by encodeUsageCursor.
func decodeUsageCursor(value string) (*UsageCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("invalid cursor")
	}
	at, id, found := strings.Cut(string(raw), "|")
	milliseconds, err := strconv.ParseInt(at, 10, 64)
	if !found || err != nil || id == "" {
		return nil, fmt.Errorf("invalid cursor")
	}
	return &UsageCursor{Time: time.UnixMilli(milliseconds).UTC(), ID: id}, nil
}

// UsageRecord is a ledger entry for a completed request; Model is the requested public model and ProviderModel is the model that actually served it.
type UsageRecord struct {
	ID              string            `json:"id"`
	ResponseID      string            `json:"response_id"`
	Time            time.Time         `json:"time"`
	Protocol        string            `json:"protocol"`
	Path            string            `json:"path"`
	Model           string            `json:"model"`
	ProviderModel   string            `json:"provider_model"`
	Thinking        string            `json:"thinking"`
	Account         string            `json:"account"`
	Status          int               `json:"status"`
	State           string            `json:"state"`
	DurationMS      int64             `json:"duration_ms"`
	FirstEventMS    int64             `json:"first_event_ms"`
	QueueMS         int64             `json:"queue_ms"`
	InputTokens     int64             `json:"input_tokens"`
	ReasoningTokens int64             `json:"reasoning_tokens"`
	ReplyTokens     int64             `json:"reply_tokens"`
	TotalTokens     int64             `json:"total_tokens"`
	ToolCalls       int               `json:"tool_calls"`
	Error           string            `json:"error"`
	Attempts        []logging.Attempt `json:"attempts"`
	HasBody         bool              `json:"has_body"`
}

// UsageRecordPage is a page of request records in reverse completion order; NextCursor is empty when no older records exist.
type UsageRecordPage struct {
	Items      []UsageRecord `json:"items"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

// RequestBody holds the truncated request/response bodies and original byte sizes for a request.
type RequestBody struct {
	ID           string    `json:"id"`
	Time         time.Time `json:"time"`
	Request      string    `json:"request"`
	RequestSize  int64     `json:"request_size"`
	Response     string    `json:"response"`
	ResponseSize int64     `json:"response_size"`
}
