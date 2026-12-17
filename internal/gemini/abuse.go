package gemini

import (
	"context"
	"strconv"
	"time"
)

// AbuseStatus is the account restriction status returned by GPRiHf on page load; Restricted=false means no restriction flag.
type AbuseStatus struct {
	Restricted bool   `json:"restricted"`
	Code       int    `json:"code,omitempty"`
	Signal     string `json:"signal,omitempty"`
}

// AbuseStatus returns the restriction status read during the most recent initialization, or nil for guest sessions or before initialization.
func (c *Client) AbuseStatus() *AbuseStatus {
	return c.abuse.Load()
}

// fetchAbuseStatus queries the account restriction status via the GPRiHf RPC used on page load.
func (c *Client) fetchAbuseStatus(ctx context.Context, bootstrap Bootstrap) (AbuseStatus, error) {
	payload, err := c.batchExecute(ctx, bootstrap, batchRequest{rpcID: "GPRiHf", payload: "[]", sourcePath: "/app", language: bootstrap.Language, extension: "[]"})
	if err != nil {
		return AbuseStatus{}, err
	}
	return parseAbuseStatus(payload), nil
}

// parseAbuseStatus parses the GPRiHf payload like the web frontend: [] for normal accounts; when a usage-limit policy warning is present, payload[0] is the alert record, [0][0] is the issued microsecond timestamp, and [0][2][0] is the violation type code (the frontend shows a usage-limit warning card when both are non-zero).
func parseAbuseStatus(payload []any) AbuseStatus {
	info, _ := arrayAt(payload, 0)
	if len(info) == 0 {
		return AbuseStatus{}
	}
	issued := unixSecondsMicro(info, 0)
	code, _ := intAt(info, 2, 0)
	if issued == 0 || code == 0 {
		return AbuseStatus{}
	}
	return AbuseStatus{
		Restricted: true,
		Code:       code,
		Signal:     time.Unix(issued, 0).UTC().Format(time.RFC3339),
	}
}

// unixSecondsMicro reads a microsecond timestamp field and converts it to Unix seconds, supporting both JSON numbers and strings.
func unixSecondsMicro(values []any, path ...int) int64 {
	raw, ok := valueAt(values, path...)
	if !ok {
		return 0
	}
	switch value := raw.(type) {
	case float64:
		return int64(value) / 1_000_000
	case string:
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return 0
		}
		return parsed / 1_000_000
	default:
		return 0
	}
}
