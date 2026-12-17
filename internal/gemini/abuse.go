package gemini

import (
	"context"
	"strconv"
	"time"
)

// AbuseStatus holds the account anomaly status returned by GPRiHf on page load; Restricted=false indicates no anomaly flag.
type AbuseStatus struct {
	Restricted bool   `json:"restricted"`
	Code       int    `json:"code,omitempty"`
	Signal     string `json:"signal,omitempty"`
}

// AbuseStatus returns the account anomaly status read during the most recent initialization, or nil for guest sessions or before initialization.
func (c *Client) AbuseStatus() *AbuseStatus {
	return c.abuse.Load()
}

// fetchAbuseStatus reads the account anomaly status via the GPRiHf RPC used during web page load.
func (c *Client) fetchAbuseStatus(ctx context.Context, bootstrap Bootstrap, reqID int64) (AbuseStatus, error) {
	payload, err := c.batchExecute(ctx, bootstrap, batchRequest{rpcID: "GPRiHf", payload: "[]", sourcePath: "/app", language: bootstrap.Language, extension: "[]", reqID: reqID})
	if err != nil {
		return AbuseStatus{}, err
	}
	return parseAbuseStatus(payload), nil
}

// parseAbuseStatus parses the GPRiHf payload matching the web frontend: [] for normal accounts; when a usage-limit policy warning is present, payload[0] is the alert record with issued microsecond timestamp at [0][0] and violation type code at [0][2][0] (the web UI shows the warning card when both are non-zero).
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

// unixSecondsMicro reads a microsecond timestamp field and converts it to Unix seconds, supporting both JSON numbers and string encodings.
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
