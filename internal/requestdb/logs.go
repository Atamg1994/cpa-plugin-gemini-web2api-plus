package requestdb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// Log is a WARN-or-higher log entry persisted in the store, with Seq as its write sequence number.
type Log struct {
	Seq int64 `json:"seq"`
	logging.Event
}

// LogQuery selects time range, severity, request ID, keyword filter, and pagination for stored logs.
type LogQuery struct {
	From time.Time
	To   time.Time
	// ErrorsOnly returns only ERROR entries when true.
	ErrorsOnly bool
	RequestID  string
	// Search matches the single-line formatted log text.
	Search string
	// Before starts from the newest entry when 0, otherwise returns entries with smaller sequence numbers.
	Before int64
	Limit  int
}

// LogPage is a page of stored logs; NextBefore is 0 when no older logs exist.
type LogPage struct {
	Items      []Log `json:"items"`
	NextBefore int64 `json:"next_before,omitempty"`
}

// RecordLog enqueues a WARN-or-higher log entry without waiting for disk flush.
func (store *Store) RecordLog(event logging.Event) {
	store.enqueue(write{log: &event})
}

// Logs flushes pending writes and returns a page of stored logs in reverse write order.
func (store *Store) Logs(ctx context.Context, query LogQuery) (LogPage, error) {
	store.flush()
	clause := ` WHERE time >= ? AND time < ?`
	args := []any{query.From.UnixMilli(), query.To.UnixMilli()}
	if query.ErrorsOnly {
		clause += ` AND level = 'ERROR'`
	}
	if query.RequestID != "" {
		clause += ` AND request_id = ?`
		args = append(args, query.RequestID)
	}
	if query.Search != "" {
		clause += ` AND text LIKE ? ESCAPE '\'`
		args = append(args, "%"+likeEscaper.Replace(query.Search)+"%")
	}
	if query.Before > 0 {
		clause += ` AND seq < ?`
		args = append(args, query.Before)
	}
	rows, err := store.reads.QueryContext(ctx, `SELECT seq, data FROM logs`+clause+` ORDER BY seq DESC LIMIT ?`, append(args, query.Limit+1)...)
	if err != nil {
		return LogPage{}, err
	}
	page := LogPage{Items: []Log{}}
	for rows.Next() {
		var entry Log
		var data string
		if err := rows.Scan(&entry.Seq, &data); err != nil {
			return LogPage{}, errors.Join(err, rows.Close())
		}
		if err := json.Unmarshal([]byte(data), &entry.Event); err != nil {
			return LogPage{}, errors.Join(err, rows.Close())
		}
		page.Items = append(page.Items, entry)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return LogPage{}, err
	}
	if len(page.Items) > query.Limit {
		page.Items = page.Items[:query.Limit]
		page.NextBefore = page.Items[len(page.Items)-1].Seq
	}
	return page, nil
}

// ClearLogs flushes pending writes, deletes logs saved before this startup or with publish seq <= through, and reclaims free pages.
func (store *Store) ClearLogs(ctx context.Context, through int64) error {
	store.flush()
	if _, err := store.db.ExecContext(ctx, `DELETE FROM logs WHERE seq <= ? OR json_extract(data, '$.seq') <= ?`, store.startLog, through); err != nil {
		return err
	}
	return reclaim(ctx, store.db)
}

// LogsHandler handles GET /api/logs, returning a page of stored logs filtered by time range, level, request ID, and keyword in reverse order.
func LogsHandler(store *Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		values := c.Request.URL.Query()
		from, to, err := parseUsageRange(values)
		if err != nil {
			writeError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		query := LogQuery{
			From: from, To: to, ErrorsOnly: strings.EqualFold(values.Get("level"), "ERROR"),
			RequestID: values.Get("request_id"), Search: strings.TrimSpace(values.Get("q")), Limit: 100,
		}
		if value := values.Get("before"); value != "" {
			if query.Before, err = strconv.ParseInt(value, 10, 64); err != nil {
				writeError(c, http.StatusBadRequest, "invalid_request", "before must be an integer")
				return
			}
		}
		page, err := store.Logs(c.Request.Context(), query)
		if err != nil {
			writeError(c, http.StatusInternalServerError, "logs_failed", err.Error())
			return
		}
		c.JSON(http.StatusOK, page)
	}
}
