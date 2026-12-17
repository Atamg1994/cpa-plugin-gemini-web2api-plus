package requestdb

import (
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"
)

// recordColumns lists columns selected for request record queries; the last column indicates whether a body was saved.
const recordColumns = `r.id, r.response_id, r.time, r.protocol, r.path, r.model, r.provider_model, r.account, r.status, r.state,
 r.duration_ms, r.first_event_ms, r.queue_ms, r.input_tokens, r.reasoning_tokens, r.reply_tokens, r.total_tokens,
 r.tool_calls, r.error, r.attempts, r.thinking, EXISTS(SELECT 1 FROM request_bodies b WHERE b.id = r.id)`

// searchColumns lists request record columns matched by keyword search.
var searchColumns = []string{"id", "response_id", "model", "provider_model", "account", "error"}

// likeEscaper escapes SQL LIKE wildcards for use with ESCAPE '\'.
var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// recordFilter builds SQL WHERE conditions and parameters for time range, dimension filters, status code, and keyword search.
func recordFilter(query UsageRecordQuery) (string, []any) {
	clause, args := filterSQL(query.Filters)
	clause = ` WHERE r.time >= ? AND r.time < ?` + strings.ReplaceAll(clause, " AND ", " AND r.")
	args = append([]any{query.From.UnixMilli(), query.To.UnixMilli()}, args...)
	if query.Status != 0 {
		clause += ` AND r.status = ?`
		args = append(args, query.Status)
	}
	if query.Search != "" {
		pattern := "%" + likeEscaper.Replace(query.Search) + "%"
		conditions := make([]string, len(searchColumns))
		for index, column := range searchColumns {
			conditions[index] = `r.` + column + ` LIKE ? ESCAPE '\'`
			args = append(args, pattern)
		}
		clause += ` AND (` + strings.Join(conditions, " OR ") + `)`
	}
	return clause, args
}

// scanRecord scans a single request record row.
func scanRecord(rows *sql.Rows) (UsageRecord, error) {
	var record UsageRecord
	var at int64
	var attempts string
	err := rows.Scan(&record.ID, &record.ResponseID, &at, &record.Protocol, &record.Path, &record.Model, &record.ProviderModel,
		&record.Account, &record.Status, &record.State, &record.DurationMS, &record.FirstEventMS, &record.QueueMS, &record.InputTokens,
		&record.ReasoningTokens, &record.ReplyTokens, &record.TotalTokens, &record.ToolCalls, &record.Error, &attempts, &record.Thinking, &record.HasBody)
	if err != nil {
		return record, err
	}
	record.Time = time.UnixMilli(at).UTC()
	if err := json.Unmarshal([]byte(attempts), &record.Attempts); err != nil {
		return record, err
	}
	return record, nil
}

// exportPageSize is the batch size per query during CSV export, releasing the read connection between batches.
const exportPageSize = 1000

// Records returns a page of request records in reverse completion order.
func (store *Store) Records(ctx context.Context, query UsageRecordQuery) (UsageRecordPage, error) {
	store.flush()
	return store.recordPage(ctx, query)
}

// pageEnd returns the upper time bound for a record page, tightening to the cursor millisecond when earlier than query.To so the index scan starts at the cursor.
func pageEnd(query UsageRecordQuery) time.Time {
	if query.Before != nil {
		if bound := query.Before.Time.Add(time.Millisecond); bound.Before(query.To) {
			return bound
		}
	}
	return query.To
}

// recordPage queries a single page of request records.
func (store *Store) recordPage(ctx context.Context, query UsageRecordQuery) (UsageRecordPage, error) {
	before := query.Before
	query.To = pageEnd(query)
	clause, args := recordFilter(query)
	if before != nil {
		clause += ` AND (r.time < ? OR r.id < ?)`
		args = append(args, before.Time.UnixMilli(), before.ID)
	}
	rows, err := store.reads.QueryContext(ctx, `SELECT `+recordColumns+` FROM requests r`+clause+
		` ORDER BY r.time DESC, r.id DESC LIMIT ?`, append(args, query.Limit+1)...)
	if err != nil {
		return UsageRecordPage{}, err
	}
	page := UsageRecordPage{Items: []UsageRecord{}}
	for rows.Next() {
		record, err := scanRecord(rows)
		if err != nil {
			return UsageRecordPage{}, errors.Join(err, rows.Close())
		}
		page.Items = append(page.Items, record)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return UsageRecordPage{}, err
	}
	if len(page.Items) > query.Limit {
		page.Items = page.Items[:query.Limit]
		last := page.Items[len(page.Items)-1]
		page.NextCursor = encodeUsageCursor(UsageCursor{Time: last.Time, ID: last.ID})
	}
	return page, nil
}

// csvHeader lists column names for CSV exports.
var csvHeader = []string{
	"time", "id", "response_id", "protocol", "path", "model", "provider_model", "thinking", "account", "status", "state", "duration_ms",
	"first_event_ms", "queue_ms", "input_tokens", "reasoning_tokens", "reply_tokens", "total_tokens", "tool_calls", "error", "attempts",
}

// csvText prefixes a single quote to strings that spreadsheets might interpret as formulas.
func csvText(value string) string {
	if value != "" && strings.ContainsRune("=+-@\t\r", rune(value[0])) {
		return "'" + value
	}
	return value
}

// ExportRecords writes all matching request records in range as UTF-8 CSV with BOM in reverse completion order.
func (store *Store) ExportRecords(ctx context.Context, query UsageRecordQuery, output io.Writer) error {
	store.flush()
	if _, err := io.WriteString(output, "\xef\xbb\xbf"); err != nil {
		return err
	}
	writer := csv.NewWriter(output)
	if err := writer.Write(csvHeader); err != nil {
		return err
	}
	integer := func(value int64) string { return strconv.FormatInt(value, 10) }
	query.Before, query.Limit = nil, exportPageSize
	for {
		page, err := store.recordPage(ctx, query)
		if err != nil {
			return err
		}
		for _, record := range page.Items {
			attempts, err := json.Marshal(record.Attempts)
			if err != nil {
				return err
			}
			if err := writer.Write([]string{
				record.Time.Format(time.RFC3339Nano), record.ID, record.ResponseID, record.Protocol, csvText(record.Path),
				csvText(record.Model), csvText(record.ProviderModel), record.Thinking, csvText(record.Account), strconv.Itoa(record.Status), record.State,
				integer(record.DurationMS), integer(record.FirstEventMS), integer(record.QueueMS), integer(record.InputTokens),
				integer(record.ReasoningTokens), integer(record.ReplyTokens), integer(record.TotalTokens), strconv.Itoa(record.ToolCalls),
				csvText(record.Error), string(attempts),
			}); err != nil {
				return err
			}
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			return err
		}
		if page.NextCursor == "" {
			return nil
		}
		last := page.Items[len(page.Items)-1]
		query.Before = &UsageCursor{Time: last.Time, ID: last.ID}
	}
}
