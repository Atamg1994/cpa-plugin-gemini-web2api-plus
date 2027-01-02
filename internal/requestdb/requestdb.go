// Package requestdb persists request usage, hourly and local-day rollups, optional gzip-compressed truncated bodies, and WARN+ logs in local SQLite, and provides usage and log query APIs.
package requestdb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/klauspost/compress/gzip"
	_ "modernc.org/sqlite"
)

// BodyLimit is the maximum number of bytes stored per request or response body.
const BodyLimit = 64 << 10

// usageRetention is how long request records and rollups are retained.
const usageRetention = 90 * 24 * time.Hour

// bodyRetention is the maximum number of recent request bodies retained.
const bodyRetention = 1000

// responseRetention is how long stored Responses are retained, matching OpenAI's 30-day retention.
const responseRetention = 30 * 24 * time.Hour

// GeneratedRetention is how long generated videos and thumbnails are retained, matching Gemini API's 2-day server retention.
const GeneratedRetention = 48 * time.Hour

// FilesLimit is the total byte cap for the files directory; oldest files are pruned when exceeded.
const FilesLimit = 4 << 30

// pruneInterval is how often expired data is pruned and free pages reclaimed.
const pruneInterval = time.Hour

// batchLimit is the maximum number of records merged into a single write transaction.
const batchLimit = 256

// commitWindow is how long the writer goroutine waits after receiving a record to coalesce subsequent writes.
const commitWindow = 200 * time.Millisecond

// queueLimit is the maximum number of pending writes before new items are dropped.
const queueLimit = 4096

// hourMS is the number of milliseconds in an hour.
const hourMS = int64(time.Hour / time.Millisecond)

// rollupColumns defines the columns for the hourly and local-day rollup tables; start is the bucket start timestamp.
const rollupColumns = `
 start INTEGER NOT NULL, model TEXT NOT NULL, account TEXT NOT NULL, protocol TEXT NOT NULL,
 api_key TEXT NOT NULL, state TEXT NOT NULL, status INTEGER NOT NULL, requests INTEGER NOT NULL,
 new_requests INTEGER NOT NULL DEFAULT 0, delta_requests INTEGER NOT NULL DEFAULT 0, branch_requests INTEGER NOT NULL DEFAULT 0, rebuild_requests INTEGER NOT NULL DEFAULT 0,
 input_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, reply_tokens INTEGER NOT NULL, total_tokens INTEGER NOT NULL,
 duration_ms INTEGER NOT NULL, first_event_ms INTEGER NOT NULL, first_events INTEGER NOT NULL, queue_ms INTEGER NOT NULL,
 duration_hist BLOB NOT NULL, first_event_hist BLOB NOT NULL, last_time INTEGER NOT NULL,
 PRIMARY KEY (start, model, account, protocol, api_key, state, status)`

// rollupTables lists derived rollup tables that can be rebuilt from requests.
var rollupTables = []string{"hours", "days"}

const schema = `
CREATE TABLE IF NOT EXISTS requests (
 id TEXT PRIMARY KEY, time INTEGER NOT NULL, protocol TEXT NOT NULL, path TEXT NOT NULL,
 model TEXT NOT NULL, provider_model TEXT NOT NULL, response_id TEXT NOT NULL, account TEXT NOT NULL,
 status INTEGER NOT NULL, state TEXT NOT NULL, duration_ms INTEGER NOT NULL, first_event_ms INTEGER NOT NULL, queue_ms INTEGER NOT NULL,
 input_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, reply_tokens INTEGER NOT NULL,
 total_tokens INTEGER NOT NULL, tool_calls INTEGER NOT NULL, error TEXT NOT NULL, attempts TEXT NOT NULL,
 thinking TEXT NOT NULL DEFAULT '', api_key TEXT NOT NULL DEFAULT '', failure_source TEXT NOT NULL DEFAULT '',
 continuation_mode TEXT NOT NULL DEFAULT '', rebuild_reason TEXT NOT NULL DEFAULT '', sent_prompt_bytes INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS requests_time ON requests(time);
CREATE INDEX IF NOT EXISTS requests_model_time ON requests(model, time);
CREATE INDEX IF NOT EXISTS requests_account_time ON requests(account, time);
CREATE INDEX IF NOT EXISTS requests_state_time ON requests(state, time);
CREATE TABLE IF NOT EXISTS api_keys (id TEXT PRIMARY KEY, mask TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hours (` + rollupColumns + `) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS days (` + rollupColumns + `) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS request_bodies (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, time INTEGER NOT NULL,
 request BLOB NOT NULL, request_size INTEGER NOT NULL, response BLOB NOT NULL, response_size INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS stored_responses (
 id TEXT PRIMARY KEY, created_at INTEGER NOT NULL, previous_id TEXT NOT NULL, background INTEGER NOT NULL,
 status TEXT NOT NULL, response BLOB NOT NULL, input BLOB NOT NULL, conversation TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS stored_responses_created ON stored_responses(created_at);
CREATE INDEX IF NOT EXISTS stored_responses_conversation ON stored_responses(conversation, created_at) WHERE conversation != '';
CREATE INDEX IF NOT EXISTS stored_responses_unfinished ON stored_responses(status) WHERE background=1 AND status IN ('queued','in_progress');
CREATE TABLE IF NOT EXISTS files (
 id TEXT PRIMARY KEY, created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, filename TEXT NOT NULL,
 mime_type TEXT NOT NULL, bytes INTEGER NOT NULL, purpose TEXT NOT NULL, sha256 TEXT NOT NULL, source TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS files_created ON files(created_at);
CREATE TABLE IF NOT EXISTS videos (
 id TEXT PRIMARY KEY, created_at INTEGER NOT NULL, protocol TEXT NOT NULL, status TEXT NOT NULL,
 object TEXT NOT NULL, file_id TEXT NOT NULL, session TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS videos_created ON videos(created_at);
CREATE TABLE IF NOT EXISTS sessions (
 key TEXT PRIMARY KEY, cid TEXT NOT NULL, rid TEXT NOT NULL, rcid TEXT NOT NULL, token TEXT NOT NULL,
 model_mode INTEGER NOT NULL, turns INTEGER NOT NULL, account TEXT NOT NULL, context_tokens INTEGER NOT NULL, tool_tokens INTEGER NOT NULL DEFAULT 0, expires_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS sessions_expires ON sessions(expires_at);
CREATE TABLE IF NOT EXISTS pending_chats (cid TEXT PRIMARY KEY, account TEXT NOT NULL, mode INTEGER NOT NULL, variant TEXT NOT NULL, level INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS cooldowns (
 account TEXT NOT NULL, model TEXT NOT NULL, until INTEGER NOT NULL, reason TEXT NOT NULL, PRIMARY KEY (account, model));
CREATE TABLE IF NOT EXISTS model_catalogs (account TEXT PRIMARY KEY, catalog BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS model_renames (old TEXT PRIMARY KEY, current TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS logs (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, time INTEGER NOT NULL, level TEXT NOT NULL, request_id TEXT NOT NULL,
 text TEXT NOT NULL, data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS logs_time ON logs(time);
CREATE INDEX IF NOT EXISTS logs_request_id ON logs(request_id);`

// Body holds captured request and response bodies and their original byte lengths.
type Body struct {
	Request      []byte
	RequestSize  int64
	Response     []byte
	ResponseSize int64
}

// write represents a usage record, body, session, or log item for the writer goroutine; when flushed is non-nil, it closes after all prior queued items commit.
type write struct {
	info     *logging.RequestInfo
	body     *RequestBody
	sessions []StoredSession
	log      *logging.Event
	flushed  chan struct{}
}

// readConnections is the pool size for read-only SQLite connections.
const readConnections = 4

// Store batches writes to the request ledger and rollups and serves aggregate and record queries; db is a single-writer pool and reads is a read-only pool.
type Store struct {
	db      *sql.DB
	reads   *sql.DB
	writes  chan write
	done    chan struct{}
	capture atomic.Bool
	dropped atomic.Int64
	mu      sync.RWMutex
	closed  bool
	// startLog is the highest log sequence number already stored when the database was opened.
	startLog int64
}

// Open opens or creates the request ledger database and starts the writer goroutine.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	options := url.Values{"_pragma": {"busy_timeout(10000)", "journal_mode(WAL)", "synchronous(NORMAL)", "journal_size_limit(524288)"}}
	dsn := fileURI(path) + "?" + options.Encode()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := useIncrementalVacuum(db); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize request ledger: %w", err), db.Close())
	}
	stale, err := applySchema(db, rollupTables...)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize request ledger: %w", err), db.Close())
	}
	reads, err := sql.Open("sqlite", dsn+"&_query_only=1")
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	reads.SetMaxOpenConns(readConnections)
	reads.SetMaxIdleConns(readConnections)
	store := &Store{db: db, reads: reads, writes: make(chan write, queueLimit), done: make(chan struct{})}
	if err := db.QueryRow(`SELECT COALESCE(MAX(seq), 0) FROM logs`).Scan(&store.startLog); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize request ledger: %w", err), reads.Close(), db.Close())
	}
	if empty, err := store.emptyRollups(); err != nil {
		return nil, errors.Join(fmt.Errorf("rebuild rollups: %w", err), reads.Close(), db.Close())
	} else {
		for _, table := range empty {
			if !slices.Contains(stale, table) {
				stale = append(stale, table)
			}
		}
	}
	if len(stale) > 0 {
		if err := store.rebuildRollups(stale); err != nil {
			return nil, errors.Join(fmt.Errorf("rebuild rollups: %w", err), reads.Close(), db.Close())
		}
	}
	if err := store.alignDays(); err != nil {
		return nil, errors.Join(fmt.Errorf("rebuild local-day rollups: %w", err), reads.Close(), db.Close())
	}
	store.removeInterruptedUploads()
	go store.run()
	return store, nil
}

// Close flushes queued writes and closes the database connections.
func (store *Store) Close() error {
	if store == nil {
		return nil
	}
	store.mu.Lock()
	if store.closed {
		store.mu.Unlock()
		return nil
	}
	store.closed = true
	close(store.writes)
	store.mu.Unlock()
	<-store.done
	return errors.Join(store.reads.Close(), store.db.Close())
}

// SetBodyCapture configures whether request and response bodies are stored.
func (store *Store) SetBodyCapture(enabled bool) {
	if store != nil {
		store.capture.Store(enabled)
	}
}

// BodyCapture reports whether request and response body capture is enabled.
func (store *Store) BodyCapture() bool {
	return store != nil && store.capture.Load()
}

// Record asynchronously enqueues a finished request's usage record and, if body is non-nil, its body truncated to BodyLimit.
func (store *Store) Record(info logging.RequestInfo, body *Body) {
	item := write{info: &info}
	if body != nil {
		item.body = &RequestBody{
			ID: info.ID, Time: finishedAt(&info).UTC(), Request: truncate(body.Request, body.RequestSize), RequestSize: body.RequestSize,
			Response: truncate(body.Response, body.ResponseSize), ResponseSize: body.ResponseSize,
		}
	}
	store.enqueue(item)
}

// finishedAt returns the request's completion timestamp.
func finishedAt(info *logging.RequestInfo) time.Time {
	return info.StartedAt.Add(time.Duration(info.DurationMS) * time.Millisecond)
}

// usageOf returns the request's token usage, or zero if unset.
func usageOf(info *logging.RequestInfo) logging.Usage {
	if info.Usage == nil {
		return logging.Usage{}
	}
	return *info.Usage
}

// uriEscaper escapes reserved characters in SQLite file URI paths.
var uriEscaper = strings.NewReplacer("%", "%25", "?", "%3F", "#", "%23")

// fileURI returns an escaped SQLite file URI for path.
func fileURI(path string) string {
	return "file:" + uriEscaper.Replace(filepath.ToSlash(path))
}

// truncate returns up to the first BodyLimit bytes, trimming any incomplete trailing UTF-8 sequence when truncated.
func truncate(data []byte, total int64) string {
	truncated := total > int64(len(data))
	if len(data) > BodyLimit {
		data = data[:BodyLimit]
		truncated = true
	}
	if truncated {
		data = trimIncompleteUTF8(data)
	}
	return string(data)
}

// trimIncompleteUTF8 strips any incomplete multi-byte UTF-8 sequence at the end of data.
func trimIncompleteUTF8(data []byte) []byte {
	n := len(data)
	if n == 0 || data[n-1] < 0x80 {
		return data
	}
	start := n - 1
	for start > 0 && n-start < 4 && data[start]&0xc0 == 0x80 {
		start--
	}
	lead := data[start]
	var width int
	switch {
	case lead&0xe0 == 0xc0:
		width = 2
	case lead&0xf0 == 0xe0:
		width = 3
	case lead&0xf8 == 0xf0:
		width = 4
	default:
		return data
	}
	if n-start < width {
		return data[:start]
	}
	return data
}

// enqueue submits an item to the writer goroutine, counting drops rather than blocking if the queue is full.
func (store *Store) enqueue(item write) {
	if store == nil {
		return
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return
	}
	select {
	case store.writes <- item:
	default:
		store.dropped.Add(1)
	}
}

// run coalesces items arriving within commitWindow into single transactions, commits early on flush requests, and prunes expired data every pruneInterval after an initial startup delay.
func (store *Store) run() {
	defer close(store.done)
	initialPrune := time.NewTimer(15 * time.Second)
	defer initialPrune.Stop()
	prune := time.NewTicker(pruneInterval)
	defer prune.Stop()
	window := time.NewTimer(commitWindow)
	window.Stop()
	var batch []write
	commit := func() {
		if len(batch) > 0 {
			store.commit(batch)
			batch = nil
		}
	}
	for {
		select {
		case item, ok := <-store.writes:
			if !ok {
				commit()
				return
			}
			if item.flushed != nil {
				commit()
				close(item.flushed)
				continue
			}
			if len(batch) == 0 {
				window.Reset(commitWindow)
			}
			if batch = append(batch, item); len(batch) == batchLimit {
				commit()
			}
		case <-window.C:
			commit()
		case <-initialPrune.C:
			commit()
			store.prune()
		case <-prune.C:
			commit()
			store.prune()
		}
	}
}

// flush waits until all previously queued writes have committed so queries observe finished requests, without holding RLock while the queue is congested.
func (store *Store) flush() {
	flushed := make(chan struct{})
	deadline := time.Now().Add(3 * time.Second)
	for {
		store.mu.RLock()
		if store.closed {
			store.mu.RUnlock()
			return
		}
		select {
		case store.writes <- write{flushed: flushed}:
			store.mu.RUnlock()
			goto waitFlush
		default:
			store.mu.RUnlock()
		}
		if time.Now().After(deadline) {
			return
		}
		select {
		case <-store.done:
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
waitFlush:
	remaining := time.Until(deadline)
	if remaining <= 0 {
		remaining = time.Second
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-flushed:
	case <-store.done:
	case <-timer.C:
	}
}

// commit writes a batch of records and logs any write errors or dropped queue items.
func (store *Store) commit(batch []write) {
	if err := store.write(batch); err != nil {
		logging.Error(logging.SourceService, "failed to write request ledger", "records", len(batch), "error", err)
	}
	if dropped := store.dropped.Swap(0); dropped > 0 {
		logging.Warn(logging.SourceService, "request ledger write queue full", "dropped", dropped)
	}
}

// rollupKey is the primary key for rollup tables.
type rollupKey struct {
	start    int64
	model    string
	account  string
	protocol string
	apiKey   string
	state    string
	status   int
}

// keyOf builds the rollupKey for entry under the given bucket start timestamp.
func keyOf(start int64, value *entry) rollupKey {
	return rollupKey{
		start: start, model: value.model, account: value.account, protocol: value.protocol,
		apiKey: value.apiKey, state: value.state, status: value.status,
	}
}

// collect accumulates value into the matching rollupKey entry, cloning on first insertion.
func collect(target map[rollupKey]*entry, key rollupKey, value *entry) {
	if current := target[key]; current != nil {
		current.combine(value)
		return
	}
	copied := value.clone()
	copied.time = key.start
	target[key] = copied
}

// write persists records and sessions, updates hourly and local-day rollups, and prunes excess bodies within one transaction.
func (store *Store) write(batch []write) (err error) {
	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, tx.Rollback())
		}
	}()
	hours, days := map[rollupKey]*entry{}, map[rollupKey]*entry{}
	bodies := false
	for _, item := range batch {
		if info := item.info; info != nil {
			attempts := info.Attempts
			if attempts == nil {
				attempts = []logging.Attempt{}
			}
			encoded, err := json.Marshal(attempts)
			if err != nil {
				return err
			}
			usage := usageOf(info)
			result, err := tx.Exec(`INSERT OR IGNORE INTO requests (id,time,protocol,path,model,provider_model,response_id,account,status,state,duration_ms,first_event_ms,queue_ms,input_tokens,reasoning_tokens,reply_tokens,total_tokens,tool_calls,error,attempts,thinking,api_key,failure_source,continuation_mode,rebuild_reason,sent_prompt_bytes) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				info.ID, finishedAt(info).UnixMilli(), info.Protocol, info.Path, info.Model, info.ProviderModel, info.ResponseID,
				info.Account, info.Status, info.State, info.DurationMS, info.FirstEventMS, info.QueueMS,
				usage.InputTokens, usage.ReasoningTokens, usage.ReplyTokens, usage.TotalTokens, info.ToolCalls, info.Error, string(encoded), info.Thinking, info.APIKey, info.FailureSource, info.ContinuationMode, info.RebuildReason, info.SentPromptBytes)
			if err != nil {
				return err
			}
			if info.APIKey != "" && info.APIKeyMask != "" {
				if _, err := tx.Exec(`INSERT OR REPLACE INTO api_keys (id, mask) VALUES (?, ?)`, info.APIKey, info.APIKeyMask); err != nil {
					return err
				}
			}
			if inserted, err := result.RowsAffected(); err != nil {
				return err
			} else if inserted == 1 {
				value := rowEntry(info)
				day, _ := localDay(value.time)
				collect(hours, keyOf(floorDiv(value.time, hourMS)*hourMS, value), value)
				collect(days, keyOf(day, value), value)
			}
		}
		if body := item.body; body != nil {
			bodies = true
			if _, err := tx.Exec(`INSERT OR REPLACE INTO request_bodies (id,time,request,request_size,response,response_size) VALUES (?,?,?,?,?,?)`,
				body.ID, body.Time.UnixMilli(), compress([]byte(body.Request)), body.RequestSize, compress([]byte(body.Response)), body.ResponseSize); err != nil {
				return err
			}
		}
		for _, session := range item.sessions {
			if err := saveSession(tx, session); err != nil {
				return err
			}
		}
		if event := item.log; event != nil {
			data, err := json.Marshal(event)
			if err != nil {
				return err
			}
			requestID, text := "", event.Source+" "+event.Text()
			if request := event.Request; request != nil {
				requestID = request.ID
				text = strings.Join([]string{text, request.ID, request.Model, request.Account, request.Error}, " ")
			}
			if _, err := tx.Exec(`INSERT INTO logs (time,level,request_id,text,data) VALUES (?,?,?,?,?)`,
				event.Time.UnixMilli(), event.Level, requestID, text, string(data)); err != nil {
				return err
			}
		}
	}
	for key, value := range hours {
		if err := mergeRollup(tx, "hours", key, value); err != nil {
			return err
		}
	}
	for key, value := range days {
		if err := mergeRollup(tx, "days", key, value); err != nil {
			return err
		}
	}
	if bodies {
		if _, err := tx.Exec(`DELETE FROM request_bodies WHERE seq <= (SELECT MAX(seq) FROM request_bodies) - ?`, bodyRetention); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// mergeRollup merges a batch entry with any existing row for key in table.
func mergeRollup(tx *sql.Tx, table string, key rollupKey, value *entry) error {
	existing := &entry{}
	var durations, firstEvents []byte
	err := tx.QueryRow(`SELECT requests, new_requests, delta_requests, branch_requests, rebuild_requests, input_tokens, reasoning_tokens, reply_tokens, total_tokens, duration_ms, first_event_ms,
 first_events, queue_ms, duration_hist, first_event_hist, last_time FROM `+table+`
 WHERE start=? AND model=? AND account=? AND protocol=? AND api_key=? AND state=? AND status=?`,
		key.start, key.model, key.account, key.protocol, key.apiKey, key.state, key.status).Scan(
		&existing.requests, &existing.newRequests, &existing.deltaRequests, &existing.branchRequests, &existing.rebuildRequests,
		&existing.inputTokens, &existing.reasoningTokens, &existing.replyTokens, &existing.totalTokens,
		&existing.durationMS, &existing.firstEventMS, &existing.firstEvents, &existing.queueMS, &durations, &firstEvents, &existing.lastTime)
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return err
	default:
		if existing.duration, err = decodeCounts(durations); err != nil {
			return err
		}
		if existing.firstEvent, err = decodeCounts(firstEvents); err != nil {
			return err
		}
		value.combine(existing)
	}
	_, err = tx.Exec(`INSERT OR REPLACE INTO `+table+` VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		key.start, key.model, key.account, key.protocol, key.apiKey, key.state, key.status, value.requests,
		value.newRequests, value.deltaRequests, value.branchRequests, value.rebuildRequests,
		value.inputTokens, value.reasoningTokens, value.replyTokens, value.totalTokens,
		value.durationMS, value.firstEventMS, value.firstEvents, value.queueMS,
		value.duration.encode(), value.firstEvent.encode(), value.lastTime)
	return err
}

// emptyRollups returns rollup table names that are empty while requests is non-empty.
func (store *Store) emptyRollups() ([]string, error) {
	var hasRequests int
	if err := store.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM requests LIMIT 1)`).Scan(&hasRequests); err != nil || hasRequests == 0 {
		return nil, err
	}
	var empty []string
	for _, table := range rollupTables {
		var hasRows int
		if err := store.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM ` + table + ` LIMIT 1)`).Scan(&hasRows); err != nil {
			return nil, err
		}
		if hasRows == 0 {
			empty = append(empty, table)
		}
	}
	return empty, nil
}

// rebuildRollups recomputes the specified derived rollup tables (hours, days) from requests.
func (store *Store) rebuildRollups(tables []string) (err error) {
	wantHours := slices.Contains(tables, "hours")
	wantDays := slices.Contains(tables, "days")
	if !wantHours && !wantDays {
		return nil
	}
	hours, days := map[rollupKey]*entry{}, map[rollupKey]*entry{}
	rows, err := store.reads.Query(`SELECT time, model, account, protocol, api_key, state, status,
 duration_ms, first_event_ms, queue_ms, input_tokens, reasoning_tokens, reply_tokens, total_tokens, continuation_mode FROM requests`)
	if err != nil {
		return err
	}
	value := &entry{requests: 1}
	var duration, firstEvent [1]bucketCount
	var contMode string
	for rows.Next() {
		if err := rows.Scan(&value.time, &value.model, &value.account, &value.protocol, &value.apiKey, &value.state, &value.status,
			&value.durationMS, &value.firstEventMS, &value.queueMS, &value.inputTokens, &value.reasoningTokens, &value.replyTokens,
			&value.totalTokens, &contMode); err != nil {
			return errors.Join(err, rows.Close())
		}
		setEntryContinuation(value, contMode)
		value.lastTime = value.time
		duration[0] = bucketCount{bucket: histogramBucket(value.durationMS), count: 1}
		value.duration, value.firstEvent, value.firstEvents = duration[:], nil, 0
		if value.firstEventMS > 0 {
			firstEvent[0] = bucketCount{bucket: histogramBucket(value.firstEventMS), count: 1}
			value.firstEvent, value.firstEvents = firstEvent[:], 1
		} else {
			value.firstEventMS = 0
		}
		if wantHours {
			collect(hours, keyOf(floorDiv(value.time, hourMS)*hourMS, value), value)
		}
		if wantDays {
			day, _ := localDay(value.time)
			collect(days, keyOf(day, value), value)
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, tx.Rollback())
		}
	}()
	if wantHours {
		if _, err := tx.Exec(`DELETE FROM hours`); err != nil {
			return err
		}
		for key, item := range hours {
			if err := mergeRollup(tx, "hours", key, item); err != nil {
				return err
			}
		}
	}
	if wantDays {
		if _, err := tx.Exec(`DELETE FROM days`); err != nil {
			return err
		}
		for key, item := range days {
			if err := mergeRollup(tx, "days", key, item); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

const pruneBatchSize = 5000

func deleteOldBatched(db *sql.DB, table string, column string, cutoff int64) error {
	query := `DELETE FROM ` + table + ` WHERE rowid IN (SELECT rowid FROM ` + table + ` WHERE ` + column + ` < ? LIMIT ?)`
	for {
		res, err := db.Exec(query, cutoff, pruneBatchSize)
		if err != nil {
			return err
		}
		affected, _ := res.RowsAffected()
		if affected < pruneBatchSize {
			return nil
		}
	}
}

// deleteOldRollupBatched deletes expired rows from composite-PK WITHOUT ROWID rollup tables (hours/days) in batches.
func deleteOldRollupBatched(db *sql.DB, table string, cutoff int64) error {
	query := `DELETE FROM ` + table + ` WHERE (start, model, account, protocol, api_key, state, status) IN (SELECT start, model, account, protocol, api_key, state, status FROM ` + table + ` WHERE start < ? LIMIT ?)`
	for {
		res, err := db.Exec(query, cutoff, pruneBatchSize)
		if err != nil {
			return err
		}
		affected, _ := res.RowsAffected()
		if affected < pruneBatchSize {
			return nil
		}
	}
}

// prune deletes expired data in batches and reclaims free pages: requests, rollups, and logs retain from the start of the cutoff local day so every tier covers the same range; responses, videos, and files use their own retention periods.
func (store *Store) prune() {
	if err := store.pruneErr(); err != nil {
		logging.Error(logging.SourceService, "failed to prune request ledger", "error", err)
	}
}

func (store *Store) pruneErr() error {
	now := time.Now()
	day, _ := localDay(now.Add(-usageRetention).UnixMilli())
	hour := floorDiv(day, hourMS) * hourMS
	requestsErr := deleteOldBatched(store.db, "requests", "time", hour)
	hoursErr := deleteOldRollupBatched(store.db, "hours", hour)
	daysErr := deleteOldRollupBatched(store.db, "days", day)
	logsErr := deleteOldBatched(store.db, "logs", "time", hour)
	responsesErr := deleteOldBatched(store.db, "stored_responses", "created_at", now.Add(-responseRetention).UnixMilli())
	videosErr := deleteOldBatched(store.db, "videos", "created_at", now.Add(-GeneratedRetention).UnixMilli())
	store.purgeFiles(context.Background())
	reclaimErr := reclaim(context.Background(), store.db)
	return errors.Join(requestsErr, hoursErr, daysErr, logsErr, responsesErr, videosErr, reclaimErr)
}

// alignDays rebuilds all local-day rollups from hourly rollups and raw records if day bucket starts do not match the current server timezone.
func (store *Store) alignDays() (err error) {
	rows, err := store.db.Query(`SELECT start FROM days GROUP BY start`)
	if err != nil {
		return err
	}
	aligned := true
	for rows.Next() {
		var start int64
		if err := rows.Scan(&start); err != nil {
			return errors.Join(err, rows.Close())
		}
		if day, _ := localDay(start); day != start {
			aligned = false
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil || aligned {
		return err
	}
	var earliest sql.NullInt64
	if err := store.db.QueryRow(`SELECT MIN(start) FROM hours`).Scan(&earliest); err != nil {
		return err
	}
	tx, err := store.db.Begin()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, tx.Rollback())
		}
	}()
	if _, err := tx.Exec(`DELETE FROM days`); err != nil {
		return err
	}
	rebuilt, now := 0, time.Now().UnixMilli()
	for start, end := localDay(earliest.Int64); earliest.Valid && start <= now; start, end = localDay(end) {
		days := map[rollupKey]*entry{}
		for _, part := range planHours(start, end, nil) {
			if err := store.scan(context.Background(), part, nil, func(value *entry) { collect(days, keyOf(start, value), value) }); err != nil {
				return err
			}
		}
		for key, value := range days {
			if err := mergeRollup(tx, "days", key, value); err != nil {
				return err
			}
		}
		rebuilt++
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	logging.Info(logging.SourceService, "rebuilt local-day rollups for server timezone", "days", rebuilt)
	return nil
}

// RequestBody returns the stored truncated request/response body for id.
func (store *Store) RequestBody(ctx context.Context, id string) (RequestBody, error) {
	store.flush()
	body := RequestBody{ID: id}
	var at int64
	var request, response []byte
	err := store.reads.QueryRowContext(ctx, `SELECT time,request,request_size,response,response_size FROM request_bodies WHERE id=?`, id).
		Scan(&at, &request, &body.RequestSize, &response, &body.ResponseSize)
	if errors.Is(err, sql.ErrNoRows) {
		return RequestBody{}, ErrRequestBodyNotFound
	}
	if err != nil {
		return RequestBody{}, err
	}
	if request, err = decompress(request); err != nil {
		return RequestBody{}, err
	}
	if response, err = decompress(response); err != nil {
		return RequestBody{}, err
	}
	body.Time, body.Request, body.Response = time.UnixMilli(at).UTC(), string(request), string(response)
	return body, nil
}

// gzipWriters pools stateless gzip writers for body compression.
var gzipWriters = sync.Pool{New: func() any {
	writer, err := gzip.NewWriterLevel(nil, gzip.StatelessCompression)
	if err != nil {
		return gzip.NewWriter(nil)
	}
	return writer
}}

// compress gzip-compresses a body payload.
func compress(data []byte) []byte {
	var buffer bytes.Buffer
	writer := gzipWriters.Get().(*gzip.Writer)
	defer gzipWriters.Put(writer)
	writer.Reset(&buffer)
	_, _ = writer.Write(data)
	_ = writer.Close()
	return buffer.Bytes()
}

// decompress inflates a gzip-compressed body payload.
func decompress(data []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}

// floorDiv performs integer division rounding toward negative infinity.
func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor != 0 && (value < 0) != (divisor < 0) {
		quotient--
	}
	return quotient
}
