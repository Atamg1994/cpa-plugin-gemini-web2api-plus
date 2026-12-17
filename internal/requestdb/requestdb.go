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

// usageRetention is the retention period for usage records and rollups.
const usageRetention = 90 * 24 * time.Hour

// bodyRetention is the maximum number of recent request bodies retained.
const bodyRetention = 1000

// responseRetention is the retention period for stored Responses, matching OpenAI's 30-day retention.
const responseRetention = 30 * 24 * time.Hour

// GeneratedRetention is the retention period for generated videos and thumbnails from creation time, matching Gemini API's 2-day server retention.
const GeneratedRetention = 48 * time.Hour

// FilesLimit is the total byte cap for the files directory; oldest files are removed when exceeded.
const FilesLimit = 4 << 30

// pruneInterval is the interval for pruning expired data and reclaiming free pages.
const pruneInterval = time.Hour

// batchLimit is the maximum number of records coalesced into a single write transaction.
const batchLimit = 256

// commitWindow is how long the writer goroutine waits after receiving a record to coalesce subsequent ones.
const commitWindow = 200 * time.Millisecond

// queueLimit is the maximum number of queued writes; new records are dropped when full.
const queueLimit = 4096

// hourMS is the number of milliseconds in one hour.
const hourMS = int64(time.Hour / time.Millisecond)

// rollupColumns defines columns shared by the hourly and local-day rollup tables; start is the bucket start timestamp.
const rollupColumns = `
 start INTEGER NOT NULL, model TEXT NOT NULL, account TEXT NOT NULL, protocol TEXT NOT NULL,
 state TEXT NOT NULL, status INTEGER NOT NULL, requests INTEGER NOT NULL,
 input_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, reply_tokens INTEGER NOT NULL, total_tokens INTEGER NOT NULL,
 duration_ms INTEGER NOT NULL, first_event_ms INTEGER NOT NULL, first_events INTEGER NOT NULL, queue_ms INTEGER NOT NULL,
 duration_hist BLOB NOT NULL, first_event_hist BLOB NOT NULL, last_time INTEGER NOT NULL,
 PRIMARY KEY (start, model, account, protocol, state, status)`

const schema = `
CREATE TABLE IF NOT EXISTS requests (
 id TEXT PRIMARY KEY, time INTEGER NOT NULL, protocol TEXT NOT NULL, path TEXT NOT NULL,
 model TEXT NOT NULL, provider_model TEXT NOT NULL, response_id TEXT NOT NULL, account TEXT NOT NULL,
 status INTEGER NOT NULL, state TEXT NOT NULL, duration_ms INTEGER NOT NULL, first_event_ms INTEGER NOT NULL, queue_ms INTEGER NOT NULL,
 input_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, reply_tokens INTEGER NOT NULL,
 total_tokens INTEGER NOT NULL, tool_calls INTEGER NOT NULL, error TEXT NOT NULL, attempts TEXT NOT NULL,
 thinking TEXT NOT NULL DEFAULT '');
CREATE INDEX IF NOT EXISTS requests_time ON requests(time);
CREATE INDEX IF NOT EXISTS requests_model_time ON requests(model, time);
CREATE INDEX IF NOT EXISTS requests_account_time ON requests(account, time);
CREATE INDEX IF NOT EXISTS requests_state_time ON requests(state, time);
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
 model_mode INTEGER NOT NULL, turns INTEGER NOT NULL, account TEXT NOT NULL, context_tokens INTEGER NOT NULL, expires_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS sessions_expires ON sessions(expires_at);
CREATE TABLE IF NOT EXISTS cooldowns (
 account TEXT NOT NULL, model TEXT NOT NULL, until INTEGER NOT NULL, reason TEXT NOT NULL, PRIMARY KEY (account, model));
CREATE TABLE IF NOT EXISTS model_catalogs (account TEXT PRIMARY KEY, catalog BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS model_renames (old TEXT PRIMARY KEY, current TEXT NOT NULL, hash TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS logs (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, time INTEGER NOT NULL, level TEXT NOT NULL, request_id TEXT NOT NULL,
 text TEXT NOT NULL, data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS logs_time ON logs(time);
CREATE INDEX IF NOT EXISTS logs_request_id ON logs(request_id);`

// Body holds captured request/response body bytes and their original sizes.
type Body struct {
	Request      []byte
	RequestSize  int64
	Response     []byte
	ResponseSize int64
}

// write is a usage record, body, session batch, or log queued for the writer goroutine; when flushed is non-nil, it signals completion after committing prior queued items.
type write struct {
	info     *logging.RequestInfo
	body     *RequestBody
	sessions []StoredSession
	log      *logging.Event
	flushed  chan struct{}
}

// readConnections is the pool size for the read-only SQLite pool.
const readConnections = 4

// Store serially batches writes to the request ledger and rollups and serves aggregate and detail queries; db is a single-connection writer pool and reads is a read-only pool.
type Store struct {
	db      *sql.DB
	reads   *sql.DB
	writes  chan write
	done    chan struct{}
	capture atomic.Bool
	dropped atomic.Int64
	mu      sync.RWMutex
	closed  bool
	// startLog is the highest log sequence number present when the store was opened.
	startLog int64
}

// Open opens or creates the request ledger database and starts the writer goroutine.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	options := url.Values{"_pragma": {"busy_timeout(10000)", "journal_mode(WAL)", "synchronous(NORMAL)", "journal_size_limit(524288)"}}
	dsn := "file:" + filepath.ToSlash(path) + "?" + options.Encode()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := useIncrementalVacuum(db); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize request db: %w", err), db.Close())
	}
	if err := applySchema(db); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize request db: %w", err), db.Close())
	}
	reads, err := sql.Open("sqlite", dsn+"&_query_only=1")
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	reads.SetMaxOpenConns(readConnections)
	reads.SetMaxIdleConns(readConnections)
	store := &Store{db: db, reads: reads, writes: make(chan write, queueLimit), done: make(chan struct{})}
	if err := db.QueryRow(`SELECT COALESCE(MAX(seq), 0) FROM logs`).Scan(&store.startLog); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize request db: %w", err), reads.Close(), db.Close())
	}
	if err := store.alignDays(); err != nil {
		return nil, errors.Join(fmt.Errorf("rebuild local-day rollups: %w", err), reads.Close(), db.Close())
	}
	store.removeInterruptedUploads()
	go store.run()
	return store, nil
}

// Close flushes queued writes and closes the database.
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

// SetBodyCapture enables or disables storing request and response bodies.
func (store *Store) SetBodyCapture(enabled bool) {
	if store != nil {
		store.capture.Store(enabled)
	}
}

// BodyCapture reports whether request and response bodies are stored.
func (store *Store) BodyCapture() bool {
	return store != nil && store.capture.Load()
}

// Record enqueues usage for a finished request and optionally truncated bodies up to BodyLimit without waiting for disk flush.
func (store *Store) Record(info logging.RequestInfo, body *Body) {
	item := write{info: &info}
	if body != nil {
		item.body = &RequestBody{
			ID: info.ID, Time: finishedAt(&info).UTC(), Request: truncate(body.Request), RequestSize: body.RequestSize,
			Response: truncate(body.Response), ResponseSize: body.ResponseSize,
		}
	}
	store.enqueue(item)
}

// finishedAt returns the request completion time.
func finishedAt(info *logging.RequestInfo) time.Time {
	return info.StartedAt.Add(time.Duration(info.DurationMS) * time.Millisecond)
}

// usageOf returns the request's token usage, or zero if absent.
func usageOf(info *logging.RequestInfo) logging.Usage {
	if info.Usage == nil {
		return logging.Usage{}
	}
	return *info.Usage
}

// truncate returns up to the first BodyLimit bytes of data.
func truncate(data []byte) string {
	return string(data[:min(len(data), BodyLimit)])
}

// enqueue submits a write to the writer goroutine, counting drops when the queue is full instead of blocking the request.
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

// run coalesces records arriving within commitWindow into a single transaction, flushes early on flush requests before queries, and prunes expired data every pruneInterval.
func (store *Store) run() {
	defer close(store.done)
	store.prune()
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
		case <-prune.C:
			store.prune()
		}
	}
}

// flush waits until previously queued writes are committed so queries see finished requests.
func (store *Store) flush() {
	store.mu.RLock()
	if store.closed {
		store.mu.RUnlock()
		return
	}
	flushed := make(chan struct{})
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case store.writes <- write{flushed: flushed}:
		store.mu.RUnlock()
	case <-store.done:
		store.mu.RUnlock()
		return
	case <-timer.C:
		store.mu.RUnlock()
		return
	}
	select {
	case <-flushed:
	case <-store.done:
	}
}

// commit writes a batch of records, logging write errors and dropped queue entries.
func (store *Store) commit(batch []write) {
	if err := store.write(batch); err != nil {
		logging.Error(logging.SourceService, "request db write failed", "records", len(batch), "error", err)
	}
	if dropped := store.dropped.Swap(0); dropped > 0 {
		logging.Warn(logging.SourceService, "request db write queue full", "dropped", dropped)
	}
}

// rollupKey is the primary key of a rollup table.
type rollupKey struct {
	start    int64
	model    string
	account  string
	protocol string
	state    string
	status   int
}

// keyOf returns the rollup key for an entry at the given bucket start.
func keyOf(start int64, value *entry) rollupKey {
	return rollupKey{
		start: start, model: value.model, account: value.account, protocol: value.protocol, state: value.state, status: value.status,
	}
}

// collect accumulates an entry into the matching rollup, copying on first sight.
func collect(target map[rollupKey]*entry, key rollupKey, value *entry) {
	if current := target[key]; current != nil {
		current.combine(value)
		return
	}
	copied := value.clone()
	copied.time = key.start
	target[key] = copied
}

// write persists records and sessions, updates hourly and local-day rollups, and trims stored bodies within a single transaction.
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
			result, err := tx.Exec(`INSERT OR IGNORE INTO requests (id,time,protocol,path,model,provider_model,response_id,account,status,state,duration_ms,first_event_ms,queue_ms,input_tokens,reasoning_tokens,reply_tokens,total_tokens,tool_calls,error,attempts,thinking) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				info.ID, finishedAt(info).UnixMilli(), info.Protocol, info.Path, info.Model, info.ProviderModel, info.ResponseID,
				info.Account, info.Status, info.State, info.DurationMS, info.FirstEventMS, info.QueueMS,
				usage.InputTokens, usage.ReasoningTokens, usage.ReplyTokens, usage.TotalTokens, info.ToolCalls, info.Error, string(encoded), info.Thinking)
			if err != nil {
				return err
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

// mergeRollup merges a batch rollup entry into an existing row with the same key.
func mergeRollup(tx *sql.Tx, table string, key rollupKey, value *entry) error {
	existing := &entry{}
	var durations, firstEvents []byte
	err := tx.QueryRow(`SELECT requests, input_tokens, reasoning_tokens, reply_tokens, total_tokens, duration_ms, first_event_ms,
 first_events, queue_ms, duration_hist, first_event_hist, last_time FROM `+table+`
 WHERE start=? AND model=? AND account=? AND protocol=? AND state=? AND status=?`,
		key.start, key.model, key.account, key.protocol, key.state, key.status).Scan(
		&existing.requests, &existing.inputTokens, &existing.reasoningTokens, &existing.replyTokens, &existing.totalTokens,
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
	_, err = tx.Exec(`INSERT OR REPLACE INTO `+table+` VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		key.start, key.model, key.account, key.protocol, key.state, key.status, value.requests,
		value.inputTokens, value.reasoningTokens, value.replyTokens, value.totalTokens,
		value.durationMS, value.firstEventMS, value.firstEvents, value.queueMS,
		value.duration.encode(), value.firstEvent.encode(), value.lastTime)
	return err
}

// prune deletes expired data and reclaims free pages: requests and rollups are kept from the local-day start of the cutoff so all tiers cover the same span; Responses, videos, and files follow their respective retention periods.
func (store *Store) prune() {
	now := time.Now()
	day, _ := localDay(now.Add(-usageRetention).UnixMilli())
	hour := floorDiv(day, hourMS) * hourMS
	_, requestsErr := store.db.Exec(`DELETE FROM requests WHERE time < ?`, hour)
	_, hoursErr := store.db.Exec(`DELETE FROM hours WHERE start < ?`, hour)
	_, daysErr := store.db.Exec(`DELETE FROM days WHERE start < ?`, day)
	_, logsErr := store.db.Exec(`DELETE FROM logs WHERE time < ?`, hour)
	_, responsesErr := store.db.Exec(`DELETE FROM stored_responses WHERE created_at < ?`, now.Add(-responseRetention).UnixMilli())
	_, videosErr := store.db.Exec(`DELETE FROM videos WHERE created_at < ?`, now.Add(-GeneratedRetention).UnixMilli())
	store.purgeFiles(context.Background())
	reclaimErr := reclaim(context.Background(), store.db)
	if err := errors.Join(requestsErr, hoursErr, daysErr, logsErr, responsesErr, videosErr, reclaimErr); err != nil {
		logging.Error(logging.SourceService, "request db prune failed", "error", err)
	}
}

// alignDays rebuilds all local-day rollups from hourly rollups and raw records if existing day starts do not match the current server timezone.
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

// RequestBody returns the saved truncated request/response bodies for a request.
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

// gzipWriters reuses gzip writers for body compression.
var gzipWriters = sync.Pool{New: func() any { return gzip.NewWriter(nil) }}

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

// decompress gunzips a compressed body payload.
func decompress(data []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(reader)
}

// floorDiv returns integer division rounded toward negative infinity.
func floorDiv(value, divisor int64) int64 {
	quotient := value / divisor
	if value%divisor != 0 && (value < 0) != (divisor < 0) {
		quotient--
	}
	return quotient
}
