package requestdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// StoredVideo holds the protocol object and output file for a video generation task.
type StoredVideo struct {
	ID        string
	CreatedAt time.Time
	// Protocol is "openai" (/v1/videos) or "gemini" (predictLongRunning).
	Protocol string
	Status   string
	// Object is the protocol object JSON: an OpenAI video object or Gemini long-running operation.
	Object json.RawMessage
	// FileID is the generated video's ID in the file store, or empty while unfinished.
	FileID string
	// Session is the JSON of the web session hosting the video, or empty while unfinished.
	Session json.RawMessage
}

// SaveVideo inserts or replaces a video task.
func (store *Store) SaveVideo(ctx context.Context, video StoredVideo) error {
	_, err := store.db.ExecContext(ctx, `INSERT INTO videos(id,created_at,protocol,status,object,file_id) VALUES(?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET status=excluded.status, object=excluded.object, file_id=excluded.file_id`,
		video.ID, video.CreatedAt.UnixMilli(), video.Protocol, video.Status, string(video.Object), video.FileID)
	return err
}

// SaveVideoSession updates the web session for a video task.
func (store *Store) SaveVideoSession(ctx context.Context, id string, session json.RawMessage) error {
	_, err := store.db.ExecContext(ctx, `UPDATE videos SET session=? WHERE id=?`, string(session), id)
	return err
}

// Video returns a video task, or ErrNotFound if missing.
func (store *Store) Video(ctx context.Context, id string) (StoredVideo, error) {
	rows, err := store.reads.QueryContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE id=?`, id)
	if err != nil {
		return StoredVideo{}, err
	}
	videos, err := scanVideos(rows)
	if err != nil {
		return StoredVideo{}, err
	}
	if len(videos) == 0 {
		return StoredVideo{}, ErrNotFound
	}
	return videos[0], nil
}

// Videos returns a page of video tasks for protocol ordered by creation time and whether another page exists; after is the last ID from the previous page.
func (store *Store) Videos(ctx context.Context, protocol string, ascending bool, after string, limit int) ([]StoredVideo, bool, error) {
	comparison, order := "<", "DESC"
	if ascending {
		comparison, order = ">", "ASC"
	}
	where, args := "protocol=?", []any{protocol}
	if after != "" {
		var created int64
		err := store.reads.QueryRowContext(ctx, `SELECT created_at FROM videos WHERE id=?`, after).Scan(&created)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, ErrNotFound
		}
		if err != nil {
			return nil, false, err
		}
		where += fmt.Sprintf(" AND (created_at %s ? OR (created_at = ? AND id %s ?))", comparison, comparison)
		args = append(args, created, created, after)
	}
	args = append(args, limit+1)
	rows, err := store.reads.QueryContext(ctx, fmt.Sprintf(`SELECT %s FROM videos WHERE %s ORDER BY created_at %s, id %s LIMIT ?`, videoColumns, where, order, order), args...)
	if err != nil {
		return nil, false, err
	}
	videos, err := scanVideos(rows)
	if err != nil {
		return nil, false, err
	}
	if len(videos) > limit {
		return videos[:limit], true, nil
	}
	return videos, false, nil
}

// DeleteVideo deletes a video task and its output file, returning whether it existed.
func (store *Store) DeleteVideo(ctx context.Context, id string) (bool, error) {
	video, err := store.Video(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := store.db.ExecContext(ctx, `DELETE FROM videos WHERE id=?`, id); err != nil {
		return false, err
	}
	if video.FileID != "" {
		if _, err := store.DeleteFile(ctx, video.FileID); err != nil {
			return true, err
		}
	}
	return true, nil
}

// videoColumns lists columns of the videos table in scanVideos order.
const videoColumns = `id,created_at,protocol,status,object,file_id,session`

// scanVideos reads video rows and closes the result set.
func scanVideos(rows *sql.Rows) ([]StoredVideo, error) {
	defer rows.Close()
	var videos []StoredVideo
	for rows.Next() {
		var video StoredVideo
		var created int64
		var object, session string
		if err := rows.Scan(&video.ID, &created, &video.Protocol, &video.Status, &object, &video.FileID, &session); err != nil {
			return nil, err
		}
		video.CreatedAt, video.Object, video.Session = time.UnixMilli(created), json.RawMessage(object), json.RawMessage(session)
		videos = append(videos, video)
	}
	return videos, rows.Err()
}

// UnfinishedVideos returns video tasks whose status is queued or in_progress.
func (store *Store) UnfinishedVideos(ctx context.Context) ([]StoredVideo, error) {
	rows, err := store.reads.QueryContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE status IN ('queued','in_progress')`)
	if err != nil {
		return nil, err
	}
	return scanVideos(rows)
}
