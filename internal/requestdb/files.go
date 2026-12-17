package requestdb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
)

// StoredFile holds file metadata saved by the files API; content is stored at <dataDir>/files/<ID>.
type StoredFile struct {
	ID        string
	CreatedAt time.Time
	// ExpiresAt is zero when the file does not expire.
	ExpiresAt time.Time
	Filename  string
	MIMEType  string
	Bytes     int64
	Purpose   string
	// SHA256 is the lowercase hex-encoded SHA-256 digest of the content.
	SHA256 string
	// Source is "uploaded" (client upload) or "generated" (server-generated).
	Source string
}

// FileQuery specifies filters, sort order, cursor, and limit for listing files.
type FileQuery struct {
	Purpose string
	// Ascending orders by created_at ascending when true.
	Ascending bool
	// After is the last file ID from the previous page.
	After string
	// IDs restricts results to matching file IDs when non-empty.
	IDs   []string
	Limit int
}

// FilesDir returns the directory storing file contents under the request DB directory.
func (store *Store) FilesDir() (string, error) {
	var path string
	if err := store.reads.QueryRow(`SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(path), "files"), nil
}

// removeInterruptedUploads removes temporary upload files left behind by an interrupted process.
func (store *Store) removeInterruptedUploads() {
	dir, err := store.FilesDir()
	if err != nil {
		logging.Warn(logging.SourceService, "failed to clean up temp upload files", "error", err)
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".part") {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
				logging.Warn(logging.SourceService, "failed to clean up temp upload file", "error", err)
			}
		}
	}
}

// filePath returns the content path for a file ID; IDs may only contain ASCII letters, digits, hyphens, and underscores.
func (store *Store) filePath(id string) (string, error) {
	if id == "" || strings.Trim(id, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_") != "" {
		return "", ErrNotFound
	}
	dir, err := store.FilesDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, id), nil
}

// CreateFile writes file content and registers metadata, returning the record with byte size and SHA-256 populated.
func (store *Store) CreateFile(ctx context.Context, file StoredFile, content io.Reader) (StoredFile, error) {
	path, err := store.filePath(file.ID)
	if err != nil {
		return StoredFile{}, fmt.Errorf("invalid file ID %q", file.ID)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return StoredFile{}, err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), file.ID+".*.part")
	if err != nil {
		return StoredFile{}, err
	}
	digest := sha256.New()
	size, copyErr := io.Copy(io.MultiWriter(temporary, digest), content)
	closeErr := temporary.Close()
	if err := errors.Join(copyErr, closeErr); err != nil {
		_ = os.Remove(temporary.Name())
		return StoredFile{}, err
	}
	file.Bytes, file.SHA256 = size, hex.EncodeToString(digest.Sum(nil))
	if file.CreatedAt.IsZero() {
		file.CreatedAt = time.Now()
	}
	var expires int64
	if !file.ExpiresAt.IsZero() {
		expires = file.ExpiresAt.UnixMilli()
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO files(id,created_at,expires_at,filename,mime_type,bytes,purpose,sha256,source) VALUES(?,?,?,?,?,?,?,?,?)`,
		file.ID, file.CreatedAt.UnixMilli(), expires, file.Filename, file.MIMEType, file.Bytes, file.Purpose, file.SHA256, file.Source); err != nil {
		_ = os.Remove(temporary.Name())
		return StoredFile{}, err
	}
	if err := os.Rename(temporary.Name(), path); err != nil {
		_ = os.Remove(temporary.Name())
		_, _ = store.db.ExecContext(ctx, `DELETE FROM files WHERE id=?`, file.ID)
		return StoredFile{}, err
	}
	store.purgeFiles(ctx)
	return file, nil
}

// UpdateFile updates a file's purpose and expiration time.
func (store *Store) UpdateFile(ctx context.Context, file StoredFile) error {
	var expires int64
	if !file.ExpiresAt.IsZero() {
		expires = file.ExpiresAt.UnixMilli()
	}
	_, err := store.db.ExecContext(ctx, `UPDATE files SET purpose=?, expires_at=? WHERE id=?`, file.Purpose, expires, file.ID)
	return err
}

// File returns metadata for a non-expired file, or ErrNotFound if missing.
func (store *Store) File(ctx context.Context, id string) (StoredFile, error) {
	store.purgeFiles(ctx)
	rows, err := store.reads.QueryContext(ctx, `SELECT `+fileColumns+` FROM files WHERE id=?`, id)
	if err != nil {
		return StoredFile{}, err
	}
	files, err := scanFiles(rows)
	if err != nil {
		return StoredFile{}, err
	}
	if len(files) == 0 {
		return StoredFile{}, ErrNotFound
	}
	return files[0], nil
}

// OpenFile returns file metadata and an open handle; the caller must close it.
func (store *Store) OpenFile(ctx context.Context, id string) (StoredFile, *os.File, error) {
	file, err := store.File(ctx, id)
	if err != nil {
		return StoredFile{}, nil, err
	}
	path, err := store.filePath(id)
	if err != nil {
		return StoredFile{}, nil, err
	}
	content, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return StoredFile{}, nil, ErrNotFound
	}
	return file, content, err
}

// ReadFile returns file metadata and full content bytes.
func (store *Store) ReadFile(ctx context.Context, id string) (StoredFile, []byte, error) {
	file, content, err := store.OpenFile(ctx, id)
	if err != nil {
		return StoredFile{}, nil, err
	}
	defer content.Close()
	data, err := io.ReadAll(content)
	return file, data, err
}

// Files returns a page of non-expired files matching query and whether another page exists.
func (store *Store) Files(ctx context.Context, query FileQuery) ([]StoredFile, bool, error) {
	store.purgeFiles(ctx)
	where, args := []string{"1=1"}, []any{}
	if query.Purpose != "" {
		where, args = append(where, "purpose=?"), append(args, query.Purpose)
	}
	if len(query.IDs) > 0 {
		where = append(where, "id IN (?"+strings.Repeat(",?", len(query.IDs)-1)+")")
		for _, id := range query.IDs {
			args = append(args, id)
		}
	}
	comparison, order := "<", "DESC"
	if query.Ascending {
		comparison, order = ">", "ASC"
	}
	if query.After != "" {
		var created int64
		err := store.reads.QueryRowContext(ctx, `SELECT created_at FROM files WHERE id=?`, query.After).Scan(&created)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, ErrNotFound
		}
		if err != nil {
			return nil, false, err
		}
		where = append(where, fmt.Sprintf("(created_at %s ? OR (created_at = ? AND id %s ?))", comparison, comparison))
		args = append(args, created, created, query.After)
	}
	limit := query.Limit
	if limit <= 0 {
		limit = 10000
	}
	args = append(args, limit+1)
	rows, err := store.reads.QueryContext(ctx, fmt.Sprintf(`SELECT %s FROM files WHERE %s ORDER BY created_at %s, id %s LIMIT ?`, fileColumns, strings.Join(where, " AND "), order, order), args...)
	if err != nil {
		return nil, false, err
	}
	files, err := scanFiles(rows)
	if err != nil {
		return nil, false, err
	}
	if len(files) > limit {
		return files[:limit], true, nil
	}
	return files, false, nil
}

// DeleteFile deletes file metadata and content, returning whether it existed.
func (store *Store) DeleteFile(ctx context.Context, id string) (bool, error) {
	result, err := store.db.ExecContext(ctx, `DELETE FROM files WHERE id=?`, id)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil || affected == 0 {
		return false, err
	}
	if path, pathErr := store.filePath(id); pathErr == nil {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return true, err
		}
	}
	return true, nil
}

// fileColumns lists columns of the files table in scanFiles order.
const fileColumns = `id,created_at,expires_at,filename,mime_type,bytes,purpose,sha256,source`

// scanFiles reads file rows and closes the result set.
func scanFiles(rows *sql.Rows) ([]StoredFile, error) {
	defer rows.Close()
	var files []StoredFile
	for rows.Next() {
		var file StoredFile
		var created, expires int64
		if err := rows.Scan(&file.ID, &created, &expires, &file.Filename, &file.MIMEType, &file.Bytes, &file.Purpose, &file.SHA256, &file.Source); err != nil {
			return nil, err
		}
		file.CreatedAt = time.UnixMilli(created)
		if expires > 0 {
			file.ExpiresAt = time.UnixMilli(expires)
		}
		files = append(files, file)
	}
	return files, rows.Err()
}

// purgeFiles deletes expired files, generated files older than GeneratedRetention, and oldest non-expired files when total size exceeds FilesLimit.
func (store *Store) purgeFiles(ctx context.Context) {
	now := time.Now()
	rows, err := store.reads.QueryContext(ctx, `SELECT id, expired FROM (SELECT id, expired,
 SUM(bytes) FILTER (WHERE NOT expired) OVER (ORDER BY created_at DESC, id DESC) AS total FROM (SELECT id, created_at, bytes,
 expires_at > 0 AND expires_at < ? OR source = 'generated' AND created_at < ? AS expired FROM files)) WHERE expired OR total > ?`,
		now.UnixMilli(), now.Add(-GeneratedRetention).UnixMilli(), FilesLimit)
	if err != nil {
		return
	}
	var ids []string
	overflow := 0
	for rows.Next() {
		var id string
		var expired bool
		if rows.Scan(&id, &expired) == nil {
			ids = append(ids, id)
			if !expired {
				overflow++
			}
		}
	}
	_ = rows.Close()
	if overflow > 0 {
		logging.Info(logging.SourceService, "total file size exceeded limit, removing oldest files", "limit", "4 GiB", "deleted", overflow)
	}
	for _, id := range ids {
		_, _ = store.DeleteFile(ctx, id)
	}
}
