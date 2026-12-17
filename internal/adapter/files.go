package adapter

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
	"github.com/gin-gonic/gin"
)

// fileUploadLimit is the maximum byte size for a single uploaded file
const fileUploadLimit = 2 << 30

// geminiFileTTL is the retention period for files uploaded via the Gemini Files API
const geminiFileTTL = 48 * time.Hour

// randomID returns prefix followed by n random characters; when lower is true, only lowercase letters and digits are used
func randomID(prefix string, n int, lower bool) string {
	alphabet := "abcdefghijklmnopqrstuvwxyz0123456789"
	if !lower {
		alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	}
	var builder strings.Builder
	builder.WriteString(prefix)
	limit := big.NewInt(int64(len(alphabet)))
	for range n {
		index, _ := rand.Int(rand.Reader, limit)
		builder.WriteByte(alphabet[index.Int64()])
	}
	return builder.String()
}

// fileReferencePattern matches the file ID in a Gemini file name or service file URI
var fileReferencePattern = regexp.MustCompile(`(?:^|/)files/([A-Za-z0-9_-]+)(?::download)?(?:[?#].*)?$`)

// storedFileID extracts the stored file ID from a file_id, Gemini file name files/<ID>, or file URI
func storedFileID(reference string) (string, bool) {
	reference = strings.TrimSpace(reference)
	if match := fileReferencePattern.FindStringSubmatch(reference); match != nil {
		return match[1], true
	}
	if reference != "" && !strings.ContainsAny(reference, "/:?#") {
		return reference, true
	}
	return "", false
}

// missingFileError indicates that a file referenced by a generation request is not in file storage
type missingFileError struct{ id string }

// Error returns the missing-file error description
func (e missingFileError) Error() string {
	return fmt.Sprintf("file %q was not found", e.id)
}

// storedFileData reads a file from file storage as a generation attachment
func storedFileData(ctx context.Context, id string) (*gemini.FileData, error) {
	store := sharedStore.Load()
	if store == nil {
		return nil, missingFileError{id: id}
	}
	file, data, err := store.ReadFile(ctx, id)
	if errors.Is(err, requestdb.ErrNotFound) {
		return nil, missingFileError{id: id}
	}
	if err != nil {
		return nil, err
	}
	return &gemini.FileData{Data: data, FileName: file.Filename, MimeType: file.MIMEType}, nil
}

// referencedFile resolves file references in a content part: Chat file.file_id, Responses file_id, and Anthropic source.file_id
func referencedFile(ctx context.Context, part map[string]json.RawMessage) (*gemini.FileData, bool, error) {
	var id string
	_ = json.Unmarshal(part["file_id"], &id)
	if id == "" {
		var source struct {
			Type   string `json:"type"`
			FileID string `json:"file_id"`
		}
		_ = json.Unmarshal(part["source"], &source)
		id = source.FileID
	}
	if id == "" {
		return nil, false, nil
	}
	file, err := storedFileData(ctx, id)
	return file, true, err
}

// youtubePattern matches YouTube video URLs
var youtubePattern = regexp.MustCompile(`^https?://(?:(?:www\.|m\.|music\.)?youtube\.com/|youtu\.be/)`)

// isYouTubeURL reports whether a URL is a YouTube video link; Gemini Web reads video content for such URLs via extension
func isYouTubeURL(value string) bool {
	return youtubePattern.MatchString(strings.TrimSpace(value))
}

// fileUploadMIME returns the uploaded file's MIME type: uses the declared type, or infers from extension and content when missing or generic octet-stream
func fileUploadMIME(declared string, filename string, head []byte) string {
	declared = strings.TrimSpace(strings.Split(declared, ";")[0])
	if declared != "" && declared != "application/octet-stream" {
		return declared
	}
	if byExtension := mime.TypeByExtension(strings.ToLower(filepath.Ext(filename))); byExtension != "" {
		return strings.Split(byExtension, ";")[0]
	}
	return strings.Split(http.DetectContentType(head), ";")[0]
}

// saveUpload writes uploaded content to file storage
func saveUpload(ctx context.Context, store *requestdb.Store, file requestdb.StoredFile, content io.Reader) (requestdb.StoredFile, error) {
	head := make([]byte, 512)
	count, err := io.ReadFull(content, head)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return requestdb.StoredFile{}, err
	}
	head = head[:count]
	file.MIMEType = fileUploadMIME(file.MIMEType, file.Filename, head)
	if file.Source == "" {
		file.Source = "uploaded"
	}
	return store.CreateFile(ctx, file, io.MultiReader(bytes.NewReader(head), content))
}

// anthropicRequest reports whether the request uses the Anthropic protocol
func anthropicRequest(c *gin.Context) bool {
	return c.GetHeader("anthropic-version") != "" || c.GetHeader("anthropic-beta") != ""
}

// openAIFileObject returns an OpenAI file object
func openAIFileObject(file requestdb.StoredFile) gin.H {
	var expires any
	if !file.ExpiresAt.IsZero() {
		expires = file.ExpiresAt.Unix()
	}
	return gin.H{
		"id": file.ID, "object": "file", "bytes": file.Bytes, "created_at": file.CreatedAt.Unix(), "expires_at": expires,
		"filename": file.Filename, "purpose": file.Purpose, "status": "processed", "status_details": nil,
	}
}

// anthropicFileObject returns an Anthropic file object
func anthropicFileObject(file requestdb.StoredFile) gin.H {
	return gin.H{
		"id": file.ID, "type": "file", "filename": file.Filename, "mime_type": file.MIMEType, "size_bytes": file.Bytes,
		"created_at": file.CreatedAt.UTC().Format(time.RFC3339Nano), "downloadable": file.Source == "generated",
	}
}

// writeFileNotFound writes a file-not-found error in the request's protocol format
func writeFileNotFound(c *gin.Context, id string) {
	if anthropicRequest(c) {
		writeClaudeError(c, http.StatusNotFound, "not_found_error", fmt.Sprintf("File not found: %s", id))
		return
	}
	writeOpenAIError(c, http.StatusNotFound, "file_not_found", fmt.Sprintf("No such File object: %s", id))
}

// writeStoreError writes a store error in the request's protocol format
func writeStoreError(c *gin.Context, err error) {
	if anthropicRequest(c) {
		writeClaudeError(c, http.StatusInternalServerError, "api_error", err.Error())
		return
	}
	writeOpenAIError(c, http.StatusInternalServerError, "server_error", err.Error())
}

// FileUploadHandler handles OpenAI and Anthropic file uploads, returning an Anthropic file object when anthropic-version is present
func FileUploadHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		anthropic := anthropicRequest(c)
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, fileUploadLimit)
		reader, err := c.Request.MultipartReader()
		if err != nil {
			writeFileRequestError(c, anthropic, "request must be multipart/form-data with a file field")
			return
		}
		fields := map[string]string{}
		var saved *requestdb.StoredFile
		for {
			part, err := reader.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				writeFileRequestError(c, anthropic, err.Error())
				return
			}
			if part.FormName() != "file" || part.FileName() == "" {
				value, _ := io.ReadAll(io.LimitReader(part, 1<<20))
				fields[part.FormName()] = string(value)
				continue
			}
			if saved != nil {
				writeFileRequestError(c, anthropic, "only one file can be uploaded per request")
				return
			}
			record := requestdb.StoredFile{Filename: filepath.Base(part.FileName()), MIMEType: part.Header.Get("Content-Type")}
			if anthropic {
				record.ID, record.Purpose = randomID("file_", 24, false), "anthropic"
			} else {
				record.ID = randomID("file-", 24, false)
			}
			file, err := saveUpload(c.Request.Context(), store, record, part)
			if err != nil {
				writeFileRequestError(c, anthropic, err.Error())
				return
			}
			saved = &file
		}
		if saved == nil {
			writeFileRequestError(c, anthropic, "file is required")
			return
		}
		if anthropic {
			c.JSON(http.StatusOK, anthropicFileObject(*saved))
			return
		}
		purpose := strings.TrimSpace(fields["purpose"])
		if purpose == "" {
			_, _ = store.DeleteFile(c.Request.Context(), saved.ID)
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "Missing required parameter: 'purpose'.")
			return
		}
		saved.Purpose = purpose
		retention, err := openAIFileRetention(purpose, strings.TrimSpace(fields["expires_after[anchor]"]), strings.TrimSpace(fields["expires_after[seconds]"]))
		if err != nil {
			_, _ = store.DeleteFile(c.Request.Context(), saved.ID)
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		if retention > 0 {
			saved.ExpiresAt = saved.CreatedAt.Add(retention)
		}
		if err := store.UpdateFile(c.Request.Context(), *saved); err != nil {
			writeStoreError(c, err)
			return
		}
		c.JSON(http.StatusOK, openAIFileObject(*saved))
	}
}

// openAIBatchFileRetention is the retention period for batch-purpose files without expires_after
const openAIBatchFileRetention = 30 * 24 * time.Hour

// openAIFileRetention returns the retention duration for an uploaded file per OpenAI rules: expires_after anchored to created_at between 3600 and 2592000 seconds, 30 days for batch without expires_after, or 0 (non-expiring) otherwise
func openAIFileRetention(purpose, anchor, seconds string) (time.Duration, error) {
	if anchor == "" && seconds == "" {
		if purpose == "batch" {
			return openAIBatchFileRetention, nil
		}
		return 0, nil
	}
	if anchor != "created_at" {
		return 0, fmt.Errorf("Invalid value for 'expires_after[anchor]': expected 'created_at'.")
	}
	value, err := strconv.ParseInt(seconds, 10, 64)
	if err != nil || value < 3600 || value > 2592000 {
		return 0, fmt.Errorf("Invalid value for 'expires_after[seconds]': must be an integer between 3600 and 2592000.")
	}
	return time.Duration(value) * time.Second, nil
}

// writeFileRequestError writes an upload request error in the corresponding protocol format
func writeFileRequestError(c *gin.Context, anthropic bool, message string) {
	if anthropic {
		writeClaudeError(c, http.StatusBadRequest, "invalid_request_error", message)
		return
	}
	writeOpenAIError(c, http.StatusBadRequest, "invalid_request", message)
}

// FileListHandler lists files: OpenAI paginates by purpose, order, after, and limit (returning an empty page for unknown after); see listAnthropicFiles for Anthropic
func FileListHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		if anthropicRequest(c) {
			listAnthropicFiles(c, store)
			return
		}
		limit := 10000
		if raw := c.Query("limit"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > 10000 {
				writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "limit must be between 1 and 10000")
				return
			}
			limit = value
		}
		order := c.DefaultQuery("order", "desc")
		if order != "asc" && order != "desc" {
			writeOpenAIError(c, http.StatusBadRequest, "invalid_request", "order must be asc or desc")
			return
		}
		files, more, err := store.Files(c.Request.Context(), requestdb.FileQuery{Purpose: c.Query("purpose"), Ascending: order == "asc", After: c.Query("after"), Limit: limit})
		if errors.Is(err, requestdb.ErrNotFound) {
			files, more, err = nil, false, nil
		}
		if err != nil {
			writeStoreError(c, err)
			return
		}
		data := make([]gin.H, 0, len(files))
		for _, file := range files {
			data = append(data, openAIFileObject(file))
		}
		list := gin.H{"object": "list", "data": data, "first_id": nil, "last_id": nil, "has_more": more}
		if len(files) > 0 {
			list["first_id"], list["last_id"] = files[0].ID, files[len(files)-1].ID
		}
		c.JSON(http.StatusOK, list)
	}
}

// anthropicPagePrefix is the prefix for Anthropic Files list page cursors, followed by the last file ID of the previous page
const anthropicPagePrefix = "page_"

// listAnthropicFiles lists files per Anthropic Files API (ids, limit, page, after_id, before_id, newest first) with next_page, first_id, last_id, has_more; unknown cursors return an empty page
func listAnthropicFiles(c *gin.Context, store *requestdb.Store) {
	limit := 20
	if raw := c.Query("limit"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 1000 {
			writeClaudeError(c, http.StatusBadRequest, "invalid_request_error", "limit must be between 1 and 1000")
			return
		}
		limit = value
	}
	query := requestdb.FileQuery{After: cmp.Or(strings.TrimPrefix(c.Query("page"), anthropicPagePrefix), c.Query("after_id")), Limit: limit}
	before := c.Query("before_id")
	if before != "" {
		query.After, query.Ascending = before, true
	}
	for _, value := range append(c.QueryArray("ids"), c.QueryArray("ids[]")...) {
		query.IDs = append(query.IDs, strings.Split(value, ",")...)
	}
	if len(query.IDs) > 0 {
		query.After, query.Limit = "", len(query.IDs)
	}
	files, more, err := store.Files(c.Request.Context(), query)
	if errors.Is(err, requestdb.ErrNotFound) {
		files, more, err = nil, false, nil
	}
	if err != nil {
		writeStoreError(c, err)
		return
	}
	if before != "" {
		slices.Reverse(files)
	}
	data := make([]gin.H, 0, len(files))
	for _, file := range files {
		data = append(data, anthropicFileObject(file))
	}
	list := gin.H{"data": data, "next_page": nil, "first_id": nil, "last_id": nil, "has_more": more}
	if len(files) > 0 {
		list["first_id"], list["last_id"] = files[0].ID, files[len(files)-1].ID
	}
	if more && before == "" {
		list["next_page"] = anthropicPagePrefix + files[len(files)-1].ID
	}
	c.JSON(http.StatusOK, list)
}

// FileRetrieveHandler returns OpenAI or Anthropic file metadata
func FileRetrieveHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("file")
		file, err := store.File(c.Request.Context(), id)
		if errors.Is(err, requestdb.ErrNotFound) {
			writeFileNotFound(c, id)
			return
		}
		if err != nil {
			writeStoreError(c, err)
			return
		}
		if anthropicRequest(c) {
			c.JSON(http.StatusOK, anthropicFileObject(file))
			return
		}
		c.JSON(http.StatusOK, openAIFileObject(file))
	}
}

// FileContentHandler returns file content
func FileContentHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("file")
		serveStoredFile(c, store, id, func() { writeFileNotFound(c, id) }, func(err error) { writeStoreError(c, err) })
	}
}

// serveStoredFile serves file content with its MIME type and filename
func serveStoredFile(c *gin.Context, store *requestdb.Store, id string, notFound func(), failed func(error)) {
	file, content, err := store.OpenFile(c.Request.Context(), id)
	if errors.Is(err, requestdb.ErrNotFound) {
		notFound()
		return
	}
	if err != nil {
		failed(err)
		return
	}
	defer content.Close()
	c.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": file.Filename}))
	c.DataFromReader(http.StatusOK, file.Bytes, file.MIMEType, content, nil)
}

// FileDeleteHandler deletes a file; Anthropic returns a file_deleted object
func FileDeleteHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := c.Param("file")
		deleted, err := store.DeleteFile(c.Request.Context(), id)
		if err != nil {
			writeStoreError(c, err)
			return
		}
		if !deleted {
			writeFileNotFound(c, id)
			return
		}
		if anthropicRequest(c) {
			c.JSON(http.StatusOK, gin.H{"id": id, "type": "file_deleted"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"id": id, "object": "file", "deleted": true})
	}
}

// geminiFileObject returns a Gemini Files API File resource
func geminiFileObject(c *gin.Context, file requestdb.StoredFile) gin.H {
	digest, _ := hex.DecodeString(file.SHA256)
	object := gin.H{
		"name": "files/" + file.ID, "displayName": file.Filename, "mimeType": file.MIMEType,
		"sizeBytes": strconv.FormatInt(file.Bytes, 10), "createTime": file.CreatedAt.UTC().Format(time.RFC3339Nano),
		"updateTime": file.CreatedAt.UTC().Format(time.RFC3339Nano), "sha256Hash": base64.StdEncoding.EncodeToString(digest),
		"uri": RequestBaseURL(c) + "/v1beta/files/" + file.ID, "state": "ACTIVE", "source": "UPLOADED",
	}
	if !file.ExpiresAt.IsZero() {
		object["expirationTime"] = file.ExpiresAt.UTC().Format(time.RFC3339Nano)
	}
	if file.Source == "generated" {
		object["source"] = "GENERATED"
		object["downloadUri"] = RequestBaseURL(c) + "/v1beta/files/" + file.ID + ":download?alt=media"
	}
	return object
}

// RequestBaseURL returns the scheme and host used by the client to reach this service
func RequestBaseURL(c *gin.Context) string {
	scheme := "http"
	if c.Request.TLS != nil {
		scheme = "https"
	}
	if forwarded := strings.TrimSpace(strings.Split(c.GetHeader("X-Forwarded-Proto"), ",")[0]); forwarded != "" {
		scheme = forwarded
	}
	host := c.Request.Host
	if forwarded := strings.TrimSpace(strings.Split(c.GetHeader("X-Forwarded-Host"), ",")[0]); forwarded != "" {
		host = forwarded
	}
	return scheme + "://" + host
}

// writeGeminiFileNotFound returns 403 PERMISSION_DENIED for a missing file, matching the official API
func writeGeminiFileNotFound(c *gin.Context, id string) {
	writeGeminiError(c, http.StatusForbidden, "PERMISSION_DENIED", geminiFileNotFound(id).Message)
}

// geminiFileNotFound returns the same file-not-found error as the official API, used when Gemini generation or countTokens references a missing file
func geminiFileNotFound(id string) *gemini.ProtocolError {
	return &gemini.ProtocolError{HTTPStatus: http.StatusForbidden, Message: fmt.Sprintf("You do not have permission to access the File %s or it may not exist.", id)}
}

// geminiFileID validates the ID in a Gemini file name: lowercase letters, digits, and hyphens, up to 40 characters
var geminiFileID = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$`)

// pendingUpload represents a Gemini resumable upload session
type pendingUpload struct {
	file      requestdb.StoredFile
	temporary string
	size      int64
	expected  int64
	created   time.Time
}

// geminiUploads stores active resumable upload sessions
var geminiUploads = struct {
	sync.Mutex
	sessions map[string]*pendingUpload
}{sessions: make(map[string]*pendingUpload)}

// geminiFileMetadata holds File metadata in an upload request
type geminiFileMetadata struct {
	File struct {
		Name        string `json:"name"`
		DisplayName string `json:"displayName"`
		MimeType    string `json:"mimeType"`
	} `json:"file"`
}

// GeminiFileUploadHandler handles resumable, multipart, and single-shot media uploads on /upload/v1beta/files
func GeminiFileUploadHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, fileUploadLimit)
		if uploadID := c.Query("upload_id"); uploadID != "" {
			continueGeminiUpload(c, store, uploadID)
			return
		}
		protocol := strings.ToLower(c.GetHeader("X-Goog-Upload-Protocol"))
		if protocol == "" {
			protocol = c.Query("uploadType")
		}
		switch protocol {
		case "resumable":
			startGeminiUpload(c, store)
		case "multipart":
			multipartGeminiUpload(c, store)
		default:
			record, err := newGeminiFile(store, c, geminiFileMetadata{})
			if err != nil {
				writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
				return
			}
			record.MIMEType = c.GetHeader("Content-Type")
			finishGeminiUpload(c, store, record, c.Request.Body)
		}
	}
}

// newGeminiFile creates a file record from upload metadata, returning an error if name already exists
func newGeminiFile(store *requestdb.Store, c *gin.Context, metadata geminiFileMetadata) (requestdb.StoredFile, error) {
	id := randomID("", 12, true)
	if name := strings.TrimPrefix(strings.TrimSpace(metadata.File.Name), "files/"); name != "" {
		if !geminiFileID.MatchString(name) {
			return requestdb.StoredFile{}, fmt.Errorf("file name %q must contain only lowercase letters, digits and dashes, up to 40 characters", metadata.File.Name)
		}
		if _, err := store.File(c.Request.Context(), name); err == nil {
			return requestdb.StoredFile{}, errFileExists
		}
		id = name
	}
	created := time.Now()
	return requestdb.StoredFile{
		ID: id, CreatedAt: created, ExpiresAt: created.Add(geminiFileTTL), Filename: metadata.File.DisplayName,
		MIMEType: metadata.File.MimeType, Purpose: "gemini", Source: "uploaded",
	}, nil
}

// errFileExists indicates that the requested upload file name already exists
var errFileExists = errors.New("file already exists")

// removeStaleUploads removes leftover resumable-upload temporary files in the files directory from previous runs
func removeStaleUploads(store *requestdb.Store) {
	if store == nil {
		return
	}
	dir, err := store.FilesDir()
	if err != nil {
		return
	}
	paths, _ := filepath.Glob(filepath.Join(dir, "upload-*.part"))
	for _, path := range paths {
		if err := os.Remove(path); err != nil {
			logging.Warn(logging.SourceService, "Failed to remove leftover temporary upload file", "file", path, "error", err)
		}
	}
}

// writeGeminiUploadError writes an upload metadata error, returning 409 ALREADY_EXISTS when the file name already exists
func writeGeminiUploadError(c *gin.Context, err error) {
	if errors.Is(err, errFileExists) {
		writeGeminiError(c, http.StatusConflict, "ALREADY_EXISTS", "File already exists.")
		return
	}
	writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
}

// startGeminiUpload starts a resumable upload session and returns the continuation URL in the X-Goog-Upload-URL header
func startGeminiUpload(c *gin.Context, store *requestdb.Store) {
	var metadata geminiFileMetadata
	if body, _ := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20)); len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &metadata); err != nil {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid file metadata: "+err.Error())
			return
		}
	}
	record, err := newGeminiFile(store, c, metadata)
	if err != nil {
		writeGeminiUploadError(c, err)
		return
	}
	if record.MIMEType == "" {
		record.MIMEType = c.GetHeader("X-Goog-Upload-Header-Content-Type")
	}
	dir, err := store.FilesDir()
	if err == nil {
		err = os.MkdirAll(dir, 0o700)
	}
	var temporary *os.File
	if err == nil {
		temporary, err = os.CreateTemp(dir, "upload-*.part")
	}
	if err != nil {
		writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	temporary.Close()
	expected, _ := strconv.ParseInt(c.GetHeader("X-Goog-Upload-Header-Content-Length"), 10, 64)
	uploadID := randomID("", 32, false)
	geminiUploads.Lock()
	for id, session := range geminiUploads.sessions {
		if time.Since(session.created) > 7*24*time.Hour {
			_ = os.Remove(session.temporary)
			delete(geminiUploads.sessions, id)
		}
	}
	geminiUploads.sessions[uploadID] = &pendingUpload{file: record, temporary: temporary.Name(), expected: expected, created: time.Now()}
	geminiUploads.Unlock()
	c.Header("X-Goog-Upload-URL", RequestBaseURL(c)+"/upload/v1beta/files?upload_id="+url.QueryEscape(uploadID)+"&upload_protocol=resumable")
	c.Header("X-Goog-Upload-Status", "active")
	c.Header("X-Goog-Upload-Chunk-Granularity", "8388608")
	c.Status(http.StatusOK)
}

// geminiUploadExists reports whether id is an active resumable upload session (used to authorize continuation requests)
func geminiUploadExists(id string) bool {
	if id == "" {
		return false
	}
	geminiUploads.Lock()
	defer geminiUploads.Unlock()
	return geminiUploads.sessions[id] != nil
}

// continueGeminiUpload appends data, queries progress, or finalizes an upload according to X-Goog-Upload-Command
func continueGeminiUpload(c *gin.Context, store *requestdb.Store, uploadID string) {
	geminiUploads.Lock()
	session := geminiUploads.sessions[uploadID]
	geminiUploads.Unlock()
	if session == nil {
		writeGeminiError(c, http.StatusNotFound, "NOT_FOUND", "upload session was not found")
		return
	}
	commands := map[string]bool{}
	for _, command := range strings.Split(c.GetHeader("X-Goog-Upload-Command"), ",") {
		commands[strings.ToLower(strings.TrimSpace(command))] = true
	}
	if commands["query"] {
		c.Header("X-Goog-Upload-Status", "active")
		c.Header("X-Goog-Upload-Size-Received", strconv.FormatInt(session.size, 10))
		c.Status(http.StatusOK)
		return
	}
	if commands["cancel"] {
		geminiUploads.Lock()
		delete(geminiUploads.sessions, uploadID)
		geminiUploads.Unlock()
		_ = os.Remove(session.temporary)
		c.Header("X-Goog-Upload-Status", "cancelled")
		c.Status(http.StatusOK)
		return
	}
	if commands["upload"] {
		if offset := c.GetHeader("X-Goog-Upload-Offset"); offset != "" && offset != strconv.FormatInt(session.size, 10) {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("upload offset %s does not match received size %d", offset, session.size))
			return
		}
		output, err := os.OpenFile(session.temporary, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		written, copyErr := io.Copy(output, c.Request.Body)
		output.Close()
		session.size += written
		if copyErr != nil {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", copyErr.Error())
			return
		}
	}
	if !commands["finalize"] {
		c.Header("X-Goog-Upload-Status", "active")
		c.Header("X-Goog-Upload-Size-Received", strconv.FormatInt(session.size, 10))
		c.Status(http.StatusOK)
		return
	}
	geminiUploads.Lock()
	delete(geminiUploads.sessions, uploadID)
	geminiUploads.Unlock()
	defer os.Remove(session.temporary)
	if session.expected > 0 && session.size != session.expected {
		writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", fmt.Sprintf("received %d bytes, expected %d", session.size, session.expected))
		return
	}
	content, err := os.Open(session.temporary)
	if err != nil {
		writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	defer content.Close()
	finishGeminiUpload(c, store, session.file, content)
}

// multipartGeminiUpload handles multipart/related uploads: part 1 is JSON metadata and part 2 is file content
func multipartGeminiUpload(c *gin.Context, store *requestdb.Store) {
	_, parameters, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil || parameters["boundary"] == "" {
		writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "multipart upload requires a boundary")
		return
	}
	reader := multipart.NewReader(c.Request.Body, parameters["boundary"])
	first, err := reader.NextPart()
	if err != nil {
		writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	var metadata geminiFileMetadata
	if err := json.NewDecoder(io.LimitReader(first, 1<<20)).Decode(&metadata); err != nil {
		writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid file metadata: "+err.Error())
		return
	}
	content, err := reader.NextPart()
	if err != nil {
		writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "multipart upload is missing the file content")
		return
	}
	record, err := newGeminiFile(store, c, metadata)
	if err != nil {
		writeGeminiUploadError(c, err)
		return
	}
	if record.MIMEType == "" {
		record.MIMEType = content.Header.Get("Content-Type")
	}
	finishGeminiUpload(c, store, record, content)
}

// finishGeminiUpload saves the file and returns {"file": File}
func finishGeminiUpload(c *gin.Context, store *requestdb.Store, record requestdb.StoredFile, content io.Reader) {
	file, err := saveUpload(c.Request.Context(), store, record, content)
	if err != nil {
		writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	c.Header("X-Goog-Upload-Status", "final")
	c.JSON(http.StatusOK, gin.H{"file": geminiFileObject(c, file)})
}

// GeminiFileListHandler lists Gemini files paginated by pageSize and pageToken
func GeminiFileListHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		limit := 10
		if raw := c.Query("pageSize"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 0 {
				writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "pageSize must be a non-negative integer")
				return
			}
			limit = min(max(value, 1), 100)
			if value == 0 {
				limit = 10
			}
		}
		files, more, err := store.Files(c.Request.Context(), requestdb.FileQuery{After: c.Query("pageToken"), Limit: limit})
		if errors.Is(err, requestdb.ErrNotFound) {
			writeGeminiError(c, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid pageToken")
			return
		}
		if err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		data := make([]gin.H, 0, len(files))
		for _, file := range files {
			data = append(data, geminiFileObject(c, file))
		}
		response := gin.H{}
		if len(data) > 0 {
			response["files"] = data
		}
		if more {
			response["nextPageToken"] = files[len(files)-1].ID
		}
		c.JSON(http.StatusOK, response)
	}
}

// geminiFileName extracts the file ID from the path parameter and whether download was requested
func geminiFileName(c *gin.Context) (string, bool) {
	name := c.Param("file")
	if id, ok := strings.CutSuffix(name, ":download"); ok {
		return id, true
	}
	return name, false
}

// GeminiFileGetHandler returns the Gemini file resource, or its contents for files/{name}:download
func GeminiFileGetHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, download := geminiFileName(c)
		if download {
			serveStoredFile(c, store, id, func() { writeGeminiFileNotFound(c, id) }, func(err error) {
				writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			})
			return
		}
		file, err := store.File(c.Request.Context(), id)
		if errors.Is(err, requestdb.ErrNotFound) {
			writeGeminiFileNotFound(c, id)
			return
		}
		if err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		c.JSON(http.StatusOK, geminiFileObject(c, file))
	}
}

// GeminiFileDeleteHandler deletes a Gemini file and returns an empty JSON object
func GeminiFileDeleteHandler(store *requestdb.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, _ := geminiFileName(c)
		deleted, err := store.DeleteFile(c.Request.Context(), id)
		if err != nil {
			writeGeminiError(c, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		if !deleted {
			writeGeminiFileNotFound(c, id)
			return
		}
		logging.Debug(logging.SourceRequest, "Deleted file", "", id)
		c.JSON(http.StatusOK, gin.H{})
	}
}
