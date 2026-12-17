package gemini

import (
	"crypto/sha256"
	"sync"
	"time"
)

const (
	// uploadCacheTTL is the lifetime of per-account cached attachment uploads.
	uploadCacheTTL = 25 * time.Minute
	// uploadCacheCap is the maximum number of uploaded attachments cached per account.
	uploadCacheCap = 128
)

type cachedUpload struct {
	file    FileData
	expires time.Time
}

// uploadCache caches recently uploaded and processed attachment references (URL, MIME, FileID) per account keyed by SHA-256.
type uploadCache struct {
	mu      sync.Mutex
	entries map[[32]byte]cachedUpload
}

// hashBytes returns the SHA-256 digest of data.
func hashBytes(data []byte) [32]byte {
	return sha256.Sum256(data)
}

// uploadCacheKey derives a cache and dedup key from normalized MIME type, filename, and raw bytes so identical bytes with different MIME or filenames are not merged.
func uploadCacheKey(file FileData) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(uploadMIME(file.MimeType, file.Data)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(file.FileName))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(file.Data)
	var key [32]byte
	h.Sum(key[:0])
	return key
}

// get retrieves a non-expired cached upload, pruning expired entries on hit.
func (u *uploadCache) get(key [32]byte, now time.Time) (FileData, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.entries == nil {
		return FileData{}, false
	}
	entry, ok := u.entries[key]
	if !ok {
		return FileData{}, false
	}
	if !now.Before(entry.expires) {
		delete(u.entries, key)
		return FileData{}, false
	}
	return entry.file, true
}

// put stores an uploaded attachment, evicting expired and oldest-expiring entries when at capacity.
func (u *uploadCache) put(key [32]byte, file FileData, now time.Time) {
	if file.URL == "" || file.FileID == "" {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.entries == nil {
		u.entries = make(map[[32]byte]cachedUpload)
	}
	for k, entry := range u.entries {
		if !now.Before(entry.expires) {
			delete(u.entries, k)
		}
	}
	for len(u.entries) >= uploadCacheCap {
		var oldestKey [32]byte
		var oldest time.Time
		first := true
		for k, entry := range u.entries {
			if first || entry.expires.Before(oldest) {
				oldestKey, oldest, first = k, entry.expires, false
			}
		}
		delete(u.entries, oldestKey)
	}
	u.entries[key] = cachedUpload{
		file:    FileData{URL: file.URL, MimeType: file.MimeType, FileID: file.FileID},
		expires: now.Add(uploadCacheTTL),
	}
}

// delete removes cached entries for the specified keys (e.g., when upstream returns 1100 invalidating an attachment).
func (u *uploadCache) delete(keys [][32]byte) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, key := range keys {
		delete(u.entries, key)
	}
}
