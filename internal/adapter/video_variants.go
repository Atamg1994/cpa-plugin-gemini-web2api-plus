package adapter

import (
	"bytes"
	"context"
	"net/http"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/Mag1cFall/Gemini-Web2API/internal/logging"
	"github.com/Mag1cFall/Gemini-Web2API/internal/requestdb"
)

// videoThumbnailFileID returns the thumbnail file ID derived from a video file ID
func videoThumbnailFileID(fileID string) string {
	return fileID + "-thumbnail"
}

// saveVideoThumbnail downloads and saves the thumbnail listed on a web video item using the generating account, logging and skipping on failure
func saveVideoThumbnail(ctx context.Context, client *gemini.Client, store *requestdb.Store, fileID string, media gemini.Media) {
	if media.Thumbnail == "" {
		return
	}
	data, err := client.FetchMedia(ctx, media.Thumbnail)
	if err == nil {
		created := time.Now()
		_, err = store.CreateFile(context.WithoutCancel(ctx), requestdb.StoredFile{
			ID: videoThumbnailFileID(fileID), CreatedAt: created, ExpiresAt: created.Add(requestdb.GeneratedRetention),
			Filename: fileID + "-thumbnail", MIMEType: http.DetectContentType(data), Purpose: "video", Source: "generated",
		}, bytes.NewReader(data))
	}
	if err != nil {
		logging.Warn("video", "Failed to save video thumbnail", "error", err)
	}
}
