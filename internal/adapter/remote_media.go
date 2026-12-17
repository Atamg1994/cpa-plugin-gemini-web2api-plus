package adapter

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/Mag1cFall/Gemini-Web2API/internal/balancer"
	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

const (
	// remoteImageUploadLimit is the memory limit for downloading inline remote images in messages (50 MiB)
	remoteImageUploadLimit = 50 << 20
	// remoteMediaUploadLimit is the memory limit for downloading inline remote audio/video/documents in messages (100 MiB)
	remoteMediaUploadLimit = 100 << 20
)

// errNoMediaClient indicates no ready account is available to download remote media
var errNoMediaClient = errors.New("no ready account available to download remote media")

// fetchRemoteImage downloads a client-supplied http(s) image URL over public addresses only, bounded by remoteImageUploadLimit
func fetchRemoteImage(ctx context.Context, client *gemini.Client, rawURL string) ([]byte, error) {
	return fetchRemoteMediaWithLimit(ctx, client, rawURL, remoteImageUploadLimit)
}

// fetchRemoteMedia downloads a client-supplied http(s) media URL via client's browser identity and egress over public addresses only, bounded by remoteMediaUploadLimit
func fetchRemoteMedia(ctx context.Context, client *gemini.Client, rawURL string) ([]byte, error) {
	return fetchRemoteMediaWithLimit(ctx, client, rawURL, remoteMediaUploadLimit)
}

func fetchRemoteMediaWithLimit(ctx context.Context, client *gemini.Client, rawURL string, limit int64) ([]byte, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("media URL must use http or https: %s", rawURL)
	}
	if client == nil {
		return nil, errNoMediaClient
	}
	return client.FetchRemoteMedia(ctx, rawURL, limit)
}

// countClient returns the client of the first ready account, used by token-counting endpoints to download remote media
func countClient(pool *balancer.AccountPool) *gemini.Client {
	for _, account := range pool.CatalogAccounts() {
		if account.Ready {
			return account.Client
		}
	}
	return nil
}
