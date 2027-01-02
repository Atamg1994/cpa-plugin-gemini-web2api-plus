package adapter

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
	"github.com/gin-gonic/gin"
	"golang.org/x/net/html"
)

// urlContextLimit is the maximum number of webpages fetched per request, matching the Gemini API urlContext limit of 20 URLs
const urlContextLimit = 20

// urlContextKey is the Gin context key storing fetched pages so account-switch retries reuse the same results
const urlContextKey = "url_context_pages"

// pageURLPattern matches http and https URLs in user text
var pageURLPattern = regexp.MustCompile(`https?://[A-Za-z0-9\-._~:/?#@!$&*+,;=%]+`)

// fetchedPage represents a webpage fetched by the service for Anthropic web_fetch or Gemini urlContext
type fetchedPage struct {
	URL string
	// Title is the HTML page title
	Title string
	// Text is the extracted body text (empty when File is non-nil)
	Text string
	// File holds non-text content such as PDFs, sent to the model as an attachment
	File *gemini.FileData
	// Err is the fetch failure reason
	Err         error
	RetrievedAt time.Time
}

// pageURLs returns deduplicated URLs from text in appearance order with trailing punctuation stripped
func pageURLs(text string) []string {
	var urls []string
	seen := map[string]bool{}
	for _, match := range pageURLPattern.FindAllString(text, -1) {
		match = strings.TrimRight(match, ".,;:!?。，；：！？")
		if !seen[match] {
			seen[match] = true
			urls = append(urls, match)
		}
	}
	return urls
}

// errURLNotAllowed indicates the URL domain is not in web_fetch's allowed list or is in its blocked list
var errURLNotAllowed = errors.New("web_fetch domain settings do not allow fetching this URL")

// urlContextPages fetches URLs from the last user message once per request (up to limit), skipping URLs disallowed by allowed/blocked lists
func urlContextPages(c *gin.Context, client *gemini.Client, text string, limit int, allowed, blocked []string) []fetchedPage {
	if cached, ok := c.Get(urlContextKey); ok {
		return cached.([]fetchedPage)
	}
	urls := pageURLs(text)
	if len(urls) > limit {
		urls = urls[:limit]
	}
	pages := make([]fetchedPage, len(urls))
	const urlContextConcurrency = 4
	sem := make(chan struct{}, min(urlContextConcurrency, max(len(urls), 1)))
	var wg sync.WaitGroup
	ctx := c.Request.Context()
	for index, address := range urls {
		if !domainsPermit(address, allowed, blocked) {
			pages[index] = fetchedPage{URL: address, Err: errURLNotAllowed, RetrievedAt: time.Now().UTC()}
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, addr string) {
			defer wg.Done()
			defer func() { <-sem }()
			pages[i] = fetchPage(ctx, client, addr)
		}(index, address)
	}
	wg.Wait()
	c.Set(urlContextKey, pages)
	return pages
}

// requestPages returns the webpages fetched for the current request
func requestPages(c *gin.Context) []fetchedPage {
	pages, _ := c.Get(urlContextKey)
	result, _ := pages.([]fetchedPage)
	return result
}

// fetchPage fetches a webpage using the account's browser identity and egress: extracts title and body text for HTML, keeps plain text verbatim, and attaches PDFs/images/binary files
func fetchPage(ctx context.Context, client *gemini.Client, address string) fetchedPage {
	page := fetchedPage{URL: address, RetrievedAt: time.Now().UTC()}
	data, err := fetchRemoteMedia(ctx, client, address)
	if err != nil {
		page.Err = err
		return page
	}
	mediaType := http.DetectContentType(data)
	switch {
	case strings.HasPrefix(mediaType, "text/html"):
		page.Title, page.Text = htmlText(string(data))
	case strings.HasPrefix(mediaType, "text/"):
		page.Text = string(data)
	default:
		mediaType, _, _ = strings.Cut(mediaType, ";")
		page.File = &gemini.FileData{Data: data, FileName: generatedFileName("page", mediaType, data), MimeType: mediaType}
	}
	return page
}

// htmlText extracts title and body text from HTML, stripping scripts, styles, and hidden elements while inserting newlines between block elements
func htmlText(source string) (string, string) {
	document, err := html.Parse(strings.NewReader(source))
	if err != nil {
		return "", source
	}
	var title string
	var builder strings.Builder
	var walk func(*html.Node)
	walk = func(node *html.Node) {
		if node.Type == html.ElementNode {
			switch node.Data {
			case "script", "style", "noscript", "template", "svg", "head":
				if node.Data == "head" {
					for child := node.FirstChild; child != nil; child = child.NextSibling {
						if child.Type == html.ElementNode && child.Data == "title" && child.FirstChild != nil {
							title = strings.TrimSpace(child.FirstChild.Data)
						}
					}
				}
				return
			case "br", "p", "div", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "pre", "section", "article", "header", "footer", "table", "ul", "ol", "blockquote":
				builder.WriteByte('\n')
			}
		}
		if node.Type == html.TextNode {
			builder.WriteString(node.Data)
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			walk(child)
		}
	}
	walk(document)
	lines := strings.Split(builder.String(), "\n")
	kept := lines[:0]
	for _, line := range lines {
		if line = strings.Join(strings.Fields(line), " "); line != "" {
			kept = append(kept, line)
		}
	}
	return title, strings.Join(kept, "\n")
}

// pagePrompt formats fetched pages into a prompt section and returns the section along with attachments to send
func pagePrompt(pages []fetchedPage) (string, []gemini.FileData) {
	if len(pages) == 0 {
		return "", nil
	}
	var builder strings.Builder
	var files []gemini.FileData
	builder.WriteString("The service fetched the webpage URLs provided by the user with the following results:")
	for _, page := range pages {
		switch {
		case page.Err != nil:
			fmt.Fprintf(&builder, "\n[Page:%s]\nFetch failed: %s\n[/Page]", page.URL, page.Err)
		case page.File != nil:
			fmt.Fprintf(&builder, "\n[Page:%s]\nContent attached as %s\n[/Page]", page.URL, page.File.FileName)
			files = append(files, *page.File)
		default:
			fence := strings.Repeat("`", max(3, longestBacktickRun(page.Text)+1))
			fmt.Fprintf(&builder, "\n[Page:%s]\n", page.URL)
			if page.Title != "" {
				fmt.Fprintf(&builder, "Title: %s\n", page.Title)
			}
			fmt.Fprintf(&builder, "%s\n%s\n%s\n[/Page]", fence, page.Text, fence)
		}
	}
	return builder.String(), files
}

// longestBacktickRun returns the longest contiguous run of backticks in text
func longestBacktickRun(text string) int {
	longest, current := 0, 0
	for _, char := range text {
		if char == '`' {
			current++
			longest = max(longest, current)
		} else {
			current = 0
		}
	}
	return longest
}

// anthropicFetchBlocks returns server_tool_use and web_fetch_tool_result blocks corresponding to fetched pages
func anthropicFetchBlocks(responseID string, pages []fetchedPage) []gin.H {
	blocks := make([]gin.H, 0, 2*len(pages))
	for index, page := range pages {
		id := fmt.Sprintf("srvtoolu_%s_fetch_%d", strings.TrimPrefix(responseID, "msg_"), index)
		var content gin.H
		switch {
		case errors.Is(page.Err, errURLNotAllowed):
			content = gin.H{"type": "web_fetch_tool_result_error", "error_code": "url_not_allowed"}
		case page.Err != nil:
			content = gin.H{"type": "web_fetch_tool_result_error", "error_code": "url_not_accessible"}
		case page.File != nil:
			source := gin.H{"type": "base64", "media_type": page.File.MimeType, "data": base64.StdEncoding.EncodeToString(page.File.Data)}
			content = gin.H{"type": "web_fetch_result", "url": page.URL, "content": gin.H{"type": "document", "source": source, "title": page.Title}, "retrieved_at": page.RetrievedAt.Format(time.RFC3339)}
		default:
			source := gin.H{"type": "text", "media_type": "text/plain", "data": page.Text}
			content = gin.H{"type": "web_fetch_result", "url": page.URL, "content": gin.H{"type": "document", "source": source, "title": page.Title}, "retrieved_at": page.RetrievedAt.Format(time.RFC3339)}
		}
		blocks = append(blocks,
			gin.H{"type": "server_tool_use", "id": id, "name": "web_fetch", "input": gin.H{"url": page.URL}},
			gin.H{"type": "web_fetch_tool_result", "tool_use_id": id, "content": content},
		)
	}
	return blocks
}

// geminiURLContextMetadata returns urlContextMetadata corresponding to fetched pages
func geminiURLContextMetadata(pages []fetchedPage) gin.H {
	metadata := make([]gin.H, 0, len(pages))
	for _, page := range pages {
		status := "URL_RETRIEVAL_STATUS_SUCCESS"
		if page.Err != nil {
			status = "URL_RETRIEVAL_STATUS_ERROR"
		}
		metadata = append(metadata, gin.H{"retrievedUrl": page.URL, "urlRetrievalStatus": status})
	}
	return gin.H{"urlMetadata": metadata}
}
