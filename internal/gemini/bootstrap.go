package gemini

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// Bootstrap holds runtime parameters extracted from the home page and model catalog.
type Bootstrap struct {
	// SNlM0e is the form token for signed-in sessions; empty for guest sessions.
	SNlM0e string
	BL     string
	FSID   string
	// Language is the account UI language from TuX5cc on the home page, used for hl and the generate payload language slot.
	Language string
	// Email is the currently signed-in email from oPEP7c on the home page.
	Email string
	// UploadURL, UploadPushID, and UploadClientContext are the upload endpoint and request headers from h1eoVe, qKIAYe, and Ylro7b on the home page.
	UploadURL           string
	UploadPushID        string
	UploadClientContext string
	// UploadTermsWindow is the upload terms acceptance validity period from experiment 45725082 on the home page.
	UploadTermsWindow time.Duration
	// TermsToken is the terms-of-service acceptance token from thykhd on the home page.
	TermsToken string
	// APIKey and ServerToken are the generate session API key and server token from d2zJAe and PI9WOb on the home page.
	APIKey      string
	ServerToken string
	Catalog     ModelCatalog
	AccountTier AccountTier
	Preferences Preferences
}

var (
	snlM0ePattern = regexp.MustCompile(`"SNlM0e":"([^"]+)"`)
	blPattern     = regexp.MustCompile(`"cfb2h":"([^"]+)"`)
	fdrFJePattern = regexp.MustCompile(`"FdrFJe":"([^"]+)"`)
	fsidPattern   = regexp.MustCompile(`"f\.sid":"([^"]+)"`)
	localePattern = regexp.MustCompile(`"TuX5cc":"([^"]+)"`)
	emailPattern  = regexp.MustCompile(`"oPEP7c":"([^"]+)"`)
	uploadPattern = regexp.MustCompile(`"h1eoVe":"([^"]+)"`)
	pushIDPattern = regexp.MustCompile(`"qKIAYe":"([^"]+)"`)
	pctxPattern   = regexp.MustCompile(`"Ylro7b":"([^"]+)"`)
	thykhdPattern = regexp.MustCompile(`"thykhd":"([^"]+)"`)
	termsPattern  = regexp.MustCompile(`"45725082\\?":(\d+)`)
	apiKeyPattern = regexp.MustCompile(`"d2zJAe":"([^"]+)"`)
	tokenPattern  = regexp.MustCompile(`"PI9WOb":"([^"]+)"`)
)

// ErrSignedOut indicates that the account session has expired and could not be renewed, requiring re-import.
var ErrSignedOut = errors.New("Gemini Web session has expired")

// errBootstrapSignedOut indicates that the home page lacks SNlM0e, which is only issued to signed-in sessions.
var errBootstrapSignedOut = errors.New("Gemini page shows signed out")

// parseBootstrap extracts all required dynamic parameters from the home page; guest home pages do not have SNlM0e.
func parseBootstrap(html string) (Bootstrap, error) {
	bootstrap := Bootstrap{
		SNlM0e:   firstMatch(html, snlM0ePattern),
		BL:       firstMatch(html, blPattern),
		FSID:     firstMatch(html, fdrFJePattern, fsidPattern),
		Language: firstMatch(html, localePattern),
		Email:    firstMatch(html, emailPattern),

		UploadURL:           firstMatch(html, uploadPattern),
		UploadPushID:        firstMatch(html, pushIDPattern),
		UploadClientContext: firstMatch(html, pctxPattern),
		TermsToken:          firstMatch(html, thykhdPattern),
		APIKey:              firstMatch(html, apiKeyPattern),
		ServerToken:         firstMatch(html, tokenPattern),
	}
	if seconds, err := strconv.ParseInt(firstMatch(html, termsPattern), 10, 64); err == nil {
		bootstrap.UploadTermsWindow = time.Duration(seconds) * time.Second
	}
	if bootstrap.BL == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page is missing cfb2h; the official page may have changed")
	}
	if bootstrap.FSID == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page is missing FdrFJe; the official page may have changed")
	}
	if bootstrap.Language == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page is missing TuX5cc; the official page may have changed")
	}
	if bootstrap.APIKey == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page is missing d2zJAe; the official page may have changed")
	}
	if bootstrap.ServerToken == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page is missing PI9WOb; the official page may have changed")
	}
	return bootstrap, nil
}

// jsEscapePattern matches \uXXXX escapes in home page script string literals.
var jsEscapePattern = regexp.MustCompile(`\\u[0-9a-fA-F]{4}`)

// firstMatch returns the first matching script string from the home page, unescaping \uXXXX to match the value read by page scripts.
func firstMatch(value string, patterns ...*regexp.Regexp) string {
	for _, pattern := range patterns {
		matches := pattern.FindStringSubmatch(value)
		if len(matches) > 1 {
			return jsEscapePattern.ReplaceAllStringFunc(matches[1], func(escape string) string {
				code, _ := strconv.ParseUint(escape[2:], 16, 16)
				return string(rune(code))
			})
		}
	}
	return ""
}
