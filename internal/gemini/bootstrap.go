package gemini

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Bootstrap holds the runtime parameters derived from the home page and model catalog.
type Bootstrap struct {
	// SNlM0e is the form XSRF token for signed-in sessions; empty for guest sessions.
	SNlM0e string
	BL     string
	FSID   string
	// Language is the account UI language from TuX5cc on the home page, used for hl and the generate payload language slot.
	Language string
	// Email is the currently signed-in email from oPEP7c on the home page.
	Email string
	// UploadURL, UploadPushID, and UploadClientContext are the attachment upload endpoint and headers from h1eoVe, qKIAYe, and Ylro7b on the home page.
	UploadURL           string
	UploadPushID        string
	UploadClientContext string
	// UploadTermsWindow is the validity duration for upload terms acceptance from experiment flag 45725082 on the home page.
	UploadTermsWindow time.Duration
	// TermsToken is the terms-of-service acceptance token from thykhd on the home page.
	TermsToken string
	// APIKey and ServerToken are the generation session API key and server token from d2zJAe and PI9WOb on the home page.
	APIKey      string
	ServerToken string
	// Telemetry holds the analytics and UI event tokens extracted from the home page HTML for page telemetry.
	Telemetry   TelemetryTokens
	Catalog     ModelCatalog
	AccountTier AccountTier
	Preferences Preferences
}

// TelemetryTokens holds the analytics and UI event parameters extracted from the home page HTML.
type TelemetryTokens struct {
	// ExperimentToken is the Clearcut experiment token from TSDtV on the home page (logSource 2060, 1957).
	ExperimentToken string
	// ProductID is the product identifier from S6lZl on the home page.
	ProductID int64
	// HashedUID is the anonymized account identifier from eVVd6e on the home page (GA4 ep.hashed_uid).
	HashedUID string
	// WizBundleKey is the k= parameter from the home page script URL (logSource 1957).
	WizBundleKey string
	// OGCountry, OGBuild, OGEventID, and OGExpIDs are the OneGoogleBar configuration from the home page (logSource 373).
	OGCountry string
	OGBuild   string
	OGEventID string
	OGExpIDs  []int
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
	tsdtvPattern  = regexp.MustCompile(`"TSDtV":"((?:\\.|[^"\\])+)"`)
	s6lzlPattern  = regexp.MustCompile(`"S6lZl":(\d+)`)
	evvd6ePattern = regexp.MustCompile(`"eVVd6e":"([^"]+)"`)
	wizKeyPattern = regexp.MustCompile(`k=(boq-gemini-web-uiserver\.BardChatUi\.[^/"]+)`)
	ogCfgPattern  = regexp.MustCompile(`"([A-Z]{3})","([^"]+)","(\d+\.\d+)",\d+,null,\d+,\d+,null,null,null,null,"([^"]*)",null,null,null,"([^"]+)"`)
)

// ErrSignedOut indicates that the account session has expired and could not be renewed, requiring re-import.
var ErrSignedOut = errors.New("Gemini Web session expired")

// errBootstrapSignedOut indicates the home page is missing SNlM0e, which is only issued to signed-in sessions.
var errBootstrapSignedOut = errors.New("Gemini Web page shows signed out")

// parseBootstrap extracts all required dynamic parameters from the home page HTML; guest pages do not include SNlM0e.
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
		Telemetry:           parseTelemetryTokens(html),
	}
	if seconds, err := strconv.ParseInt(firstMatch(html, termsPattern), 10, 64); err == nil {
		bootstrap.UploadTermsWindow = time.Duration(seconds) * time.Second
	}
	if bootstrap.BL == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page missing cfb2h; the web page format may have changed")
	}
	if bootstrap.FSID == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page missing FdrFJe; the web page format may have changed")
	}
	if bootstrap.Language == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page missing TuX5cc; the web page format may have changed")
	}
	if bootstrap.APIKey == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page missing d2zJAe; the web page format may have changed")
	}
	if bootstrap.ServerToken == "" {
		return Bootstrap{}, fmt.Errorf("Gemini page missing PI9WOb; the web page format may have changed")
	}
	return bootstrap, nil
}

// jsEscapePattern matches \uXXXX escapes in home page script string literals.
var jsEscapePattern = regexp.MustCompile(`\\u[0-9a-fA-F]{4}`)

// firstMatch returns the first matched home page script string with \uXXXX escapes unescaped, matching what page scripts read.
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

// parseTelemetryTokens extracts Clearcut, OGB, and first-party GA4 telemetry tokens from raw home page HTML, leaving missing fields at zero values.
func parseTelemetryTokens(html string) TelemetryTokens {
	tokens := TelemetryTokens{
		HashedUID:    firstMatch(html, evvd6ePattern),
		WizBundleKey: firstMatch(html, wizKeyPattern),
	}
	if match := tsdtvPattern.FindStringSubmatch(html); len(match) > 1 {
		var decoded string
		if err := json.Unmarshal([]byte(`"`+match[1]+`"`), &decoded); err == nil {
			var envelope struct {
				Token string `json:"token"`
			}
			if err := json.Unmarshal([]byte(decoded), &envelope); err == nil {
				tokens.ExperimentToken = envelope.Token
			}
		}
	}
	if raw := firstMatch(html, s6lzlPattern); raw != "" {
		tokens.ProductID, _ = strconv.ParseInt(raw, 10, 64)
	}
	if match := ogCfgPattern.FindStringSubmatch(html); len(match) > 5 {
		tokens.OGCountry = match[1]
		tokens.OGBuild = match[3]
		tokens.OGEventID = match[5]
		if match[4] != "" {
			for _, part := range strings.Split(match[4], ",") {
				if id, err := strconv.Atoi(strings.TrimSpace(part)); err == nil && id > 0 {
					tokens.OGExpIDs = append(tokens.OGExpIDs, id)
				}
			}
		}
	}
	return tokens
}
