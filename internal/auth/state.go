package auth

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/Mag1cFall/Gemini-Web2API/internal/gemini"
)

// StateCookie represents a cookie in Playwright storage-state format.
type StateCookie struct {
	Name     string  `json:"name"`
	Value    string  `json:"value"`
	Domain   string  `json:"domain"`
	Path     string  `json:"path"`
	Expires  float64 `json:"expires"`
	HTTPOnly bool    `json:"httpOnly"`
	Secure   bool    `json:"secure"`
	SameSite string  `json:"sameSite,omitempty"`
}

// ImportSource records the browser origin of an auth state.
type ImportSource struct {
	Browser string `json:"browser,omitempty"`
	Profile string `json:"profile,omitempty"`
}

// OAuthMaterial holds token renewal material so the browser does not need to be read again.
type OAuthMaterial struct {
	GaiaID            string `json:"gaiaId"`
	RefreshToken      string `json:"refreshToken"`
	WrappedBindingKey []byte `json:"wrappedBindingKey,omitempty"`
}

// BoundSession holds Google DBSC session parameters registered via OAuthMultilogin.
type BoundSession struct {
	ID          string   `json:"id"`
	RefreshURL  string   `json:"refreshUrl"`
	Credentials []string `json:"credentials"`
}

// Metadata holds the fixed identity and settings for an account.
type Metadata struct {
	ID             string         `json:"id"`
	Email          string         `json:"email,omitempty"`
	Proxy          string         `json:"proxy,omitempty"`
	Source         ImportSource   `json:"source,omitempty"`
	Language       string         `json:"language,omitempty"`
	AuthUser       int            `json:"authUser,omitempty"`
	OAuth          *OAuthMaterial `json:"oauth,omitempty"`
	BoundSession   *BoundSession  `json:"boundSession,omitempty"`
	PairingRenewal string         `json:"pairingRenewal,omitempty"`
	Disabled       bool           `json:"disabled,omitempty"`
}

// StorageState is a Playwright-compatible auth state file.
type StorageState struct {
	Cookies  []StateCookie     `json:"cookies"`
	Origins  []json.RawMessage `json:"origins"`
	Metadata Metadata          `json:"geminiWeb2api"`
}

// LoadedAccount is the account configuration loaded at service startup.
type LoadedAccount struct {
	ID           string
	ProxyURL     string
	Source       gemini.AccountSource
	OAuth        *OAuthMaterial
	BoundSession *BoundSession
	// Browser identifies the import source browser (e.g. camoufox, chrome-incognito, cookie-header).
	Browser string
	// Profile is the Chrome profile directory name when imported from Chrome, or empty for cookie-header imports.
	Profile  string
	Disabled bool
	File     *File
}

// File manages an auth state file with atomic write-back.
type File struct {
	path     string
	state    StorageState
	detached bool
	mu       sync.Mutex
}

// LoadFiles loads all auth state files from the given paths.
func LoadFiles(paths []string) ([]LoadedAccount, error) {
	expanded, err := expandPaths(paths)
	if err != nil {
		return nil, err
	}
	accounts := make([]LoadedAccount, 0, len(expanded))
	seen := make(map[string]struct{}, len(expanded))
	for _, path := range expanded {
		file, err := Load(path)
		if err != nil {
			return nil, err
		}
		account := file.Account()
		if _, exists := seen[account.ID]; exists {
			return nil, fmt.Errorf("duplicate account ID %q", account.ID)
		}
		seen[account.ID] = struct{}{}
		accounts = append(accounts, account)
	}
	return accounts, nil
}

func expandPaths(paths []string) ([]string, error) {
	result := make([]string, 0, len(paths))
	for _, path := range paths {
		path = strings.TrimSpace(path)
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("stat auth state path %s: %w", path, err)
		}
		if !info.IsDir() {
			result = append(result, path)
			continue
		}
		statePath := filepath.Join(path, "storage-state.json")
		if stateInfo, stateErr := os.Stat(statePath); stateErr == nil && !stateInfo.IsDir() {
			result = append(result, statePath)
			continue
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return nil, fmt.Errorf("read auth state directory %s: %w", path, err)
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			statePath = filepath.Join(path, entry.Name(), "storage-state.json")
			if stateInfo, stateErr := os.Stat(statePath); stateErr == nil && !stateInfo.IsDir() {
				result = append(result, statePath)
			}
		}
	}
	return result, nil
}

// Load reads an auth state file from disk.
func Load(path string) (*File, error) {
	absPath, err := filepath.Abs(strings.TrimSpace(path))
	if err != nil {
		return nil, fmt.Errorf("resolve auth state path %q: %w", path, err)
	}
	data, err := os.ReadFile(absPath)
	if err != nil {
		return nil, fmt.Errorf("read auth state %s: %w", absPath, err)
	}

	var state StorageState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("parse auth state %s: %w", absPath, err)
	}
	if len(state.Cookies) == 0 {
		return nil, fmt.Errorf("auth state %s has no cookies", absPath)
	}
	if state.Origins == nil {
		state.Origins = []json.RawMessage{}
	}
	if strings.TrimSpace(state.Metadata.ID) == "" {
		state.Metadata.ID = accountIDFromPath(absPath)
	}
	return &File{path: absPath, state: state}, nil
}

func accountIDFromPath(path string) string {
	name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	if strings.EqualFold(name, "storage-state") || strings.EqualFold(name, "state") {
		return filepath.Base(filepath.Dir(path))
	}
	return name
}

// Inherit carries over email, disabled flag, pairing renewal digest, and existing fixed proxy from path if already imported.
func Inherit(path string, metadata Metadata) Metadata {
	if previous, err := Load(path); err == nil {
		metadata.Email = cmp.Or(metadata.Email, previous.state.Metadata.Email)
		metadata.Disabled = previous.state.Metadata.Disabled
		metadata.PairingRenewal = previous.state.Metadata.PairingRenewal
		metadata.Proxy = cmp.Or(metadata.Proxy, previous.state.Metadata.Proxy)
	}
	return metadata
}

// New creates a new auth state File ready to be written to path.
func New(path string, state StorageState) (*File, error) {
	absPath, err := filepath.Abs(strings.TrimSpace(path))
	if err != nil {
		return nil, fmt.Errorf("resolve auth state path %q: %w", path, err)
	}
	if len(state.Cookies) == 0 {
		return nil, fmt.Errorf("auth state has no cookies")
	}
	if strings.TrimSpace(state.Metadata.ID) == "" {
		return nil, fmt.Errorf("auth state is missing account ID")
	}
	if state.Origins == nil {
		state.Origins = []json.RawMessage{}
	}
	return &File{path: absPath, state: state}, nil
}

// Write atomically writes the current state to disk.
func (f *File) Write() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writeLocked()
}

// Account returns the LoadedAccount configuration used by the protocol client.
func (f *File) Account() LoadedAccount {
	f.mu.Lock()
	defer f.mu.Unlock()

	proxyURL := strings.TrimSpace(f.state.Metadata.Proxy)
	source := gemini.AccountSource{
		ID:       f.state.Metadata.ID,
		Cookies:  GeminiCookies(f.state.Cookies),
		Language: f.state.Metadata.Language,
		AuthUser: f.state.Metadata.AuthUser,
		Chrome:   gemini.ChromeVersion(f.state.Metadata.ID),
	}
	source.Save = f.SaveCookies
	return LoadedAccount{
		ID: source.ID, ProxyURL: proxyURL, Source: source,
		OAuth: f.state.Metadata.OAuth, BoundSession: f.state.Metadata.BoundSession,
		Browser: f.state.Metadata.Source.Browser, Profile: f.state.Metadata.Source.Profile,
		Disabled: f.state.Metadata.Disabled, File: f,
	}
}

// Path returns the absolute path of the auth state file.
func (f *File) Path() string {
	return f.path
}

// Metadata returns the fixed identity metadata for the account.
func (f *File) Metadata() Metadata {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state.Metadata
}

// SetDisabled updates the account's disabled flag and writes it back to disk, restoring in-memory state on write failure.
func (f *File) SetDisabled(disabled bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	prev := f.state.Metadata.Disabled
	f.state.Metadata.Disabled = disabled
	if err := f.writeLocked(); err != nil {
		f.state.Metadata.Disabled = prev
		return err
	}
	return nil
}

// SetProxy updates the account's fixed proxy and writes it back to disk; empty assigns from the proxy pool, "direct" connects directly; restores in-memory state on write failure.
func (f *File) SetProxy(proxy string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	prev := f.state.Metadata.Proxy
	f.state.Metadata.Proxy = strings.TrimSpace(proxy)
	if err := f.writeLocked(); err != nil {
		f.state.Metadata.Proxy = prev
		return err
	}
	return nil
}

// SetOAuthAndBound updates OAuth renewal material, DBSC bound session, and source profile, then writes them back.
func (f *File) SetOAuthAndBound(material OAuthMaterial, bound *BoundSession, profile string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state.Metadata.OAuth = &material
	f.state.Metadata.BoundSession = bound
	f.state.Metadata.Source.Profile = profile
	return f.writeLocked()
}

// SetBoundSession updates the DBSC bound session and writes it back.
func (f *File) SetBoundSession(bound *BoundSession) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state.Metadata.BoundSession = bound
	return f.writeLocked()
}

// SetPairingRenewal updates the remote pairing renewal credential digest and writes it back.
func (f *File) SetPairingRenewal(digest string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state.Metadata.PairingRenewal = digest
	return f.writeLocked()
}

// SaveCookies updates the stored cookies and atomically writes the auth state back to disk.
func (f *File) SaveCookies(cookies []gemini.Cookie) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state.Cookies = StateCookies(cookies)
	return f.writeLocked()
}

// Detach prevents this File instance from writing back to disk after deletion or replacement.
func (f *File) Detach() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.detached = true
}

func (f *File) writeLocked() error {
	if f.detached {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
		return fmt.Errorf("create auth state directory: %w", err)
	}
	data, err := json.MarshalIndent(f.state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode auth state: %w", err)
	}
	data = append(data, '\n')
	temp, err := os.CreateTemp(filepath.Dir(f.path), ".auth-state-*.json")
	if err != nil {
		return fmt.Errorf("create temp auth state file: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := temp.Chmod(0o600); err != nil {
		temp.Close()
		return fmt.Errorf("chmod auth state file: %w", err)
	}
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return fmt.Errorf("write auth state: %w", err)
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return fmt.Errorf("sync auth state: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close auth state: %w", err)
	}
	if err := replaceFile(tempPath, f.path); err != nil {
		return fmt.Errorf("replace auth state %s: %w", f.path, err)
	}
	return nil
}

// GeminiCookies converts auth state cookies into protocol client cookies.
func GeminiCookies(cookies []StateCookie) []gemini.Cookie {
	result := make([]gemini.Cookie, 0, len(cookies))
	for _, cookie := range cookies {
		result = append(result, gemini.Cookie{
			Name: cookie.Name, Value: cookie.Value, Domain: cookie.Domain, Path: cookie.Path,
			Expires: int64(cookie.Expires), HTTPOnly: cookie.HTTPOnly, Secure: cookie.Secure, SameSite: cookie.SameSite,
		})
	}
	return result
}

// StateCookies converts protocol client cookies into auth state cookies.
func StateCookies(cookies []gemini.Cookie) []StateCookie {
	result := make([]StateCookie, 0, len(cookies))
	for _, cookie := range cookies {
		result = append(result, StateCookie{
			Name: cookie.Name, Value: cookie.Value, Domain: cookie.Domain, Path: cookie.Path,
			Expires: float64(cookie.Expires), HTTPOnly: cookie.HTTPOnly, Secure: cookie.Secure, SameSite: cookie.SameSite,
		})
	}
	return result
}
