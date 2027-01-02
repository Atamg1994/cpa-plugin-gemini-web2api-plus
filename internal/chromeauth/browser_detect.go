package chromeauth

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
)

const (
	// BrowserEngineAuto prefers local Camoufox for hardware/fingerprint isolation and falls back to Chrome.
	BrowserEngineAuto = "auto"
	// BrowserEngineCamoufox forces local Camoufox (never downloads; fails if Camoufox is not installed).
	BrowserEngineCamoufox = "camoufox"
	// BrowserEngineChrome forces local Chrome / Edge / Brave isolated profile window.
	BrowserEngineChrome = "chrome"

	// BrowserSourceCamoufox marks accounts authenticated inside an isolated Camoufox fingerprint environment.
	BrowserSourceCamoufox = "camoufox"
	// BrowserSourceChromeIncognito marks accounts authenticated inside a local Chrome temporary profile window.
	BrowserSourceChromeIncognito = "chrome-incognito"

	IsolationLevelCamoufox = "camoufox-fingerprint"
	IsolationLevelChrome   = "chrome-profile-only"
	IsolationLevelNone     = "none"
)

// BrowserDetectionOptions controls local browser discovery without downloading any external binary.
type BrowserDetectionOptions struct {
	Preferred    string
	CamoufoxPath string
	ChromePath   string
	DataDir      string
}

// BrowserStatus reports detected local browser engines and the effective selection.
type BrowserStatus struct {
	Preferred         string `json:"preferred"`
	SelectedEngine    string `json:"selected_engine"`
	SelectedBinary    string `json:"selected_binary,omitempty"`
	CamoufoxAvailable bool   `json:"camoufox_available"`
	CamoufoxBinary    string `json:"camoufox_binary,omitempty"`
	CamoufoxVersion   string `json:"camoufox_version,omitempty"`
	ChromeAvailable   bool   `json:"chrome_available"`
	ChromeBinary      string `json:"chrome_binary,omitempty"`
	IsolationLevel    string `json:"isolation_level"`
	FallbackReason    string `json:"fallback_reason,omitempty"`
}

var camoufoxMajorPattern = regexp.MustCompile(`^(\d+)`)

// NormalizeBrowserPreference normalizes user/config browser engine preference into auto, camoufox, or chrome.
func NormalizeBrowserPreference(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case BrowserEngineCamoufox:
		return BrowserEngineCamoufox
	case BrowserEngineChrome, "chromium", "edge", "brave":
		return BrowserEngineChrome
	default:
		return BrowserEngineAuto
	}
}

// DetectBrowserStatus inspects local Camoufox and Chrome installations (strictly read-only, never downloads)
// and resolves the active browser engine according to opts.Preferred.
func DetectBrowserStatus(opts BrowserDetectionOptions) BrowserStatus {
	pref := NormalizeBrowserPreference(opts.Preferred)
	camouBin, camouVer := FindLocalCamoufoxBinary(opts.CamoufoxPath, opts.DataDir)
	chromeBin := FindLocalChromeBinaryWithOverride(opts.ChromePath)

	status := BrowserStatus{
		Preferred:         pref,
		CamoufoxAvailable: camouBin != "",
		CamoufoxBinary:    camouBin,
		CamoufoxVersion:   camouVer,
		ChromeAvailable:   chromeBin != "",
		ChromeBinary:      chromeBin,
		IsolationLevel:    IsolationLevelNone,
	}

	switch pref {
	case BrowserEngineCamoufox:
		if camouBin != "" {
			status.SelectedEngine = BrowserEngineCamoufox
			status.SelectedBinary = camouBin
			status.IsolationLevel = IsolationLevelCamoufox
		} else {
			status.FallbackReason = "Camoufox-only mode selected, but no local Camoufox installation was found (plugin never auto-downloads; install Camoufox manually or switch back to auto/chrome)"
		}
	case BrowserEngineChrome:
		if chromeBin != "" {
			status.SelectedEngine = BrowserEngineChrome
			status.SelectedBinary = chromeBin
			status.IsolationLevel = IsolationLevelChrome
			status.FallbackReason = "Configured to prefer local Chrome isolated window"
		} else {
			status.FallbackReason = "Chrome mode selected, but Chrome / Edge / Brave was not detected locally"
		}
	default: // auto
		if camouBin != "" {
			status.SelectedEngine = BrowserEngineCamoufox
			status.SelectedBinary = camouBin
			status.IsolationLevel = IsolationLevelCamoufox
		} else if chromeBin != "" {
			status.SelectedEngine = BrowserEngineChrome
			status.SelectedBinary = chromeBin
			status.IsolationLevel = IsolationLevelChrome
			status.FallbackReason = "Local Camoufox not detected; automatically falling back to Chrome isolated window (install Camoufox manually for hardware fingerprint isolation)"
		} else {
			status.FallbackReason = "Neither Camoufox nor Chrome / Edge / Brave was detected locally"
		}
	}
	return status
}

// FindLocalCamoufoxBinary discovers a locally installed Camoufox executable without ever downloading it.
// Optional customPath (configured binary or app bundle) and dataDir (plugin data directory) are searched first.
func FindLocalCamoufoxBinary(customPath string, dataDir string) (string, string) {
	seen := make(map[string]struct{})
	tryCandidate := func(raw string) (string, string, bool) {
		raw = expandHomePath(strings.TrimSpace(raw))
		if raw == "" {
			return "", "", false
		}
		for _, resolved := range expandCamoufoxCandidate(raw) {
			if _, ok := seen[resolved]; ok {
				continue
			}
			seen[resolved] = struct{}{}
			if bin, ver, ok := validateLocalCamoufox(resolved); ok {
				return bin, ver, true
			}
		}
		return "", "", false
	}

	// 1. Explicit config path
	if bin, ver, ok := tryCandidate(customPath); ok {
		return bin, ver
	}

	// 2. Environment variables
	for _, envKey := range []string{"GEMINI_CAMOUFOX_PATH", "CAMOUFOX_PATH"} {
		if bin, ver, ok := tryCandidate(os.Getenv(envKey)); ok {
			return bin, ver
		}
	}

	relName := camoufoxPlatformRelPath()
	home, _ := os.UserHomeDir()
	var candidates []string

	// 3. Plugin dataDir & sibling runtime folders
	if cleanDataDir := expandHomePath(strings.TrimSpace(dataDir)); cleanDataDir != "" {
		candidates = append(candidates,
			filepath.Join(cleanDataDir, "runtime", "camoufox", relName),
			filepath.Join(cleanDataDir, "camoufox", relName),
		)
	}
	candidates = append(candidates, filepath.Join("runtime", "camoufox", relName))
	if exePath, err := os.Executable(); err == nil && exePath != "" {
		exeDir := filepath.Dir(exePath)
		candidates = append(candidates,
			filepath.Join(exeDir, "runtime", "camoufox", relName),
			filepath.Join(exeDir, "camoufox", relName),
		)
	}
	if home != "" {
		candidates = append(candidates,
			filepath.Join(home, "runtime", "camoufox", relName),
			filepath.Join(home, ".gemini-web2api", "runtime", "camoufox", relName),
			filepath.Join(home, ".aistudio2api", "runtime", "camoufox", relName),
			filepath.Join(home, ".cli-proxy-api", "runtime", "camoufox", relName),
		)
	}

	// 4. Platform-standard installation & Python/Node Camoufox cache locations
	switch runtime.GOOS {
	case "darwin":
		candidates = append(candidates,
			"/Applications/Camoufox.app/Contents/MacOS/camoufox",
		)
		if home != "" {
			candidates = append(candidates,
				filepath.Join(home, "Applications", "Camoufox.app", "Contents", "MacOS", "camoufox"),
			)
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(home, "Library", "Caches", "camoufox"))...)
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(home, "Library", "Application Support", "camoufox"))...)
		}
	case "windows":
		for _, root := range []string{
			os.Getenv("LOCALAPPDATA"),
			os.Getenv("APPDATA"),
			os.Getenv("ProgramFiles"),
			os.Getenv("ProgramFiles(x86)"),
		} {
			root = strings.TrimSpace(root)
			if root == "" {
				continue
			}
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(root, "camoufox", "camoufox", "Cache"))...)
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(root, "camoufox", "Cache"))...)
			candidates = append(candidates,
				filepath.Join(root, "camoufox", "camoufox.exe"),
				filepath.Join(root, "Camoufox", "camoufox.exe"),
				filepath.Join(root, "Programs", "Camoufox", "camoufox.exe"),
			)
		}
		if home != "" {
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(home, ".cache", "camoufox"))...)
			candidates = append(candidates, filepath.Join(home, "scoop", "apps", "camoufox", "current", "camoufox.exe"))
			if matches, err := filepath.Glob(filepath.Join(home, ".local", "share", "*", "runtime", "camoufox")); err == nil {
				for _, m := range matches {
					candidates = append(candidates, filepath.Join(m, "camoufox.exe"))
				}
			}
		}
	default: // linux & BSD
		if xdgCache := strings.TrimSpace(os.Getenv("XDG_CACHE_HOME")); xdgCache != "" {
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(xdgCache, "camoufox"))...)
		}
		if home != "" {
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(home, ".cache", "camoufox"))...)
			candidates = append(candidates, camoufoxCacheCandidates(filepath.Join(home, ".local", "share", "camoufox"))...)
			if matches, err := filepath.Glob(filepath.Join(home, ".local", "share", "*", "runtime", "camoufox")); err == nil {
				for _, m := range matches {
					candidates = append(candidates, expandCamoufoxDirBinaries(m)...)
				}
			}
		}
		candidates = append(candidates,
			"/opt/camoufox/camoufox-bin",
			"/opt/camoufox/camoufox",
			"/usr/local/bin/camoufox",
			"/usr/bin/camoufox",
		)
	}

	for _, c := range candidates {
		if bin, ver, ok := tryCandidate(c); ok {
			return bin, ver
		}
	}

	// 5. PATH lookup
	for _, binName := range []string{"camoufox", "camoufox-bin"} {
		if found, err := exec.LookPath(binName); err == nil && found != "" {
			if bin, ver, ok := tryCandidate(found); ok {
				return bin, ver
			}
		}
	}

	return "", ""
}

func camoufoxPlatformRelPath() string {
	switch runtime.GOOS {
	case "windows":
		return "camoufox.exe"
	case "darwin":
		return filepath.Join("Camoufox.app", "Contents", "MacOS", "camoufox")
	default:
		return "camoufox-bin"
	}
}

func expandHomePath(p string) string {
	if p == "" {
		return ""
	}
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

// camoufoxCacheDirs returns versioned Camoufox 0.5+ cache directories (active_version from config.json
// followed by browsers/<channel>/<version> directories sorted newest-first) plus the cache root itself.
func camoufoxCacheDirs(cacheDir string) []string {
	if cacheDir == "" {
		return nil
	}
	var dirs []string
	if rawCfg, err := os.ReadFile(filepath.Join(cacheDir, "config.json")); err == nil {
		var cfg struct {
			ActiveVersion string `json:"active_version"`
		}
		if json.Unmarshal(rawCfg, &cfg) == nil {
			rel := strings.TrimSpace(cfg.ActiveVersion)
			if rel != "" && !filepath.IsAbs(rel) {
				cleaned := filepath.Clean(filepath.FromSlash(rel))
				if cleaned != "." && cleaned != ".." && !strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
					dirs = append(dirs, filepath.Join(cacheDir, cleaned))
				}
			}
		}
	}
	if matches, err := filepath.Glob(filepath.Join(cacheDir, "browsers", "*", "*")); err == nil && len(matches) > 0 {
		slices.SortFunc(matches, func(a, b string) int {
			return strings.Compare(b, a)
		})
		for _, m := range matches {
			if info, statErr := os.Stat(m); statErr == nil && info.IsDir() {
				dirs = append(dirs, m)
			}
		}
	}
	dirs = append(dirs, cacheDir)
	return dirs
}

func camoufoxCacheCandidates(cacheDir string) []string {
	var out []string
	for _, dir := range camoufoxCacheDirs(cacheDir) {
		out = append(out, expandCamoufoxDirBinaries(dir)...)
	}
	return out
}

func expandCamoufoxDirBinaries(dir string) []string {
	switch runtime.GOOS {
	case "darwin":
		return []string{
			filepath.Join(dir, "Camoufox.app", "Contents", "MacOS", "camoufox"),
			filepath.Join(dir, "Contents", "MacOS", "camoufox"),
			filepath.Join(dir, "camoufox"),
		}
	case "windows":
		return []string{filepath.Join(dir, "camoufox.exe")}
	default:
		return []string{
			filepath.Join(dir, "camoufox-bin"),
			filepath.Join(dir, "camoufox"),
		}
	}
}

// expandCamoufoxCandidate turns a directory, Camoufox cache root, or macOS .app bundle into candidate executable paths.
func expandCamoufoxCandidate(raw string) []string {
	info, err := os.Stat(raw)
	if err != nil {
		return []string{raw}
	}
	if !info.IsDir() {
		return []string{raw}
	}
	if strings.HasSuffix(strings.ToLower(raw), ".app") {
		return []string{filepath.Join(raw, "Contents", "MacOS", "camoufox")}
	}
	return camoufoxCacheCandidates(raw)
}

func hasFirefoxEngineFiles(dir string) bool {
	if dir == "" {
		return false
	}
	for _, marker := range []string{"omni.ja", "xul.dll", "libxul.so", "XUL", "platform.ini"} {
		if info, err := os.Stat(filepath.Join(dir, marker)); err == nil && !info.IsDir() {
			return true
		}
	}
	return false
}

func validateLocalCamoufox(candidate string) (string, string, bool) {
	absPath, err := filepath.Abs(candidate)
	if err != nil {
		return "", "", false
	}
	info, err := os.Stat(absPath)
	if err != nil || info.IsDir() {
		return "", "", false
	}
	if runtime.GOOS != "windows" && info.Mode()&0o111 == 0 {
		return "", "", false
	}

	resolved := absPath
	if target, err := filepath.EvalSymlinks(absPath); err == nil && target != "" {
		resolved = target
	}

	version, isCamoufox := inspectCamoufoxMetadata(absPath)
	if !isCamoufox && resolved != absPath {
		if v, ok := inspectCamoufoxMetadata(resolved); ok {
			version = v
			isCamoufox = true
		}
	}
	if !isCamoufox {
		// Reject Python CLI wrappers (pip/uv/pipx `camoufox`) by requiring Firefox/Gecko engine files
		// alongside the executable when standard Camoufox metadata files are absent.
		base := strings.ToLower(filepath.Base(resolved))
		dir := filepath.Dir(resolved)
		if (base == "camoufox" || base == "camoufox-bin" || base == "camoufox.exe") &&
			(hasFirefoxEngineFiles(dir) || hasFirefoxEngineFiles(filepath.Join(filepath.Dir(dir), "Resources"))) {
			isCamoufox = true
		}
	}
	if !isCamoufox {
		return "", "", false
	}
	return absPath, version, true
}

func inspectCamoufoxMetadata(execPath string) (version string, isCamoufox bool) {
	dir := filepath.Dir(execPath)
	parent := filepath.Dir(dir)
	resourceDirs := []string{
		dir,
		filepath.Join(parent, "Resources"),
	}

	hasCamoufoxMarkers := false
	for _, rdir := range resourceDirs {
		if _, err := os.Stat(filepath.Join(rdir, "camoufox.cfg")); err == nil {
			hasCamoufoxMarkers = true
		}
		if _, err := os.Stat(filepath.Join(rdir, "properties.json")); err == nil {
			hasCamoufoxMarkers = true
		}
		raw, err := os.ReadFile(filepath.Join(rdir, "application.ini"))
		if err != nil {
			continue
		}
		var vendor, name, ver string
		for _, line := range strings.Split(string(raw), "\n") {
			line = strings.TrimSpace(line)
			switch {
			case strings.HasPrefix(line, "Version="):
				ver = strings.TrimSpace(strings.TrimPrefix(line, "Version="))
			case strings.HasPrefix(line, "Vendor="):
				vendor = strings.TrimSpace(strings.TrimPrefix(line, "Vendor="))
			case strings.HasPrefix(line, "Name="):
				name = strings.TrimSpace(strings.TrimPrefix(line, "Name="))
			}
		}
		if ver != "" && version == "" {
			version = ver
		}
		if strings.EqualFold(vendor, "camoufox") || strings.EqualFold(name, "camoufox") {
			return version, true
		}
	}
	return version, hasCamoufoxMarkers
}

// parseCamoufoxFirefoxMajor extracts the Firefox major version (e.g. "152.0.4-beta.29" -> 152).
func parseCamoufoxFirefoxMajor(version string) int {
	if m := camoufoxMajorPattern.FindStringSubmatch(strings.TrimSpace(version)); len(m) > 1 {
		if major, err := strconv.Atoi(m[1]); err == nil && major >= 100 && major <= 300 {
			return major
		}
	}
	return 152
}

// FindLocalChromeBinaryWithOverride locates Chrome / Chromium / Edge / Brave with an optional configured override.
func FindLocalChromeBinaryWithOverride(customPath string) string {
	tryPath := func(raw string) string {
		raw = expandHomePath(strings.TrimSpace(raw))
		if raw == "" {
			return ""
		}
		info, err := os.Stat(raw)
		if err != nil {
			return ""
		}
		if !info.IsDir() {
			return raw
		}
		if runtime.GOOS == "darwin" && strings.HasSuffix(strings.ToLower(raw), ".app") {
			appBase := strings.TrimSuffix(filepath.Base(raw), filepath.Ext(raw))
			candidate := filepath.Join(raw, "Contents", "MacOS", appBase)
			if ci, err := os.Stat(candidate); err == nil && !ci.IsDir() {
				return candidate
			}
		}
		return ""
	}
	if p := tryPath(customPath); p != "" {
		return p
	}
	return FindLocalChromeBinary()
}
