package chromeauth

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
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
				filepath.Join(home, "Library", "Caches", "camoufox", "Camoufox.app", "Contents", "MacOS", "camoufox"),
				filepath.Join(home, "Library", "Caches", "camoufox", "camoufox"),
				filepath.Join(home, "Library", "Application Support", "camoufox", "Camoufox.app", "Contents", "MacOS", "camoufox"),
			)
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
			candidates = append(candidates,
				filepath.Join(root, "camoufox", "camoufox", "Cache", "camoufox.exe"),
				filepath.Join(root, "camoufox", "Cache", "camoufox.exe"),
				filepath.Join(root, "camoufox", "camoufox.exe"),
				filepath.Join(root, "Camoufox", "camoufox.exe"),
				filepath.Join(root, "Programs", "Camoufox", "camoufox.exe"),
			)
		}
	default: // linux & BSD
		if xdgCache := strings.TrimSpace(os.Getenv("XDG_CACHE_HOME")); xdgCache != "" {
			candidates = append(candidates,
				filepath.Join(xdgCache, "camoufox", "camoufox-bin"),
				filepath.Join(xdgCache, "camoufox", "camoufox"),
			)
		}
		if home != "" {
			candidates = append(candidates,
				filepath.Join(home, ".cache", "camoufox", "camoufox-bin"),
				filepath.Join(home, ".cache", "camoufox", "camoufox"),
				filepath.Join(home, ".local", "share", "camoufox", "camoufox-bin"),
				filepath.Join(home, ".local", "share", "camoufox", "camoufox"),
			)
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

// expandCamoufoxCandidate turns a directory or macOS .app bundle into candidate executable paths.
func expandCamoufoxCandidate(raw string) []string {
	info, err := os.Stat(raw)
	if err != nil {
		return []string{raw}
	}
	if !info.IsDir() {
		return []string{raw}
	}
	var out []string
	if strings.HasSuffix(strings.ToLower(raw), ".app") {
		out = append(out, filepath.Join(raw, "Contents", "MacOS", "camoufox"))
		return out
	}
	switch runtime.GOOS {
	case "darwin":
		out = append(out,
			filepath.Join(raw, "Camoufox.app", "Contents", "MacOS", "camoufox"),
			filepath.Join(raw, "Contents", "MacOS", "camoufox"),
			filepath.Join(raw, "camoufox"),
		)
	case "windows":
		out = append(out, filepath.Join(raw, "camoufox.exe"))
	default:
		out = append(out,
			filepath.Join(raw, "camoufox-bin"),
			filepath.Join(raw, "camoufox"),
		)
	}
	return out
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
		// Accept executables explicitly named camoufox/camoufox-bin/camoufox.exe even if packaged without standard application.ini layout.
		base := strings.ToLower(filepath.Base(absPath))
		if base == "camoufox" || base == "camoufox-bin" || base == "camoufox.exe" {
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
