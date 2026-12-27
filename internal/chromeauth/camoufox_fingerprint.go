package chromeauth

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	// CamoufoxFingerprintFileName is stored inside each account directory alongside storage-state.json
	// so every account gets a unique, hardware-consistent, longitudinally stable Camoufox environment.
	CamoufoxFingerprintFileName = "camoufox-fingerprint.json"
	camoufoxFingerprintSchema   = 1
)

// SavedCamoufoxFingerprint persists an account's isolated Camoufox browser identity.
type SavedCamoufoxFingerprint struct {
	SchemaVersion int            `json:"schema_version"`
	FirefoxMajor  int            `json:"firefox_major"`
	Locale        string         `json:"locale"`
	Timezone      string         `json:"timezone"`
	ColorScheme   string         `json:"color_scheme"`
	Config        map[string]any `json:"config"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
}

var (
	camoufoxFPFileMu     sync.Mutex
	firefoxMajorUARegexp = regexp.MustCompile(`\b1\d{2}\.0\b`)
)

type weightedChoice[T any] struct {
	value  T
	weight float64
}

func drawWeighted[T any](items []weightedChoice[T]) T {
	total := 0.0
	for _, it := range items {
		total += it.weight
	}
	point := mathrand.Float64() * total
	for _, it := range items {
		if point < it.weight {
			return it.value
		}
		point -= it.weight
	}
	return items[len(items)-1].value
}

type displaySpec struct {
	width  int
	height int
	scales []weightedChoice[float64]
}

type gpuSpec struct {
	vendor   string
	renderer string
}

type hardwareProfileTier struct {
	laptop      bool
	touchShare  float64
	threads     []weightedChoice[int]
	displays    []weightedChoice[displaySpec]
	gpus        []weightedChoice[gpuSpec]
	mediaCounts []weightedChoice[[3]int]
}

var windowsHardwareTiers = []weightedChoice[hardwareProfileTier]{
	{
		weight: 0.38,
		value: hardwareProfileTier{
			laptop:     true,
			touchShare: 0.28,
			threads:    []weightedChoice[int]{{4, 0.25}, {8, 0.35}, {12, 0.25}, {16, 0.15}},
			displays: []weightedChoice[displaySpec]{
				{displaySpec{1920, 1080, []weightedChoice[float64]{{1, 0.35}, {1.25, 0.45}, {1.5, 0.20}}}, 0.72},
				{displaySpec{1920, 1200, []weightedChoice[float64]{{1, 0.25}, {1.25, 0.40}, {1.5, 0.35}}}, 0.16},
				{displaySpec{1366, 768, []weightedChoice[float64]{{1, 1}}}, 0.12},
			},
			gpus: []weightedChoice[gpuSpec]{
				{gpuSpec{"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) UHD Graphics Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.44},
				{gpuSpec{"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.34},
				{gpuSpec{"Google Inc. (AMD)", "ANGLE (AMD, AMD Radeon(TM) Graphics Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.22},
			},
			mediaCounts: []weightedChoice[[3]int]{
				{[3]int{1, 1, 1}, 0.52},
				{[3]int{1, 1, 2}, 0.28},
				{[3]int{2, 1, 2}, 0.12},
				{[3]int{1, 0, 1}, 0.08},
			},
		},
	},
	{
		weight: 0.32,
		value: hardwareProfileTier{
			laptop:     false,
			touchShare: 0,
			threads:    []weightedChoice[int]{{6, 0.12}, {8, 0.28}, {12, 0.34}, {16, 0.26}},
			displays: []weightedChoice[displaySpec]{
				{displaySpec{1920, 1080, []weightedChoice[float64]{{1, 0.75}, {1.25, 0.25}}}, 0.65},
				{displaySpec{2560, 1440, []weightedChoice[float64]{{1, 0.60}, {1.25, 0.40}}}, 0.23},
				{displaySpec{1600, 900, []weightedChoice[float64]{{1, 1}}}, 0.12},
			},
			gpus: []weightedChoice[gpuSpec]{
				{gpuSpec{"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.36},
				{gpuSpec{"Google Inc. (NVIDIA)", "ANGLE (NVIDIA, NVIDIA GeForce GTX 1660 SUPER Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.26},
				{gpuSpec{"Google Inc. (NVIDIA)", "ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.22},
				{gpuSpec{"Google Inc. (AMD)", "ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.16},
			},
			mediaCounts: []weightedChoice[[3]int]{
				{[3]int{1, 0, 1}, 0.28},
				{[3]int{1, 0, 2}, 0.24},
				{[3]int{1, 1, 1}, 0.26},
				{[3]int{1, 1, 2}, 0.22},
			},
		},
	},
	{
		weight: 0.18,
		value: hardwareProfileTier{
			laptop:     false,
			touchShare: 0,
			threads:    []weightedChoice[int]{{12, 0.18}, {16, 0.34}, {20, 0.18}, {24, 0.30}},
			displays: []weightedChoice[displaySpec]{
				{displaySpec{2560, 1440, []weightedChoice[float64]{{1, 0.65}, {1.25, 0.35}}}, 0.45},
				{displaySpec{1920, 1080, []weightedChoice[float64]{{1, 0.85}, {1.25, 0.15}}}, 0.35},
				{displaySpec{3440, 1440, []weightedChoice[float64]{{1, 1}}}, 0.12},
				{displaySpec{3840, 2160, []weightedChoice[float64]{{1.5, 0.65}, {1.25, 0.35}}}, 0.08},
			},
			gpus: []weightedChoice[gpuSpec]{
				{gpuSpec{"Google Inc. (NVIDIA)", "ANGLE (NVIDIA, NVIDIA GeForce RTX 4070 Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.40},
				{gpuSpec{"Google Inc. (NVIDIA)", "ANGLE (NVIDIA, NVIDIA GeForce RTX 3080 Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.32},
				{gpuSpec{"Google Inc. (AMD)", "ANGLE (AMD, AMD Radeon RX 7800 XT Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.28},
			},
			mediaCounts: []weightedChoice[[3]int]{
				{[3]int{1, 0, 2}, 0.32},
				{[3]int{1, 1, 2}, 0.30},
				{[3]int{2, 1, 2}, 0.20},
				{[3]int{1, 0, 3}, 0.18},
			},
		},
	},
	{
		weight: 0.12,
		value: hardwareProfileTier{
			laptop:     true,
			touchShare: 0.35,
			threads:    []weightedChoice[int]{{8, 0.30}, {12, 0.40}, {16, 0.30}},
			displays: []weightedChoice[displaySpec]{
				{displaySpec{2560, 1440, []weightedChoice[float64]{{1.25, 0.45}, {1.5, 0.55}}}, 0.45},
				{displaySpec{1920, 1200, []weightedChoice[float64]{{1.25, 0.50}, {1.5, 0.50}}}, 0.35},
				{displaySpec{3840, 2160, []weightedChoice[float64]{{1.5, 0.50}, {2, 0.50}}}, 0.20},
			},
			gpus: []weightedChoice[gpuSpec]{
				{gpuSpec{"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.55},
				{gpuSpec{"Google Inc. (Intel)", "ANGLE (Intel, Intel(R) Arc(TM) Graphics Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.25},
				{gpuSpec{"Google Inc. (AMD)", "ANGLE (AMD, AMD Radeon 780M Graphics Direct3D11 vs_5_0 ps_5_0), or similar"}, 0.20},
			},
			mediaCounts: []weightedChoice[[3]int]{
				{[3]int{1, 1, 1}, 0.55},
				{[3]int{1, 1, 2}, 0.30},
				{[3]int{2, 1, 2}, 0.15},
			},
		},
	},
}

var windowsEssentialFonts = []string{
	"Arial",
	"Calibri",
	"Cambria",
	"Cambria Math",
	"Candara",
	"Comic Sans MS",
	"Consolas",
	"Constantia",
	"Corbel",
	"Courier New",
	"Ebrima",
	"Franklin Gothic Medium",
	"Gabriola",
	"Gadugi",
	"Georgia",
	"Impact",
	"Ink Free",
	"Javanese Text",
	"Leelawadee UI",
	"Lucida Console",
	"Lucida Sans Unicode",
	"Malgun Gothic",
	"Microsoft Himalaya",
	"Microsoft JhengHei",
	"Microsoft New Tai Lue",
	"Microsoft PhagsPa",
	"Microsoft Sans Serif",
	"Microsoft Tai Le",
	"Microsoft YaHei",
	"Microsoft Yi Baiti",
	"MingLiU-ExtB",
	"Mongolian Baiti",
	"MS Gothic",
	"MV Boli",
	"Myanmar Text",
	"Nirmala UI",
	"Palatino Linotype",
	"Segoe MDL2 Assets",
	"Segoe Print",
	"Segoe Script",
	"Segoe UI",
	"Segoe UI Emoji",
	"Segoe UI Historic",
	"Segoe UI Symbol",
	"Segoe UI Variable",
	"SimSun",
	"Sitka Text",
	"Sylfaen",
	"Symbol",
	"Tahoma",
	"Times New Roman",
	"Trebuchet MS",
	"Verdana",
	"Webdings",
	"Wingdings",
	"Yu Gothic",
}

var windowsOptionalFontPacks = []struct {
	share float64
	fonts []string
}{
	{0.65, []string{"Bahnschrift", "Cascadia Code", "Cascadia Mono", "Segoe Fluent Icons"}},
	{0.45, []string{"Aptos", "Aptos Display", "Aptos Narrow", "Aptos Serif", "Book Antiqua", "Century Gothic"}},
	{0.35, []string{"Garamond", "Bookman Old Style", "Century", "Gill Sans MT", "Lucida Bright"}},
	{0.30, []string{"Meiryo", "MS PGothic", "SimHei", "KaiTi", "FangSong"}},
	{0.25, []string{"DejaVu Sans", "Liberation Sans", "Noto Sans", "Roboto"}},
}

func cryptoRandomUint32() uint32 {
	var b [4]byte
	_, _ = rand.Read(b[:])
	v := binary.LittleEndian.Uint32(b[:])
	if v == 0 {
		return 1
	}
	return v
}

func normalizeFingerprintLocale(locale string) string {
	locale = strings.TrimSpace(strings.ReplaceAll(locale, "_", "-"))
	if locale == "" {
		return "en-US"
	}
	lang, region, ok := strings.Cut(locale, "-")
	lang = strings.ToLower(strings.TrimSpace(lang))
	if lang == "" {
		return "en-US"
	}
	if !ok || strings.TrimSpace(region) == "" {
		if lang == "zh" {
			return "zh-CN"
		}
		if lang == "en" {
			return "en-US"
		}
		return lang
	}
	return lang + "-" + strings.ToUpper(strings.TrimSpace(region))
}

func normalizeFingerprintTimezone(tz string) string {
	tz = strings.TrimSpace(tz)
	if tz != "" {
		if _, err := time.LoadLocation(tz); err == nil {
			return tz
		}
	}
	if localTZ := strings.TrimSpace(os.Getenv("TZ")); localTZ != "" {
		if _, err := time.LoadLocation(localTZ); err == nil {
			return localTZ
		}
	}
	// Try to match host timezone name if it is a valid IANA zone.
	if name := time.Now().Location().String(); name != "" && name != "Local" {
		if _, err := time.LoadLocation(name); err == nil {
			return name
		}
	}
	return "America/New_York"
}

func windowsVoicesForLocale(locale string) []map[string]any {
	voices := []map[string]any{
		{
			"name":           "Microsoft David - English (United States)",
			"lang":           "en-US",
			"voiceUri":       "urn:moz-tts:sapi:Microsoft David - English (United States)?en-US",
			"isDefault":      false,
			"isLocalService": true,
		},
		{
			"name":           "Microsoft Zira - English (United States)",
			"lang":           "en-US",
			"voiceUri":       "urn:moz-tts:sapi:Microsoft Zira - English (United States)?en-US",
			"isDefault":      false,
			"isLocalService": true,
		},
		{
			"name":           "Microsoft Mark - English (United States)",
			"lang":           "en-US",
			"voiceUri":       "urn:moz-tts:sapi:Microsoft Mark - English (United States)?en-US",
			"isDefault":      false,
			"isLocalService": true,
		},
	}
	lower := strings.ToLower(locale)
	switch {
	case strings.HasPrefix(lower, "zh-"):
		voices = append(voices, map[string]any{
			"name":           "Microsoft Huihui - Chinese (Simplified, PRC)",
			"lang":           "zh-CN",
			"voiceUri":       "urn:moz-tts:sapi:Microsoft Huihui - Chinese (Simplified, PRC)?zh-CN",
			"isDefault":      false,
			"isLocalService": true,
		})
	case strings.HasPrefix(lower, "ja-"):
		voices = append(voices, map[string]any{
			"name":           "Microsoft Haruka - Japanese (Japan)",
			"lang":           "ja-JP",
			"voiceUri":       "urn:moz-tts:sapi:Microsoft Haruka - Japanese (Japan)?ja-JP",
			"isDefault":      false,
			"isLocalService": true,
		})
	}
	return voices
}

// GenerateCamoufoxFingerprint builds a coherent, hardware-realistic, per-account isolated Windows Firefox fingerprint.
func GenerateCamoufoxFingerprint(ffMajor int, locale string, timezone string) SavedCamoufoxFingerprint {
	if ffMajor < 100 || ffMajor > 300 {
		ffMajor = 152
	}
	locale = normalizeFingerprintLocale(locale)
	timezone = normalizeFingerprintTimezone(timezone)
	versionStr := fmt.Sprintf("%d.0", ffMajor)
	ua := fmt.Sprintf("Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:%s) Gecko/20100101 Firefox/%s", versionStr, versionStr)

	tier := drawWeighted(windowsHardwareTiers)
	display := drawWeighted(tier.displays)
	scale := drawWeighted(display.scales)
	threads := drawWeighted(tier.threads)
	gpu := drawWeighted(tier.gpus)
	media := drawWeighted(tier.mediaCounts)

	cssWidth := int(math.Round(float64(display.width) / scale))
	cssHeight := int(math.Round(float64(display.height) / scale))
	availHeight := max(cssHeight-48, 600)
	outerW := cssWidth
	outerH := availHeight
	screenX, screenY := 0, 0
	if mathrand.Float64() < 0.35 {
		outerW = max(1080, int(float64(cssWidth)*0.86))
		outerH = max(680, int(float64(availHeight)*0.88))
		screenX = max(0, (cssWidth-outerW)/2)
		screenY = max(0, (availHeight-outerH)/2)
	}
	innerH := max(outerH-85, 520)

	fonts := slices.Clone(windowsEssentialFonts)
	for _, pack := range windowsOptionalFontPacks {
		if mathrand.Float64() < pack.share {
			fonts = append(fonts, pack.fonts...)
		}
	}

	audioRate := 48000
	if mathrand.Float64() < 0.22 {
		audioRate = 44100
	}
	audioChannels := 2
	if !tier.laptop && mathrand.Float64() < 0.08 {
		audioChannels = 6
	}

	colorScheme := "dark"
	if mathrand.Float64() < 0.45 {
		colorScheme = "light"
	}

	lang, region, hasRegion := strings.Cut(locale, "-")
	localeAll := locale
	if !strings.EqualFold(lang, "en") {
		localeAll = locale + ", en-US, en"
	} else {
		localeAll = "en-US, en"
	}

	cfg := map[string]any{
		"navigator.userAgent":           ua,
		"headers.User-Agent":            ua,
		"navigator.appVersion":          "5.0 (Windows)",
		"navigator.oscpu":               "Windows NT 10.0; Win64; x64",
		"navigator.platform":            "Win32",
		"navigator.hardwareConcurrency": threads,
		"navigator.language":            locale,
		"locale:language":               strings.ToLower(lang),
		"locale:all":                    localeAll,
		"timezone":                      timezone,
		"screen.width":                  cssWidth,
		"screen.height":                 cssHeight,
		"screen.availWidth":             cssWidth,
		"screen.availHeight":            availHeight,
		"screen.colorDepth":             24,
		"screen.pixelDepth":             24,
		"window.devicePixelRatio":       scale,
		"window.outerWidth":             outerW,
		"window.outerHeight":            outerH,
		"window.innerWidth":             outerW,
		"window.innerHeight":            innerH,
		"window.screenX":                screenX,
		"window.screenY":                screenY,
		"webGl:vendor":                  gpu.vendor,
		"webGl:renderer":                gpu.renderer,
		"AudioContext:sampleRate":       audioRate,
		"AudioContext:maxChannelCount":  audioChannels,
		"canvas:seed":                   cryptoRandomUint32(),
		"audio:seed":                    cryptoRandomUint32(),
		"fonts:spacing_seed":            cryptoRandomUint32(),
		"fonts":                         fonts,
		"voices":                        windowsVoicesForLocale(locale),
		"voices:blockIfNotDefined":      true,
		"mediaDevices:enabled":          true,
		"mediaDevices:micros":           media[0],
		"mediaDevices:webcams":          media[1],
		"mediaDevices:speakers":         media[2],
		"showcursor":                    false,
	}
	if hasRegion && region != "" {
		cfg["locale:region"] = strings.ToUpper(region)
	}
	if tier.touchShare > 0 && mathrand.Float64() < tier.touchShare {
		cfg["navigator.maxTouchPoints"] = 5
	}

	now := time.Now().UTC()
	return SavedCamoufoxFingerprint{
		SchemaVersion: camoufoxFingerprintSchema,
		FirefoxMajor:  ffMajor,
		Locale:        locale,
		Timezone:      timezone,
		ColorScheme:   colorScheme,
		Config:        cfg,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
}

// LoadOrCreateCamoufoxFingerprint loads an account's persisted Camoufox fingerprint if present,
// updating only the Firefox major version in User-Agent if the host Camoufox binary upgraded.
// When accountDir is empty or no valid file exists, a brand-new isolated fingerprint is generated.
func LoadOrCreateCamoufoxFingerprint(accountDir string, ffMajor int, locale string, timezone string) (SavedCamoufoxFingerprint, bool, error) {
	if ffMajor < 100 || ffMajor > 300 {
		ffMajor = 152
	}
	accountDir = strings.TrimSpace(accountDir)
	if accountDir == "" {
		return GenerateCamoufoxFingerprint(ffMajor, locale, timezone), false, nil
	}

	fpPath := filepath.Join(accountDir, CamoufoxFingerprintFileName)
	camoufoxFPFileMu.Lock()
	defer camoufoxFPFileMu.Unlock()

	raw, err := os.ReadFile(fpPath)
	if errors.Is(err, os.ErrNotExist) {
		fp := GenerateCamoufoxFingerprint(ffMajor, locale, timezone)
		if writeErr := writeCamoufoxFingerprintAtomicLocked(fpPath, fp); writeErr != nil {
			return SavedCamoufoxFingerprint{}, false, writeErr
		}
		return fp, false, nil
	}
	if err != nil {
		return SavedCamoufoxFingerprint{}, false, fmt.Errorf("read Camoufox fingerprint: %w", err)
	}

	var saved SavedCamoufoxFingerprint
	if err := json.Unmarshal(raw, &saved); err != nil || len(saved.Config) == 0 {
		fp := GenerateCamoufoxFingerprint(ffMajor, locale, timezone)
		if writeErr := writeCamoufoxFingerprintAtomicLocked(fpPath, fp); writeErr != nil {
			return SavedCamoufoxFingerprint{}, false, writeErr
		}
		return fp, false, nil
	}

	changed := false
	if saved.FirefoxMajor != ffMajor {
		versionStr := fmt.Sprintf("%d.0", ffMajor)
		for _, key := range []string{"navigator.userAgent", "headers.User-Agent"} {
			if v, ok := saved.Config[key].(string); ok && v != "" {
				saved.Config[key] = firefoxMajorUARegexp.ReplaceAllString(v, versionStr)
			}
		}
		saved.FirefoxMajor = ffMajor
		changed = true
	}
	if saved.ColorScheme != "dark" && saved.ColorScheme != "light" {
		saved.ColorScheme = "dark"
		changed = true
	}
	if changed {
		saved.UpdatedAt = time.Now().UTC()
		_ = writeCamoufoxFingerprintAtomicLocked(fpPath, saved)
	}
	return saved, true, nil
}

// SaveCamoufoxFingerprint atomically writes fp into accountDir/camoufox-fingerprint.json.
func SaveCamoufoxFingerprint(accountDir string, fp SavedCamoufoxFingerprint) (string, error) {
	accountDir = strings.TrimSpace(accountDir)
	if accountDir == "" {
		return "", nil
	}
	fpPath := filepath.Join(accountDir, CamoufoxFingerprintFileName)
	camoufoxFPFileMu.Lock()
	defer camoufoxFPFileMu.Unlock()
	fp.UpdatedAt = time.Now().UTC()
	if err := writeCamoufoxFingerprintAtomicLocked(fpPath, fp); err != nil {
		return "", err
	}
	return fpPath, nil
}

func writeCamoufoxFingerprintAtomicLocked(fpPath string, fp SavedCamoufoxFingerprint) error {
	if err := os.MkdirAll(filepath.Dir(fpPath), 0o700); err != nil {
		return fmt.Errorf("create Camoufox fingerprint directory: %w", err)
	}
	encoded, err := json.MarshalIndent(fp, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal Camoufox fingerprint: %w", err)
	}
	encoded = append(encoded, '\n')
	tmp, err := os.CreateTemp(filepath.Dir(fpPath), ".camoufox-fp-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary Camoufox fingerprint file: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, fpPath); err != nil {
		// Windows fallback when destination already exists
		_ = os.Remove(fpPath)
		if retryErr := os.Rename(tmpPath, fpPath); retryErr != nil {
			return fmt.Errorf("replace Camoufox fingerprint file: %w", retryErr)
		}
	}
	return nil
}

// FilterCamoufoxConfigForBinary drops keys unsupported by the detected Camoufox binary's properties.json
// so any Camoufox version (135/142/152/158/159+) starts cleanly without rejecting unknown config keys.
func FilterCamoufoxConfigForBinary(execPath string, cfg map[string]any) map[string]any {
	cloned := maps.Clone(cfg)
	supported := loadCamoufoxSupportedProperties(execPath)
	if len(supported) == 0 {
		return cloned
	}
	for key := range cloned {
		if !supported[key] {
			delete(cloned, key)
		}
	}
	return cloned
}

func loadCamoufoxSupportedProperties(execPath string) map[string]bool {
	if strings.TrimSpace(execPath) == "" {
		return nil
	}
	dir := filepath.Dir(execPath)
	parent := filepath.Dir(dir)
	candidates := []string{
		filepath.Join(dir, "properties.json"),
		filepath.Join(parent, "Resources", "properties.json"),
	}
	if resolved, err := filepath.EvalSymlinks(execPath); err == nil && resolved != "" && resolved != execPath {
		rdir := filepath.Dir(resolved)
		candidates = append(candidates,
			filepath.Join(rdir, "properties.json"),
			filepath.Join(filepath.Dir(rdir), "Resources", "properties.json"),
		)
	}
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var entries []struct {
			Property string `json:"property"`
		}
		if err := json.Unmarshal(raw, &entries); err != nil || len(entries) == 0 {
			continue
		}
		out := make(map[string]bool, len(entries))
		for _, e := range entries {
			if e.Property != "" {
				out[e.Property] = true
			}
		}
		return out
	}
	return nil
}

// BuildCamoufoxEnv serializes config into UTF-8-safe 2047-byte CAMOU_CONFIG_1..N chunks
// matching Camoufox's MaskConfig environment loader.
func BuildCamoufoxEnv(baseEnv []string, config map[string]any, tempDir string) ([]string, error) {
	encoded, err := json.Marshal(config)
	if err != nil {
		return nil, fmt.Errorf("encode CAMOU_CONFIG: %w", err)
	}
	envMap := make(map[string]string, len(baseEnv)+8)
	for _, entry := range baseEnv {
		k, v, ok := strings.Cut(entry, "=")
		if !ok || strings.HasPrefix(k, "CAMOU_CONFIG_") {
			continue
		}
		envMap[k] = v
	}
	const chunkSize = 2047
	for offset, idx := 0, 1; offset < len(encoded); idx++ {
		end := min(offset+chunkSize, len(encoded))
		for end < len(encoded) && end > offset && !utf8.RuneStart(encoded[end]) {
			end--
		}
		envMap[fmt.Sprintf("CAMOU_CONFIG_%d", idx)] = string(encoded[offset:end])
		offset = end
	}
	if strings.TrimSpace(tempDir) != "" {
		envMap["TMP"] = tempDir
		envMap["TEMP"] = tempDir
		envMap["TMPDIR"] = tempDir
	}
	envMap["MOZ_NO_REMOTE"] = "1"
	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	slices.Sort(out)
	return out, nil
}
