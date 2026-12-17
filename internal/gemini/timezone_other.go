//go:build !windows

package gemini

import (
	"os"
	"path/filepath"
	"strings"
	"time"
)

// localTimezone returns the host's IANA timezone name, checking TZ, /etc/localtime symlink target, and /etc/timezone in order.
func localTimezone() string {
	if zone := ianaTimezone(os.Getenv("TZ")); zone != "" {
		return zone
	}
	if target, err := filepath.EvalSymlinks("/etc/localtime"); err == nil {
		if _, name, found := strings.Cut(filepath.ToSlash(target), "/zoneinfo/"); found {
			if zone := ianaTimezone(name); zone != "" {
				return zone
			}
		}
	}
	if value, err := os.ReadFile("/etc/timezone"); err == nil {
		if zone := ianaTimezone(string(value)); zone != "" {
			return zone
		}
	}
	return fallbackTimezone
}

// ianaTimezone returns a loadable IANA timezone name from value, or empty if invalid.
func ianaTimezone(value string) string {
	value = strings.TrimSpace(strings.TrimPrefix(value, ":"))
	if value == "" {
		return ""
	}
	if _, err := time.LoadLocation(value); err != nil {
		return ""
	}
	return value
}
