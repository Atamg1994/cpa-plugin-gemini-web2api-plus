//go:build !windows

package logging

import "os"

// enableVirtualTerminal enables ANSI escape sequences directly on non-Windows terminals.
func enableVirtualTerminal(*os.File) bool {
	return true
}

// disableQuickEdit is a no-op on non-Windows terminals.
func disableQuickEdit() {}
