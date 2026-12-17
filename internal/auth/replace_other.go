//go:build !windows

package auth

import "os"

// replaceFile atomically replaces a state file on the same filesystem.
func replaceFile(source string, destination string) error {
	return os.Rename(source, destination)
}
