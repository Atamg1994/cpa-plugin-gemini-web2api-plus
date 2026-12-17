package logging

import (
	"gopkg.in/natefinch/lumberjack.v2"
)

// FileMB is the rotation size limit in MB for a single log file.
const FileMB = 10

// SetFile enables or disables file logging: when enabled, every console event is also written uncolored in the same format to path, rotating at FileMB and deleting the oldest files when total size exceeds maxTotalMB; existing rotation is kept if path and cap are unchanged, and disabling closes only the file.
func SetFile(path string, enabled bool, maxTotalMB int) error {
	std.mu.Lock()
	defer std.mu.Unlock()
	backups := maxTotalMB/FileMB - 1
	same := std.file != nil && std.file.Filename == path && std.file.MaxBackups == backups
	if std.fileWrite != nil && (!enabled || !same) {
		std.fileWrite = nil
		if err := std.file.Close(); err != nil {
			return err
		}
	}
	if !same {
		std.file = nil
	}
	if !enabled || std.fileWrite != nil {
		return nil
	}
	if std.file == nil {
		std.file = &lumberjack.Logger{Filename: path, MaxSize: FileMB, MaxBackups: backups, LocalTime: true}
	}
	if std.format == "json" {
		std.fileWrite = newJSONConsole(std.file)
	} else {
		std.fileWrite = newTextConsole(std.file, fileTimeLayout).write
	}
	return nil
}
