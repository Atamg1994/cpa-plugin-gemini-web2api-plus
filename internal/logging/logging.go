// Package logging provides runtime log events, console output, request tracing, and event subscriptions.
package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/term"
	"gopkg.in/natefinch/lumberjack.v2"
)

// historyLimit is the number of recent events retained for admin playback; the slice is compacted back to this limit when it reaches 2x.
const historyLimit = 2000

// subscriberBuffer is the pending event limit per subscriber; slow subscribers that fill it are disconnected.
const subscriberBuffer = 1024

// Event sources.
const (
	SourceService = "service"
	SourceRequest = "request"
)

// Stable event names.
const (
	EventMessage         = "runtime.message"
	EventRequestStarted  = "request.started"
	EventRequestProgress = "request.progress"
	EventRequestFinished = "request.finished"
)

// Event is a runtime log event where Seq is the publish sequence number, Message is the event name, and Fields are ordered key-value pairs.
type Event struct {
	// Seq increments monotonically from 1 in publish order within this process.
	Seq     int64        `json:"seq"`
	Time    time.Time    `json:"time"`
	Level   string       `json:"level"`
	Source  string       `json:"source"`
	Message string       `json:"message"`
	Fields  []Field      `json:"fields,omitempty"`
	Event   string       `json:"event"`
	Request *RequestInfo `json:"request,omitempty"`
}

// Field is a single key-value entry on a log event; when Key is empty, only Value is shown.
type Field struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Options configures log output.
type Options struct {
	// Level is the minimum output level: debug, info, warn, or error.
	Level string
	// Format is the console output format: text or json.
	Format string
	// Writer is the console output destination.
	Writer io.Writer
}

// Hub stores recent events, writes new events to the console, and fans them out to subscribers.
type Hub struct {
	mu          sync.Mutex
	level       slog.Level
	console     func(Event)
	history     []Event
	seq         int64
	subscribers map[chan Event]struct{}
	// format is the console format, also used by the log file.
	format string
	// file is the rotating log file when enabled; fileWrite writes events to it.
	file      *lumberjack.Logger
	fileWrite func(Event)
}

var std = newHub()

func newHub() *Hub {
	return &Hub{level: slog.LevelInfo, console: func(Event) {}, subscribers: make(map[chan Event]struct{})}
}

// Setup configures the default log output according to options.
func Setup(options Options) {
	writer := options.Writer
	if writer == nil {
		writer = os.Stderr
	}
	if file, ok := writer.(*os.File); ok && term.IsTerminal(int(file.Fd())) {
		disableQuickEdit()
	}
	console := newTextConsole(writer, consoleTimeLayout).write
	if options.Format == "json" {
		console = newJSONConsole(writer)
	}
	std.mu.Lock()
	std.level, std.console, std.format = Level(options.Level), console, options.Format
	std.mu.Unlock()
}

// Level returns the slog.Level corresponding to debug, info, warn, or error (case-insensitive).
func Level(name string) slog.Level {
	switch strings.ToLower(name) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return slog.LevelInfo
}

// SetLevel sets the minimum output log level.
func SetLevel(level slog.Level) {
	std.mu.Lock()
	std.level = level
	std.mu.Unlock()
}

// Enabled reports whether events at the given level will be emitted.
func Enabled(level slog.Level) bool {
	std.mu.Lock()
	defer std.mu.Unlock()
	return level >= std.level
}

// Publish records an event, dropping events below the minimum level.
func Publish(event Event) {
	level := Level(event.Level)
	if event.Time.IsZero() {
		event.Time = time.Now()
	}
	if event.Event == "" {
		event.Event = EventMessage
	}
	std.mu.Lock()
	defer std.mu.Unlock()
	if level < std.level {
		return
	}
	std.seq++
	event.Seq = std.seq
	std.console(event)
	if std.fileWrite != nil {
		std.fileWrite(event)
	}
	std.history = append(std.history, event)
	if len(std.history) == 2*historyLimit {
		kept := copy(std.history, std.history[historyLimit:])
		clear(std.history[kept:])
		std.history = std.history[:kept]
	}
	for subscriber := range std.subscribers {
		select {
		case subscriber <- event:
		default:
			delete(std.subscribers, subscriber)
			close(subscriber)
		}
	}
}

// Subscribe returns up to limit recent events and a channel for subsequent events; the channel closes when the subscriber falls behind or cancels.
func Subscribe(limit int) ([]Event, <-chan Event, func()) {
	std.mu.Lock()
	defer std.mu.Unlock()
	start := max(0, len(std.history)-min(limit, historyLimit))
	history := append([]Event(nil), std.history[start:]...)
	channel := make(chan Event, subscriberBuffer)
	std.subscribers[channel] = struct{}{}
	cancel := func() {
		std.mu.Lock()
		defer std.mu.Unlock()
		if _, ok := std.subscribers[channel]; ok {
			delete(std.subscribers, channel)
			close(channel)
		}
	}
	return history, channel, cancel
}

// ClearThrough deletes retained events with sequence number <= seq.
func ClearThrough(seq int64) {
	std.mu.Lock()
	std.history = slices.DeleteFunc(std.history, func(event Event) bool { return event.Seq <= seq })
	std.mu.Unlock()
}

// Debug logs a debug event.
func Debug(source string, stage string, fields ...any) {
	log(slog.LevelDebug, source, stage, fields)
}

// Info logs state progression and completion results.
func Info(source string, stage string, fields ...any) {
	log(slog.LevelInfo, source, stage, fields)
}

// Warn logs waits, switches, and recoverable failures.
func Warn(source string, stage string, fields ...any) {
	log(slog.LevelWarn, source, stage, fields)
}

// Error logs failure outcomes.
func Error(source string, stage string, fields ...any) {
	log(slog.LevelError, source, stage, fields)
}

func log(level slog.Level, source string, stage string, fields []any) {
	if !Enabled(level) {
		return
	}
	Publish(Event{Level: levelName(level), Source: source, Message: stage, Fields: Fields(fields...)})
}

// Fields converts key-value pairs into ordered Field entries; empty keys produce value-only fields.
func Fields(pairs ...any) []Field {
	if len(pairs) < 2 {
		return nil
	}
	fields := make([]Field, 0, len(pairs)/2)
	for index := 0; index+1 < len(pairs); index += 2 {
		fields = append(fields, Field{Key: fmt.Sprint(pairs[index]), Value: FormatValue(pairs[index+1])})
	}
	return fields
}

// Text returns a single-line representation "message | key=value", omitting the key when empty.
func (e Event) Text() string {
	var builder strings.Builder
	builder.WriteString(e.Message)
	for _, field := range e.Fields {
		builder.WriteString(" | ")
		if field.Key != "" {
			builder.WriteString(field.Key)
			builder.WriteByte('=')
		}
		builder.WriteString(field.Value)
	}
	return builder.String()
}

// FormatValue formats a log field value as short text.
func FormatValue(value any) string {
	switch typed := value.(type) {
	case time.Duration:
		return FormatDuration(typed)
	case bool:
		if typed {
			return "true"
		}
		return "false"
	case error:
		return SanitizeError(typed.Error())
	case time.Time:
		return typed.Local().Format("15:04:05")
	}
	return fmt.Sprint(value)
}

// FormatDuration rounds durations to milliseconds, or to 100ms when >= 1 minute.
func FormatDuration(duration time.Duration) string {
	if duration >= time.Minute {
		return duration.Round(100 * time.Millisecond).String()
	}
	return duration.Round(time.Millisecond).String()
}

func levelName(level slog.Level) string {
	switch {
	case level >= slog.LevelError:
		return "ERROR"
	case level >= slog.LevelWarn:
		return "WARN"
	case level >= slog.LevelInfo:
		return "INFO"
	}
	return "DEBUG"
}
