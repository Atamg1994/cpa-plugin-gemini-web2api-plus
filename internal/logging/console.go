package logging

import (
	"context"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"golang.org/x/term"
)

// ANSI colors.
const (
	colorReset   = "\x1b[0m"
	colorDim     = "\x1b[2m"
	colorBold    = "\x1b[1m"
	colorRed     = "\x1b[31m"
	colorGreen   = "\x1b[32m"
	colorYellow  = "\x1b[33m"
	colorBlue    = "\x1b[34m"
	colorMagenta = "\x1b[35m"
	colorCyan    = "\x1b[36m"
)

// maxSourceWidth is the maximum column width for aligning the source column.
const maxSourceWidth = 32

var sourceWidth atomic.Int32

// SetSourceWidth sets the console source column width based on the longest account ID.
func SetSourceWidth(sources []string) {
	width := len(SourceService)
	for _, source := range sources {
		width = max(width, utf8.RuneCountInString(source))
	}
	sourceWidth.Store(int32(min(width, maxSourceWidth)))
}

type textConsole struct {
	writer io.Writer
	color  bool
	// timeLayout is the timestamp format at the start of each line.
	timeLayout string
}

// consoleTimeLayout and fileTimeLayout are the line-prefix timestamp formats for console and log files; log files include year and timezone offset.
const (
	consoleTimeLayout = "01-02 15:04:05.000"
	fileTimeLayout    = "2006-01-02 15:04:05.000 -07:00"
)

// newTextConsole creates a human-readable text console, enabling ANSI color when writing to a terminal unless NO_COLOR is set.
func newTextConsole(writer io.Writer, timeLayout string) *textConsole {
	color := false
	if file, ok := writer.(*os.File); ok && os.Getenv("NO_COLOR") == "" && term.IsTerminal(int(file.Fd())) {
		color = enableVirtualTerminal(file)
	}
	return &textConsole{writer: writer, color: color, timeLayout: timeLayout}
}

// reasonKey is the failure reason field displayed on its own line.
const reasonKey = "reason"

func (c *textConsole) write(event Event) {
	var line strings.Builder
	c.paint(&line, colorDim, event.Time.Local().Format(c.timeLayout))
	line.WriteByte(' ')
	c.paint(&line, levelColor(event.Level), padRight(event.Level, 5))
	line.WriteByte(' ')
	c.paint(&line, sourceColor(event.Source), padRight(event.Source, int(sourceWidth.Load())))
	line.WriteByte(' ')
	if event.Request != nil {
		c.paint(&line, colorDim, "#"+ShortID(event.Request.ID))
		line.WriteByte(' ')
	}
	line.WriteString(event.Message)
	var extra []string
	for index, field := range event.Fields {
		if field.Key == reasonKey || strings.Contains(field.Value, "\n") {
			extra = append(extra, field.Key+": "+field.Value)
			continue
		}
		line.WriteString(" | ")
		if field.Key != "" {
			line.WriteString(field.Key)
			line.WriteByte('=')
		}
		if index == 0 && event.Event == EventRequestFinished && event.Request != nil {
			c.paint(&line, statusColor(event.Request.Status), field.Value)
		} else {
			line.WriteString(field.Value)
		}
	}
	indent := strings.Repeat(" ", len(c.timeLayout)+7+int(sourceWidth.Load()))
	for _, text := range extra {
		for _, next := range strings.Split(text, "\n") {
			line.WriteByte('\n')
			line.WriteString(indent)
			c.paint(&line, colorDim, next)
		}
	}
	line.WriteByte('\n')
	_, _ = io.WriteString(c.writer, line.String())
}

func (c *textConsole) paint(builder *strings.Builder, color string, text string) {
	if !c.color || color == "" {
		builder.WriteString(text)
		return
	}
	builder.WriteString(color)
	builder.WriteString(text)
	builder.WriteString(colorReset)
}

func levelColor(level string) string {
	switch level {
	case "ERROR":
		return colorBold + colorRed
	case "WARN":
		return colorYellow
	case "INFO":
		return colorGreen
	}
	return colorMagenta
}

func sourceColor(source string) string {
	switch source {
	case SourceService:
		return colorBold
	case SourceRequest:
		return colorBlue
	}
	return colorCyan
}

func statusColor(status int) string {
	switch {
	case status >= 500:
		return colorBold + colorRed
	case status == StatusClientClosed:
		return colorDim
	case status >= 400:
		return colorYellow
	case status >= 200:
		return colorGreen
	}
	return ""
}

func padRight(text string, width int) string {
	count := utf8.RuneCountInString(text)
	if count >= width {
		return text
	}
	return text + strings.Repeat(" ", width-count)
}

// newJSONConsole creates a line-delimited JSON console.
func newJSONConsole(writer io.Writer) func(Event) {
	handler := slog.NewJSONHandler(writer, &slog.HandlerOptions{Level: slog.LevelDebug})
	return func(event Event) {
		level := Level(event.Level)
		record := slog.NewRecord(event.Time, level, event.Message, 0)
		record.AddAttrs(slog.String("event", event.Event), slog.String("source", event.Source))
		if len(event.Fields) > 0 {
			record.AddAttrs(slog.Any("fields", event.Fields))
		}
		if event.Request != nil {
			record.AddAttrs(slog.Any("request", event.Request))
		}
		_ = handler.Handle(context.Background(), record)
	}
}

// urlQueryPattern matches query strings in URLs.
var urlQueryPattern = regexp.MustCompile(`(https?://[^\s"?]+)\?[^\s"]*`)

// SanitizeError strips URL query strings (which may contain session parameters) from error messages.
func SanitizeError(message string) string {
	return urlQueryPattern.ReplaceAllString(message, "$1")
}

// ShortID returns the first 6 characters of a request ID for console display.
func ShortID(id string) string {
	id = strings.TrimPrefix(id, "req_")
	if len(id) > 6 {
		return id[:6]
	}
	return id
}
