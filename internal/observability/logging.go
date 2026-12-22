package observability

import (
	"log/slog"
	"os"
	"strings"
)

// NewLogger builds a structured JSON logger.
func NewLogger(level string) *slog.Logger {
	log, _ := NewLoggerVar(level)
	return log
}

// NewLoggerVar — логгер с управляемым уровнем (AUD-37 Settings:
// LOG_LEVEL применяется hot через slog.LevelVar). Неизвестный
// уровень — info (поведение NewLogger сохранено).
func NewLoggerVar(level string) (*slog.Logger, *slog.LevelVar) {
	lvlVar := &slog.LevelVar{}
	lvlVar.Set(ParseLevel(level))

	h := slog.NewJSONHandler(
		os.Stdout,
		&slog.HandlerOptions{Level: lvlVar},
	)

	return slog.New(h), lvlVar
}

// ParseLevel — строка уровня в slog.Level; неизвестный уровень —
// info (используется UI для hot-применения LOG_LEVEL).
func ParseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
