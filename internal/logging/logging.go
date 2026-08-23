// Package logging provides the one logger setup shared by both binaries.
//
// NFR §3.7 requires structured JSON logs with a consistent shape across every
// component, so the API and the worker configure themselves from here rather
// than each growing their own format.
package logging

import (
	"log"
	"log/slog"
	"os"
	"strings"
)

// Setup builds a JSON logger, installs it as the slog default, and routes the
// standard library's log package through it so any stray log.Printf still comes
// out as structured JSON rather than breaking the format.
//
// service names the emitting binary ("api" or "worker") and appears on every
// line, which is what makes two log streams readable once they are merged.
//
// The level comes from LOG_LEVEL (debug/info/warn/error), defaulting to info.
func Setup(service string) *slog.Logger {
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: levelFromEnv(),
	})

	logger := slog.New(handler).With(slog.String("service", service))

	slog.SetDefault(logger)
	log.SetFlags(0) // slog stamps its own time; the stdlib prefix would duplicate it
	log.SetOutput(newStdlibBridge(logger))

	return logger
}

func levelFromEnv() slog.Level {
	switch strings.ToLower(os.Getenv("LOG_LEVEL")) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// stdlibBridge adapts io.Writer calls from the log package into slog records.
type stdlibBridge struct {
	logger *slog.Logger
}

func newStdlibBridge(logger *slog.Logger) *stdlibBridge {
	return &stdlibBridge{logger: logger}
}

func (b *stdlibBridge) Write(p []byte) (int, error) {
	msg := strings.TrimRight(string(p), "\n")
	b.logger.Info(msg, slog.Bool("via_stdlib_log", true))
	return len(p), nil
}
