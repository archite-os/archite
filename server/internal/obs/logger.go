package obs

import (
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

type Config struct {
	Level  slog.Level
	Format string // "json" | "compact"
	Writer io.Writer
}

func New(cfg Config) *slog.Logger {
	w := cfg.Writer
	if w == nil {
		w = os.Stdout
	}
	opts := &slog.HandlerOptions{
		Level: cfg.Level,
	}
	if strings.EqualFold(cfg.Format, "compact") {
		opts.ReplaceAttr = compactAttr
		return slog.New(slog.NewTextHandler(w, opts))
	}
	opts.ReplaceAttr = scrubAttr
	return slog.New(slog.NewJSONHandler(w, opts))
}

func compactAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return scrubAttr(groups, a)
	}
	switch a.Key {
	case slog.TimeKey:
		if a.Value.Kind() == slog.KindTime {
			a.Key = "t"
			a.Value = slog.StringValue(a.Value.Time().Format(time.TimeOnly))
		}
		return a
	case slog.LevelKey:
		if lvl, ok := a.Value.Any().(slog.Level); ok {
			a.Key = "l"
			a.Value = slog.StringValue(shortLevel(lvl))
		}
		return a
	case slog.MessageKey:
		a.Key = "m"
		return a
	default:
		return scrubAttr(groups, a)
	}
}

func shortLevel(lvl slog.Level) string {
	switch {
	case lvl < slog.LevelInfo:
		return "D"
	case lvl < slog.LevelWarn:
		return "I"
	case lvl < slog.LevelError:
		return "W"
	default:
		return "E"
	}
}
