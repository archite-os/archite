package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const DefaultShutdownTimeout = 5 * time.Second

type Config struct {
	Version         string
	SocketPath      string
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
	LogFormat       string
}

func Load(version string) Config {
	return Config{
		Version:         version,
		SocketPath:      defaultSocketPath(),
		ShutdownTimeout: DefaultShutdownTimeout,
		LogLevel:        parseLogLevel(os.Getenv("ARCHITE_LOG_LEVEL")),
		LogFormat:       parseLogFormat(os.Getenv("ARCHITE_LOG")),
	}
}

func defaultSocketPath() string {
	if base := os.Getenv("XDG_RUNTIME_DIR"); base != "" {
		return filepath.Join(base, "archite", "dev.sock")
	}
	uid := os.Getuid()
	runDir := fmt.Sprintf("/run/user/%d", uid)
	if fi, err := os.Stat(runDir); err == nil && fi.IsDir() {
		return filepath.Join(runDir, "archite", "dev.sock")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".run", "archite", "dev.sock")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("archite-%d", uid), "dev.sock")
}

func parseLogFormat(s string) string {
	if strings.EqualFold(strings.TrimSpace(s), "compact") {
		return "compact"
	}
	return "json"
}

func parseLogLevel(s string) slog.Level {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo
	}
	return lvl
}
