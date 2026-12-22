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
	DataDir         string
	CoreDBPath      string
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
	LogFormat       string
}

func Load(version string) Config {
	dataDir := defaultDataDir()
	return Config{
		Version:         version,
		SocketPath:      defaultSocketPath(),
		DataDir:         dataDir,
		CoreDBPath:      defaultCoreDBPath(dataDir),
		ShutdownTimeout: DefaultShutdownTimeout,
		LogLevel:        parseLogLevel(os.Getenv("ARCHITE_LOG_LEVEL")),
		LogFormat:       parseLogFormat(os.Getenv("ARCHITE_LOG")),
	}
}

func absOrEmpty(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || !filepath.IsAbs(p) {
		return ""
	}
	return p
}

func defaultDataDir() string {
	if d := absOrEmpty(os.Getenv("ARCHITE_DATA_DIR")); d != "" {
		return d
	}
	if d := absOrEmpty(os.Getenv("XDG_DATA_HOME")); d != "" {
		return filepath.Join(d, "archite")
	}
	if h := absOrEmpty(os.Getenv("HOME")); h != "" {
		return filepath.Join(h, ".local", "share", "archite")
	}
	return ""
}

func defaultCoreDBPath(dataDir string) string {
	if p := strings.TrimSpace(os.Getenv("ARCHITE_CORE_DB_PATH")); p != "" {
		return p
	}
	if dataDir == "" {
		return ""
	}
	return filepath.Join(dataDir, "core.db")
}

func defaultSocketPath() string {
	if base := absOrEmpty(os.Getenv("XDG_RUNTIME_DIR")); base != "" {
		return filepath.Join(base, "archite", "dev.sock")
	}
	uid := os.Getuid()
	runDir := fmt.Sprintf("/run/user/%d", uid)
	if fi, err := os.Stat(runDir); err == nil && fi.IsDir() {
		return filepath.Join(runDir, "archite", "dev.sock")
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
