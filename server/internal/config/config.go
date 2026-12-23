package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/archite-os/archite/server/internal/ports"
)

const (
	DefaultShutdownTimeout          = 5 * time.Second
	DefaultOutboxPollInterval       = 250 * time.Millisecond
	DefaultOutboxPurgeInterval      = 15 * time.Second
	DefaultOutboxDispatchedRetention = 1 * time.Minute
	DefaultReplayRetention          = ports.MinReplayRetention
	DefaultOutboxMaxPending         = int64(10_000)
	DefaultOutboxBatchSize          = 64
	DefaultOutboxRetryBase          = 100 * time.Millisecond
	DefaultOutboxRetryMax           = 30 * time.Second
	DefaultEventBusBufferSize       = 64

	DefaultWorktreeTimeout    = 30 * time.Second
	DefaultRunnerGraceTimeout = 5 * time.Second
	DefaultStreamSendTimeout  = 5 * time.Second
	DefaultLogFlushInterval   = 100 * time.Millisecond
	DefaultMaxLogChunkBytes   = ports.MaxLogChunkBytes
	DefaultLogRetention       = 7 * 24 * time.Hour
)

type OutboxConfig struct {
	PollInterval              time.Duration
	PurgeInterval             time.Duration
	OutboxDispatchedRetention time.Duration
	ReplayRetention           time.Duration
	MaxPending                int64
	BatchSize                 int
	RetryBase                 time.Duration
	RetryMax                  time.Duration
	EventBusBufferSize        int
}

type RunnerConfig struct {
	AdaptersDir       string
	WorkspacesRoot    string
	LogsDir           string
	WorktreeTimeout   time.Duration
	GraceTimeout      time.Duration
	StreamSendTimeout time.Duration
	LogFlushInterval  time.Duration
	MaxLogChunkBytes  int
	LogRetention      time.Duration
}

type Config struct {
	Version         string
	SocketPath      string
	DataDir         string
	CoreDBPath      string
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
	LogFormat       string
	Outbox          OutboxConfig
	Runner          RunnerConfig
}

func DefaultOutboxConfig() OutboxConfig {
	return OutboxConfig{
		PollInterval:              DefaultOutboxPollInterval,
		PurgeInterval:             DefaultOutboxPurgeInterval,
		OutboxDispatchedRetention: DefaultOutboxDispatchedRetention,
		ReplayRetention:           DefaultReplayRetention,
		MaxPending:                DefaultOutboxMaxPending,
		BatchSize:                 DefaultOutboxBatchSize,
		RetryBase:                 DefaultOutboxRetryBase,
		RetryMax:                  DefaultOutboxRetryMax,
		EventBusBufferSize:        DefaultEventBusBufferSize,
	}
}

func DefaultRunnerConfig() RunnerConfig {
	return RunnerConfig{
		WorktreeTimeout:   DefaultWorktreeTimeout,
		GraceTimeout:      DefaultRunnerGraceTimeout,
		StreamSendTimeout: DefaultStreamSendTimeout,
		LogFlushInterval:  DefaultLogFlushInterval,
		MaxLogChunkBytes:  DefaultMaxLogChunkBytes,
		LogRetention:      DefaultLogRetention,
	}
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
		Outbox:          loadOutboxConfig(),
		Runner:          loadRunnerConfig(dataDir),
	}
}

func loadOutboxConfig() OutboxConfig {
	cfg := DefaultOutboxConfig()
	cfg.PollInterval = parseDurationEnv("ARCHITE_OUTBOX_POLL_INTERVAL", cfg.PollInterval)
	cfg.PurgeInterval = parseDurationEnv("ARCHITE_PURGE_INTERVAL", cfg.PurgeInterval)
	cfg.OutboxDispatchedRetention = parseDurationEnv("ARCHITE_OUTBOX_DISPATCHED_RETENTION", cfg.OutboxDispatchedRetention)
	cfg.ReplayRetention = parseDurationEnv("ARCHITE_REPLAY_RETENTION", cfg.ReplayRetention)
	cfg.MaxPending = parseInt64Env("ARCHITE_OUTBOX_MAX_PENDING", cfg.MaxPending)
	cfg.EventBusBufferSize = parseIntEnv("ARCHITE_EVENTBUS_BUFFER_SIZE", cfg.EventBusBufferSize)
	return cfg
}

func loadRunnerConfig(dataDir string) RunnerConfig {
	cfg := DefaultRunnerConfig()
	cfg.AdaptersDir = strings.TrimSpace(os.Getenv("ARCHITE_ADAPTERS_DIR"))
	cfg.WorkspacesRoot = defaultSubdirOrEnv("ARCHITE_WORKSPACES_ROOT", dataDir, "workspaces")
	cfg.LogsDir = defaultSubdirOrEnv("ARCHITE_LOGS_DIR", dataDir, "logs")
	cfg.WorktreeTimeout = parseDurationEnv("ARCHITE_WORKTREE_TIMEOUT", cfg.WorktreeTimeout)
	cfg.GraceTimeout = parseDurationEnv("ARCHITE_RUNNER_GRACE_TIMEOUT", cfg.GraceTimeout)
	cfg.StreamSendTimeout = parseDurationEnv("ARCHITE_STREAM_SEND_TIMEOUT", cfg.StreamSendTimeout)
	cfg.LogFlushInterval = parseDurationEnv("ARCHITE_LOG_FLUSH_INTERVAL", cfg.LogFlushInterval)
	cfg.LogRetention = parseDurationEnv("ARCHITE_LOG_RETENTION", cfg.LogRetention)
	return cfg
}

func defaultSubdirOrEnv(envKey, dataDir, sub string) string {
	if p := strings.TrimSpace(os.Getenv(envKey)); p != "" {
		return p
	}
	if dataDir == "" {
		return ""
	}
	return filepath.Join(dataDir, sub)
}

func parseDurationEnv(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return d
}

func parseInt64Env(key string, fallback int64) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback
	}
	return v
}

func parseIntEnv(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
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
