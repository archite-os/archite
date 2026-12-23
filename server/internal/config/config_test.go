package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadUsesEnvAndDefaults(t *testing.T) {
	runtimeDir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	t.Setenv("ARCHITE_LOG_LEVEL", "debug")
	t.Setenv("ARCHITE_LOG", "compact")

	cfg := Load("v0.1.0")
	wantSock := filepath.Join(runtimeDir, "archite", "dev.sock")
	if cfg.SocketPath != wantSock {
		t.Fatalf("SocketPath = %q, want %q", cfg.SocketPath, wantSock)
	}
	if cfg.Version != "v0.1.0" {
		t.Fatalf("Version = %q, want %q", cfg.Version, "v0.1.0")
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Fatalf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelDebug)
	}
	if cfg.LogFormat != "compact" {
		t.Fatalf("LogFormat = %q, want %q", cfg.LogFormat, "compact")
	}
	if cfg.ShutdownTimeout != DefaultShutdownTimeout {
		t.Fatalf("ShutdownTimeout = %v, want %v", cfg.ShutdownTimeout, DefaultShutdownTimeout)
	}
}

func TestLoadLogLevelParsing(t *testing.T) {
	cases := []struct {
		name string
		env  string
		want slog.Level
	}{
		{name: "empty defaults to info", env: "", want: slog.LevelInfo},
		{name: "invalid defaults to info", env: "not-a-level", want: slog.LevelInfo},
		{name: "debug", env: "debug", want: slog.LevelDebug},
		{name: "warn uppercase", env: "WARN", want: slog.LevelWarn},
		{name: "error", env: "error", want: slog.LevelError},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ARCHITE_LOG_LEVEL", tc.env)
			if got := Load("dev").LogLevel; got != tc.want {
				t.Fatalf("LogLevel(%q) = %v, want %v", tc.env, got, tc.want)
			}
		})
	}
}

func TestLoadLogFormatParsing(t *testing.T) {
	cases := []struct {
		name string
		env  string
		want string
	}{
		{name: "empty defaults to json", env: "", want: "json"},
		{name: "invalid defaults to json", env: "xml", want: "json"},
		{name: "json", env: "json", want: "json"},
		{name: "compact case insensitive", env: "COMPACT", want: "compact"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ARCHITE_LOG", tc.env)
			if got := Load("dev").LogFormat; got != tc.want {
				t.Fatalf("LogFormat(%q) = %q, want %q", tc.env, got, tc.want)
			}
		})
	}
}

func TestLoadSocketPathFallbackWithoutXDG(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")
	got := Load("dev").SocketPath

	uid := os.Getuid()
	runUserDir := fmt.Sprintf("/run/user/%d", uid)
	want := filepath.Join(os.TempDir(), fmt.Sprintf("archite-%d", uid), "dev.sock")
	if fi, err := os.Stat(runUserDir); err == nil && fi.IsDir() {
		want = filepath.Join(runUserDir, "archite", "dev.sock")
	}

	if got != want {
		t.Fatalf("SocketPath = %q, want %q", got, want)
	}
}

func TestLoadSocketPathRelativeXDGRuntimeIgnored(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "relative/run")

	got := Load("dev").SocketPath
	if !filepath.IsAbs(got) {
		t.Fatalf("SocketPath = %q, want absolute path (relative XDG_RUNTIME_DIR must be ignored)", got)
	}

	uid := os.Getuid()
	runUserDir := fmt.Sprintf("/run/user/%d", uid)
	want := filepath.Join(os.TempDir(), fmt.Sprintf("archite-%d", uid), "dev.sock")
	if fi, err := os.Stat(runUserDir); err == nil && fi.IsDir() {
		want = filepath.Join(runUserDir, "archite", "dev.sock")
	}
	if got != want {
		t.Fatalf("SocketPath = %q, want %q (fallback after relative XDG_RUNTIME_DIR)", got, want)
	}
}

func TestLoadDataDirAndCoreDBPath(t *testing.T) {
	t.Run("ARCHITE_DATA_DIR overrides XDG_DATA_HOME", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "custom-data")
		t.Setenv("ARCHITE_DATA_DIR", "  "+dataDir+"  ")
		t.Setenv("XDG_DATA_HOME", t.TempDir())
		t.Setenv("ARCHITE_CORE_DB_PATH", "")

		cfg := Load("dev")
		if cfg.DataDir != dataDir {
			t.Fatalf("DataDir = %q, want %q", cfg.DataDir, dataDir)
		}
		wantDB := filepath.Join(dataDir, "core.db")
		if cfg.CoreDBPath != wantDB {
			t.Fatalf("CoreDBPath = %q, want %q", cfg.CoreDBPath, wantDB)
		}
	})

	t.Run("XDG_DATA_HOME default", func(t *testing.T) {
		xdg := filepath.Join(t.TempDir(), "xdg-data")
		t.Setenv("ARCHITE_DATA_DIR", "")
		t.Setenv("XDG_DATA_HOME", xdg)
		t.Setenv("ARCHITE_CORE_DB_PATH", "")

		cfg := Load("dev")
		wantDir := filepath.Join(xdg, "archite")
		if cfg.DataDir != wantDir {
			t.Fatalf("DataDir = %q, want %q", cfg.DataDir, wantDir)
		}
		wantDB := filepath.Join(wantDir, "core.db")
		if cfg.CoreDBPath != wantDB {
			t.Fatalf("CoreDBPath = %q, want %q", cfg.CoreDBPath, wantDB)
		}
	})

	t.Run("ARCHITE_CORE_DB_PATH override", func(t *testing.T) {
		dataDir := t.TempDir()
		explicitDB := filepath.Join(t.TempDir(), "override.db")
		t.Setenv("ARCHITE_DATA_DIR", dataDir)
		t.Setenv("ARCHITE_CORE_DB_PATH", "  "+explicitDB+"  ")

		cfg := Load("dev")
		if cfg.DataDir != dataDir {
			t.Fatalf("DataDir = %q, want %q", cfg.DataDir, dataDir)
		}
		if cfg.CoreDBPath != explicitDB {
			t.Fatalf("CoreDBPath = %q, want %q", cfg.CoreDBPath, explicitDB)
		}
	})

	t.Run("fallback to HOME/.local/share/archite", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("ARCHITE_DATA_DIR", "")
		t.Setenv("XDG_DATA_HOME", "   ")
		t.Setenv("ARCHITE_CORE_DB_PATH", "")
		t.Setenv("HOME", home)

		cfg := Load("dev")
		wantDir := filepath.Join(home, ".local", "share", "archite")
		if cfg.DataDir != wantDir {
			t.Fatalf("DataDir = %q, want %q", cfg.DataDir, wantDir)
		}
		wantDB := filepath.Join(wantDir, "core.db")
		if cfg.CoreDBPath != wantDB {
			t.Fatalf("CoreDBPath = %q, want %q", cfg.CoreDBPath, wantDB)
		}
	})

	t.Run("relative XDG_DATA_HOME is ignored per XDG spec", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("ARCHITE_DATA_DIR", "")
		t.Setenv("XDG_DATA_HOME", "relative/xdg-data")
		t.Setenv("ARCHITE_CORE_DB_PATH", "")
		t.Setenv("HOME", home)

		cfg := Load("dev")
		wantDir := filepath.Join(home, ".local", "share", "archite")
		if cfg.DataDir != wantDir {
			t.Fatalf("DataDir = %q, want %q (relative XDG_DATA_HOME must be ignored)", cfg.DataDir, wantDir)
		}
	})

	t.Run("empty HOME and XDG yields empty DataDir", func(t *testing.T) {
		t.Setenv("ARCHITE_DATA_DIR", "")
		t.Setenv("XDG_DATA_HOME", "")
		t.Setenv("ARCHITE_CORE_DB_PATH", "")
		t.Setenv("HOME", "")

		cfg := Load("dev")
		if cfg.DataDir != "" {
			t.Fatalf("DataDir = %q, want empty (no valid base dir available; must not fall back to relative path)", cfg.DataDir)
		}
		if cfg.CoreDBPath != "" {
			t.Fatalf("CoreDBPath = %q, want empty (derived from DataDir)", cfg.CoreDBPath)
		}
	})

	t.Run("relative ARCHITE_DATA_DIR is ignored and falls back to XDG_DATA_HOME", func(t *testing.T) {
		xdg := filepath.Join(t.TempDir(), "xdg-data")
		t.Setenv("ARCHITE_DATA_DIR", "relative/dir")
		t.Setenv("XDG_DATA_HOME", xdg)
		t.Setenv("ARCHITE_CORE_DB_PATH", "")

		cfg := Load("dev")
		wantDir := filepath.Join(xdg, "archite")
		if cfg.DataDir != wantDir {
			t.Fatalf("DataDir = %q, want %q (relative ARCHITE_DATA_DIR must be ignored)", cfg.DataDir, wantDir)
		}
	})

	t.Run("relative XDG_DATA_HOME and HOME with unset ARCHITE_DATA_DIR yields empty DataDir", func(t *testing.T) {
		t.Setenv("ARCHITE_DATA_DIR", "")
		t.Setenv("XDG_DATA_HOME", "relative")
		t.Setenv("ARCHITE_CORE_DB_PATH", "")
		t.Setenv("HOME", "relative")

		cfg := Load("dev")
		if cfg.DataDir != "" {
			t.Fatalf("DataDir = %q, want empty (exhausted chain must not return relative path)", cfg.DataDir)
		}
		if cfg.CoreDBPath != "" {
			t.Fatalf("CoreDBPath = %q, want empty (derived from DataDir)", cfg.CoreDBPath)
		}
	})

	t.Run("ARCHITE_CORE_DB_PATH override with empty ARCHITE_DATA_DIR", func(t *testing.T) {
		xdg := filepath.Join(t.TempDir(), "xdg-data")
		explicitDB := filepath.Join(t.TempDir(), "override.db")
		t.Setenv("ARCHITE_DATA_DIR", "")
		t.Setenv("XDG_DATA_HOME", xdg)
		t.Setenv("ARCHITE_CORE_DB_PATH", explicitDB)

		cfg := Load("dev")
		if cfg.CoreDBPath != explicitDB {
			t.Fatalf("CoreDBPath = %q, want %q", cfg.CoreDBPath, explicitDB)
		}
		wantDir := filepath.Join(xdg, "archite")
		if cfg.DataDir != wantDir {
			t.Fatalf("DataDir = %q, want %q (falls through to XDG)", cfg.DataDir, wantDir)
		}
	})
}

func TestLoadOutboxDefaultsAndEnvOverrides(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		for _, k := range []string{
			"ARCHITE_OUTBOX_POLL_INTERVAL",
			"ARCHITE_OUTBOX_MAX_PENDING",
			"ARCHITE_OUTBOX_DISPATCHED_RETENTION",
			"ARCHITE_REPLAY_RETENTION",
			"ARCHITE_PURGE_INTERVAL",
			"ARCHITE_EVENTBUS_BUFFER_SIZE",
		} {
			t.Setenv(k, "")
		}

		cfg := Load("dev")
		if cfg.Outbox.PollInterval != DefaultOutboxPollInterval {
			t.Fatalf("PollInterval = %v, want %v", cfg.Outbox.PollInterval, DefaultOutboxPollInterval)
		}
		if cfg.Outbox.PurgeInterval != DefaultOutboxPurgeInterval {
			t.Fatalf("PurgeInterval = %v, want %v", cfg.Outbox.PurgeInterval, DefaultOutboxPurgeInterval)
		}
		if cfg.Outbox.OutboxDispatchedRetention != DefaultOutboxDispatchedRetention {
			t.Fatalf("OutboxDispatchedRetention = %v, want %v", cfg.Outbox.OutboxDispatchedRetention, DefaultOutboxDispatchedRetention)
		}
		if cfg.Outbox.ReplayRetention != DefaultReplayRetention {
			t.Fatalf("ReplayRetention = %v, want %v", cfg.Outbox.ReplayRetention, DefaultReplayRetention)
		}
		if cfg.Outbox.MaxPending != DefaultOutboxMaxPending {
			t.Fatalf("MaxPending = %d, want %d", cfg.Outbox.MaxPending, DefaultOutboxMaxPending)
		}
		if cfg.Outbox.BatchSize != DefaultOutboxBatchSize {
			t.Fatalf("BatchSize = %d, want %d", cfg.Outbox.BatchSize, DefaultOutboxBatchSize)
		}
		if cfg.Outbox.RetryBase != DefaultOutboxRetryBase {
			t.Fatalf("RetryBase = %v, want %v", cfg.Outbox.RetryBase, DefaultOutboxRetryBase)
		}
		if cfg.Outbox.RetryMax != DefaultOutboxRetryMax {
			t.Fatalf("RetryMax = %v, want %v", cfg.Outbox.RetryMax, DefaultOutboxRetryMax)
		}
		if cfg.Outbox.EventBusBufferSize != DefaultEventBusBufferSize {
			t.Fatalf("EventBusBufferSize = %d, want %d", cfg.Outbox.EventBusBufferSize, DefaultEventBusBufferSize)
		}
	})

	t.Run("valid_env_overrides", func(t *testing.T) {
		t.Setenv("ARCHITE_OUTBOX_POLL_INTERVAL", " 50ms ")
		t.Setenv("ARCHITE_OUTBOX_MAX_PENDING", " 250 ")
		t.Setenv("ARCHITE_OUTBOX_DISPATCHED_RETENTION", " 2m ")
		t.Setenv("ARCHITE_REPLAY_RETENTION", " 10m ")
		t.Setenv("ARCHITE_PURGE_INTERVAL", " 30s ")
		t.Setenv("ARCHITE_EVENTBUS_BUFFER_SIZE", " 128 ")

		cfg := Load("dev")
		if cfg.Outbox.PollInterval != 50*time.Millisecond {
			t.Fatalf("PollInterval = %v, want 50ms", cfg.Outbox.PollInterval)
		}
		if cfg.Outbox.MaxPending != 250 {
			t.Fatalf("MaxPending = %d, want 250", cfg.Outbox.MaxPending)
		}
		if cfg.Outbox.OutboxDispatchedRetention != 2*time.Minute {
			t.Fatalf("OutboxDispatchedRetention = %v, want 2m", cfg.Outbox.OutboxDispatchedRetention)
		}
		if cfg.Outbox.ReplayRetention != 10*time.Minute {
			t.Fatalf("ReplayRetention = %v, want 10m", cfg.Outbox.ReplayRetention)
		}
		if cfg.Outbox.PurgeInterval != 30*time.Second {
			t.Fatalf("PurgeInterval = %v, want 30s", cfg.Outbox.PurgeInterval)
		}
		if cfg.Outbox.EventBusBufferSize != 128 {
			t.Fatalf("EventBusBufferSize = %d, want 128", cfg.Outbox.EventBusBufferSize)
		}
	})

	t.Run("invalid_env_falls_back_to_defaults", func(t *testing.T) {
		t.Setenv("ARCHITE_OUTBOX_POLL_INTERVAL", "bogus")
		t.Setenv("ARCHITE_OUTBOX_MAX_PENDING", "NaN")
		t.Setenv("ARCHITE_OUTBOX_DISPATCHED_RETENTION", "bad")
		t.Setenv("ARCHITE_REPLAY_RETENTION", "nope")
		t.Setenv("ARCHITE_PURGE_INTERVAL", "invalid")
		t.Setenv("ARCHITE_EVENTBUS_BUFFER_SIZE", "badint")

		cfg := Load("dev")
		if cfg.Outbox.PollInterval != DefaultOutboxPollInterval {
			t.Fatalf("PollInterval = %v, want default %v", cfg.Outbox.PollInterval, DefaultOutboxPollInterval)
		}
		if cfg.Outbox.MaxPending != DefaultOutboxMaxPending {
			t.Fatalf("MaxPending = %d, want default %d", cfg.Outbox.MaxPending, DefaultOutboxMaxPending)
		}
		if cfg.Outbox.OutboxDispatchedRetention != DefaultOutboxDispatchedRetention {
			t.Fatalf("OutboxDispatchedRetention = %v, want default %v", cfg.Outbox.OutboxDispatchedRetention, DefaultOutboxDispatchedRetention)
		}
		if cfg.Outbox.ReplayRetention != DefaultReplayRetention {
			t.Fatalf("ReplayRetention = %v, want default %v", cfg.Outbox.ReplayRetention, DefaultReplayRetention)
		}
		if cfg.Outbox.PurgeInterval != DefaultOutboxPurgeInterval {
			t.Fatalf("PurgeInterval = %v, want default %v", cfg.Outbox.PurgeInterval, DefaultOutboxPurgeInterval)
		}
		if cfg.Outbox.EventBusBufferSize != DefaultEventBusBufferSize {
			t.Fatalf("EventBusBufferSize = %d, want default %d", cfg.Outbox.EventBusBufferSize, DefaultEventBusBufferSize)
		}
	})

	t.Run("raw_non_positive_env_preserved", func(t *testing.T) {
		// Load is a parser, not a validator: non-positive numeric values and
		// ReplayRetention below ports.MinReplayRetention must be preserved
		// verbatim. Fail-closed validation lives in run.go's validateOutboxConfig
		// (see TestRunWithOptions_RejectsInvalidOutboxConfig).
		t.Setenv("ARCHITE_OUTBOX_POLL_INTERVAL", "-50ms")
		t.Setenv("ARCHITE_OUTBOX_MAX_PENDING", "0")
		t.Setenv("ARCHITE_OUTBOX_DISPATCHED_RETENTION", "-1s")
		t.Setenv("ARCHITE_REPLAY_RETENTION", "1s")
		t.Setenv("ARCHITE_PURGE_INTERVAL", "0s")
		t.Setenv("ARCHITE_EVENTBUS_BUFFER_SIZE", "-1")

		cfg := Load("dev")
		if cfg.Outbox.PollInterval != -50*time.Millisecond {
			t.Fatalf("PollInterval = %v, want -50ms (Load must preserve raw)", cfg.Outbox.PollInterval)
		}
		if cfg.Outbox.MaxPending != 0 {
			t.Fatalf("MaxPending = %d, want 0", cfg.Outbox.MaxPending)
		}
		if cfg.Outbox.OutboxDispatchedRetention != -1*time.Second {
			t.Fatalf("OutboxDispatchedRetention = %v, want -1s", cfg.Outbox.OutboxDispatchedRetention)
		}
		if cfg.Outbox.ReplayRetention != 1*time.Second {
			t.Fatalf("ReplayRetention = %v, want 1s (below MinReplayRetention, preserved)", cfg.Outbox.ReplayRetention)
		}
		if cfg.Outbox.PurgeInterval != 0 {
			t.Fatalf("PurgeInterval = %v, want 0s", cfg.Outbox.PurgeInterval)
		}
		if cfg.Outbox.EventBusBufferSize != -1 {
			t.Fatalf("EventBusBufferSize = %d, want -1", cfg.Outbox.EventBusBufferSize)
		}
	})
}
