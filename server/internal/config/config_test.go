package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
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
