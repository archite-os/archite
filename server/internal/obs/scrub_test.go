package obs

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestScrubAttrRedactsSecretsWithoutHidingTokenCounts(t *testing.T) {
	cases := []struct {
		name   string
		groups []string
		attr   slog.Attr
		want   string
	}{
		{name: "password", attr: slog.String("db_password", "s3cr3t"), want: RedactedValue},
		{name: "password_error", attr: slog.Any("password", errors.New("secret")), want: RedactedValue},
		{name: "api_key_hyphen", attr: slog.String("x-api-key", "abc"), want: RedactedValue},
		{name: "camel_token", attr: slog.String("authToken", "xyz"), want: RedactedValue},
		{name: "grouped_token", groups: []string{"auth"}, attr: slog.String("token", "xyz"), want: RedactedValue},
		{name: "sensitive_group_leaf", groups: []string{"password"}, attr: slog.String("value", "s3cr3t"), want: RedactedValue},
		{name: "input_tokens_int", attr: slog.Int("input_tokens", 1200), want: "1200"},
		{name: "input_tokens_string", attr: slog.String("input_tokens", "1200"), want: "1200"},
		{name: "output_tokens", attr: slog.Int("output_tokens", 350), want: "350"},
	}

	for _, tc := range cases {
		t.Run("scrub/"+tc.name, func(t *testing.T) {
			if got := scrubAttr(tc.groups, tc.attr).Value.String(); got != tc.want {
				t.Fatalf("scrubAttr(%v, %s) = %q, want %q", tc.groups, tc.attr.Key, got, tc.want)
			}
		})
		t.Run("compact/"+tc.name, func(t *testing.T) {
			if got := compactAttr(tc.groups, tc.attr).Value.String(); got != tc.want {
				t.Fatalf("compactAttr(%v, %s) = %q, want %q", tc.groups, tc.attr.Key, got, tc.want)
			}
		})
	}
}

func TestNewDefaultsAndLevelFiltering(t *testing.T) {
	defaultLogger := New(Config{})
	if defaultLogger == nil {
		t.Fatalf("New(Config{}) returned nil")
	}
	if !defaultLogger.Enabled(t.Context(), slog.LevelInfo) {
		t.Fatalf("expected default logger to enable LevelInfo")
	}
	if defaultLogger.Enabled(t.Context(), slog.LevelDebug) {
		t.Fatalf("expected default logger to disable LevelDebug")
	}

	t.Run("empty format defaults to json", func(t *testing.T) {
		var buf bytes.Buffer
		logger := New(Config{Level: slog.LevelInfo, Writer: &buf})
		logger.Info("hello", "k", "v")

		var payload map[string]any
		if err := json.Unmarshal(buf.Bytes(), &payload); err != nil {
			t.Fatalf("expected valid JSON output, got %q: %v", buf.String(), err)
		}
		if payload["msg"] != "hello" || payload["k"] != "v" {
			t.Fatalf("unexpected JSON payload: %v", payload)
		}
	})

	t.Run("level filters lower severity", func(t *testing.T) {
		var buf bytes.Buffer
		logger := New(Config{Level: slog.LevelError, Format: "compact", Writer: &buf})
		logger.Info("should be ignored")
		if buf.Len() != 0 {
			t.Fatalf("expected empty output for filtered level, got %q", buf.String())
		}
	})
}

func TestNewWritesInjectedWriterAndScrubsNestedGroups(t *testing.T) {
	for _, format := range []string{"json", "compact"} {
		t.Run(format, func(t *testing.T) {
			var buf bytes.Buffer
			logger := New(Config{
				Level:  slog.LevelInfo,
				Format: format,
				Writer: &buf,
			})
			logger.Info(
				"auth check",
				"authToken", "top-secret",
				"password", errors.New("err-secret"),
				"input_tokens", 42,
				slog.Group("auth", slog.Group("inner", slog.String("token", "nested-secret"))),
				slog.Group("password", slog.String("value", "group-secret")),
			)
			out := buf.String()
			for _, secret := range []string{"top-secret", "err-secret", "nested-secret", "group-secret"} {
				if strings.Contains(out, secret) {
					t.Fatalf("secret %q leaked in %s log: %s", secret, format, out)
				}
			}
			if !strings.Contains(out, RedactedValue) || !strings.Contains(out, "42") {
				t.Fatalf("unexpected %s log output: %s", format, out)
			}
		})
	}
}
