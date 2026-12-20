package obs

import (
	"log/slog"
	"strings"
)

const RedactedValue = "[REDACTED]"

var sensitiveKeySubstrings = [...]string{
	"password",
	"passwd",
	"secret",
	"api_key",
	"api-key",
	"apikey",
	"private_key",
	"private-key",
	"credential",
}

func scrubAttr(groups []string, a slog.Attr) slog.Attr {
	if isSensitiveKey(a.Key) {
		return slog.String(a.Key, RedactedValue)
	}
	for _, g := range groups {
		if isSensitiveKey(g) {
			return slog.String(a.Key, RedactedValue)
		}
	}
	return a
}

func isSensitiveKey(key string) bool {
	if key == "" {
		return false
	}
	k := strings.ToLower(key)
	switch k {
	case "token", "authorization", "cookie", "set-cookie", "bearer":
		return true
	}

	if strings.HasSuffix(k, "token") {
		return true
	}
	for _, part := range sensitiveKeySubstrings {
		if strings.Contains(k, part) {
			return true
		}
	}
	return false
}
