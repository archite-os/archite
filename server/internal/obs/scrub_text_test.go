package obs

import (
	"bytes"
	"strings"
	"testing"
)

func TestScrubTextAndBytes_AllPatterns(t *testing.T) {
	cases := []struct {
		name   string
		input  string
		secret string
	}{
		{name: "bearer_header", input: "Authorization: Bearer super_secret_token_12345", secret: "super_secret_token_12345"},
		{name: "bearer_plain", input: "Bearer my-jwt-payload.sig.end", secret: "my-jwt-payload.sig.end"},
		{name: "anthropic_key", input: "key=sk-ant-api03-abcdefgh12345678", secret: "sk-ant-api03-abcdefgh12345678"},
		{name: "openai_key", input: "token sk-proj1234567890abcdef", secret: "sk-proj1234567890abcdef"},
		{name: "ghp_token", input: "ghp_1234567890abcdefghij123456", secret: "ghp_1234567890abcdefghij123456"},
		{name: "gho_token", input: "gho_1234567890abcdefghij123456", secret: "gho_1234567890abcdefghij123456"},
		{name: "github_pat", input: "github_pat_1234567890_abcdefghij12345", secret: "github_pat_1234567890_abcdefghij12345"},
		{name: "aws_akia", input: "AKIAIOSFODNN7EXAMPLE", secret: "AKIAIOSFODNN7EXAMPLE"},
		{name: "slack_xoxb", input: "xoxb-1234567890-abcdef", secret: "xoxb-1234567890-abcdef"},
		{name: "kv_password", input: "password=verysecretpass", secret: "verysecretpass"},
		{name: "kv_json_apikey", input: `{"api_key": "my_secret_key_val"}`, secret: "my_secret_key_val"},
		{name: "kv_access_token", input: "access_token: 'tok_secret_99'", secret: "tok_secret_99"},
		{
			name:   "pem_private_key",
			input:  "before\n-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAsecretdata\n-----END RSA PRIVATE KEY-----\nafter",
			secret: "MIIEowIBAAKCAQEAsecretdata",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ScrubText(tc.input)
			if strings.Contains(got, tc.secret) {
				t.Fatalf("ScrubText leaked %q in %q", tc.secret, got)
			}
			if !strings.Contains(got, RedactedSecret) {
				t.Fatalf("ScrubText(%q) = %q, expected %s", tc.input, got, RedactedSecret)
			}

			gotBytes := string(ScrubBytes([]byte(tc.input)))
			if gotBytes != got {
				t.Fatalf("ScrubBytes mismatch: %q vs %q", gotBytes, got)
			}
		})
	}

	safe := "input_tokens=1200 output_tokens=350 status=ok"
	if got := ScrubText(safe); got != safe {
		t.Fatalf("ScrubText altered non-secret text: got %q, want %q", got, safe)
	}
}

func TestInvariant_SecretSplitAcrossWrites_Redacted(t *testing.T) {
	t.Run("split_across_small_writes_and_newline", func(t *testing.T) {
		var dst bytes.Buffer
		w := NewLineScrubbingWriter(&dst)

		parts := []string{
			"prefix sk-ant-",
			"split_secret_",
			"value_9999\nnext ",
			"Authorization: Bea",
			"rer split_bearer_tok",
			"en_123",
		}
		for _, p := range parts {
			if _, err := w.Write([]byte(p)); err != nil {
				t.Fatalf("Write(%q): %v", p, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		out := dst.String()
		for _, leaked := range []string{"split_secret_value_9999", "split_bearer_token_123"} {
			if strings.Contains(out, leaked) {
				t.Fatalf("leaked secret %q in %q", leaked, out)
			}
		}
		if strings.Count(out, RedactedSecret) != 2 {
			t.Fatalf("expected 2 redactions in %q", out)
		}
	})

	t.Run("split_across_4kib_forced_flush_boundary", func(t *testing.T) {
		var dst bytes.Buffer
		w := NewLineScrubbingWriter(&dst)

		secret := "ghp_split4kSecretToken1234567890"
		pad := strings.Repeat("a", scrubLineFlushCap-10)
		// Write 1 ends mid-secret right at the 4 KiB forced-flush threshold.
		chunk1 := pad + secret[:10]
		chunk2 := secret[10:] + " trailing\n"

		if _, err := w.Write([]byte(chunk1)); err != nil {
			t.Fatalf("Write chunk1: %v", err)
		}
		if _, err := w.Write([]byte(chunk2)); err != nil {
			t.Fatalf("Write chunk2: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		out := dst.String()
		if strings.Contains(out, secret) || strings.Contains(out, "split4kSecretToken") {
			t.Fatalf("secret split across 4 KiB flush leaked: %q", out)
		}
		if !strings.Contains(out, RedactedSecret) || !strings.Contains(out, "trailing\n") {
			t.Fatalf("unexpected output: %q", out)
		}
	})

	t.Run("single_large_write_straddling_4kib_scrubbed_before_tail_slice", func(t *testing.T) {
		var dst bytes.Buffer
		w := NewLineScrubbingWriter(&dst)

		secret := "sk-ant-straddle4kBoundary123456"
		payload := strings.Repeat("b", scrubLineFlushCap-12) + secret + strings.Repeat("c", 512)
		if _, err := w.Write([]byte(payload)); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		out := dst.String()
		if strings.Contains(out, secret) || strings.Contains(out, "straddle4kBoundary") {
			t.Fatalf("straddling secret leaked: %q", out)
		}
		if !strings.Contains(out, RedactedSecret) {
			t.Fatalf("expected redaction in %q", out)
		}
	})

	t.Run("multiline_pem_block_and_16kib_cap", func(t *testing.T) {
		var dst bytes.Buffer
		w := NewLineScrubbingWriter(&dst)

		pemLines := []string{
			"start\n",
			"-----BEGIN EC ",
			"PRIVATE KEY-----\n",
			"LINE1_SECRET_MATERIAL\n",
			"LINE2_SECRET_MATERIAL\n",
			"-----END EC PRIVATE KEY-----\n",
			"done\n",
		}
		for _, line := range pemLines {
			if _, err := w.Write([]byte(line)); err != nil {
				t.Fatalf("Write(%q): %v", line, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		out := dst.String()
		for _, leak := range []string{"LINE1_SECRET_MATERIAL", "LINE2_SECRET_MATERIAL"} {
			if strings.Contains(out, leak) {
				t.Fatalf("PEM body leaked %q in %q", leak, out)
			}
		}
		if !strings.Contains(out, "start\n"+RedactedSecret+"\ndone\n") {
			t.Fatalf("unexpected PEM scrub output: %q", out)
		}

		// Oversized PEM (>16 KiB) without leaking body and cleanly resuming after END.
		var dstCap bytes.Buffer
		wCap := NewLineScrubbingWriter(&dstCap)
		oversized := "prefix\n-----BEGIN PRIVATE KEY-----\n" +
			strings.Repeat("SECRETBYTE", 2000) +
			"\n-----END PRIVATE KEY-----\nsuffix\n"
		if _, err := wCap.Write([]byte(oversized)); err != nil {
			t.Fatalf("Write oversized PEM: %v", err)
		}
		if err := wCap.Close(); err != nil {
			t.Fatalf("Close oversized PEM: %v", err)
		}
		capOut := dstCap.String()
		if strings.Contains(capOut, "SECRETBYTE") {
			t.Fatalf("oversized PEM leaked secret body: %q", capOut)
		}
		if !strings.Contains(capOut, "prefix\n"+RedactedSecret+"\nsuffix\n") {
			t.Fatalf("unexpected oversized PEM output: %q", capOut)
		}
	})
}
