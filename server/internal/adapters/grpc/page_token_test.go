package grpcserver

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func mustTestOperatorID(t *testing.T, uid string) identity.OperatorID {
	t.Helper()
	op, err := identity.DeriveSoloOperatorID(uid)
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID(%q): %v", uid, err)
	}
	return op
}

func mustTestUUIDv7(t *testing.T, seed int64) identity.BinaryUUID {
	t.Helper()
	id, err := identity.NewUUIDv7At(time.UnixMilli(1_700_000_000_000 + seed).UTC())
	if err != nil {
		t.Fatalf("NewUUIDv7At(%d): %v", seed, err)
	}
	return id
}

func assertResyncRequired(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected error, got nil", label)
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("%s: status code = %v, want FailedPrecondition (err=%v)", label, status.Code(err), err)
	}
	info, infoErr := architeerr.FromError(err)
	if infoErr != nil || info.Reason != architeerr.ReasonResyncRequired {
		t.Fatalf("%s: ErrorInfo = (%+v, %v), want %s", label, info, infoErr, architeerr.ReasonResyncRequired)
	}
}

func TestPageTokenCodec_EphemeralKeyAndKeyLengthValidation(t *testing.T) {
	t.Parallel()

	c1, err := newSnapshotPageTokenCodec(nil)
	if err != nil {
		t.Fatalf("newSnapshotPageTokenCodec(nil) #1: %v", err)
	}
	c2, err := newSnapshotPageTokenCodec(nil)
	if err != nil {
		t.Fatalf("newSnapshotPageTokenCodec(nil) #2: %v", err)
	}
	if len(c1.key) != 32 || len(c2.key) != 32 {
		t.Fatalf("ephemeral key sizes = (%d, %d), want (32, 32)", len(c1.key), len(c2.key))
	}
	if bytes.Equal(c1.key, c2.key) {
		t.Fatalf("two ephemeral CSPRNG keys unexpectedly matched")
	}

	// []byte{} is also treated as "no key supplied" -> ephemeral generation.
	c3, err := newSnapshotPageTokenCodec([]byte{})
	if err != nil {
		t.Fatalf("newSnapshotPageTokenCodec([]byte{}) #1: %v", err)
	}
	c4, err := newSnapshotPageTokenCodec([]byte{})
	if err != nil {
		t.Fatalf("newSnapshotPageTokenCodec([]byte{}) #2: %v", err)
	}
	if bytes.Equal(c3.key, c4.key) {
		t.Fatalf("two ephemeral keys from []byte{} unexpectedly matched")
	}

	// Non-zero wrong-length keys rejected uniformly (9, 16, 64).
	for _, sz := range []int{9, 16, 64} {
		if _, err := newSnapshotPageTokenCodec(bytes.Repeat([]byte{0x42}, sz)); err == nil {
			t.Fatalf("expected error for %d-byte key", sz)
		}
	}
}

func TestPageTokenCodec_SignVerifyAndAllResyncFailures(t *testing.T) {
	t.Parallel()
	key := bytes.Repeat([]byte{0x42}, 32)
	codec, err := newSnapshotPageTokenCodec(key)
	if err != nil {
		t.Fatalf("newSnapshotPageTokenCodec: %v", err)
	}

	tenantID := identity.SoloLocalTenantUUID
	otherTenantID := identity.PlatformTenantUUID
	op1 := mustTestOperatorID(t, "1000")
	op2 := mustTestOperatorID(t, "1001")
	run1 := mustTestUUIDv7(t, 1)
	run2 := mustTestUUIDv7(t, 2)
	node1 := mustTestUUIDv7(t, 10)
	issuedAtUs := int64(1_700_000_000_000_000)

	tok, err := codec.Sign(tenantID, op1, run1, 42, node1, issuedAtUs)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if strings.Contains(tok, "=") {
		t.Fatalf("token %q must use unpadded base64url", tok)
	}

	// Exact TTL boundary (120_000_000 us) succeeds.
	parsed, err := codec.Verify(tok, tenantID, op1, run1, issuedAtUs+snapshotPageTokenTTLUs)
	if err != nil {
		t.Fatalf("Verify at exact TTL boundary: %v", err)
	}
	if parsed.Version != 1 || parsed.BaseRunSeq != 42 || parsed.LastNodeID != node1 || parsed.IssuedAtUs != issuedAtUs {
		t.Fatalf("parsed token mismatch: %+v", parsed)
	}

	// base_run_seq == 0 is allowed (semantic: resume from the very first event).
	tokZero, err := codec.Sign(tenantID, op1, run1, 0, node1, issuedAtUs)
	if err != nil {
		t.Fatalf("Sign(base_run_seq=0): %v", err)
	}
	parsedZero, err := codec.Verify(tokZero, tenantID, op1, run1, issuedAtUs+1)
	if err != nil {
		t.Fatalf("Verify(base_run_seq=0): %v", err)
	}
	if parsedZero.BaseRunSeq != 0 {
		t.Fatalf("parsedZero.BaseRunSeq = %d, want 0", parsedZero.BaseRunSeq)
	}

	// base_run_seq < 0 rejected at Sign time.
	if _, err := codec.Sign(tenantID, op1, run1, -1, node1, issuedAtUs); err == nil {
		t.Fatal("Sign(base_run_seq=-1) unexpectedly succeeded")
	}

	// Expired by 1 microsecond -> ERROR_CODE_RESYNC_REQUIRED.
	_, expErr := codec.Verify(tok, tenantID, op1, run1, issuedAtUs+snapshotPageTokenTTLUs+1)
	assertResyncRequired(t, expErr, "expired")

	// Future issued_at_us > now_us -> ERROR_CODE_RESYNC_REQUIRED.
	_, futErr := codec.Verify(tok, tenantID, op1, run1, issuedAtUs-1)
	assertResyncRequired(t, futErr, "future issued_at_us")

	// Cross-tenant, cross-operator, cross-run -> ERROR_CODE_RESYNC_REQUIRED.
	_, crossTenantErr := codec.Verify(tok, otherTenantID, op1, run1, issuedAtUs+1)
	assertResyncRequired(t, crossTenantErr, "cross-tenant")
	_, crossOpErr := codec.Verify(tok, tenantID, op2, run1, issuedAtUs+1)
	assertResyncRequired(t, crossOpErr, "cross-operator")
	_, crossRunErr := codec.Verify(tok, tenantID, op1, run2, issuedAtUs+1)
	assertResyncRequired(t, crossRunErr, "cross-run")

	// Different server boot key -> ERROR_CODE_RESYNC_REQUIRED.
	otherCodec, err := newSnapshotPageTokenCodec(nil)
	if err != nil {
		t.Fatalf("otherCodec: %v", err)
	}
	_, wrongKeyErr := otherCodec.Verify(tok, tenantID, op1, run1, issuedAtUs+1)
	assertResyncRequired(t, wrongKeyErr, "different key")

	// Malformed base64 / padded / wrong length -> ERROR_CODE_RESYNC_REQUIRED.
	for name, bad := range map[string]string{
		"empty":        "",
		"bad_chars":    "not!valid!base64",
		"padded":       tok + "=",
		"truncated":    tok[:len(tok)-2],
		"extended":     tok + "AA",
		"noncanonical": "A",
	} {
		_, bErr := codec.Verify(bad, tenantID, op1, run1, issuedAtUs+1)
		assertResyncRequired(t, bErr, "malformed:"+name)
	}

	// Tampered payload bytes: every byte of every field must be MAC-protected.
	raw, err := base64.RawURLEncoding.Strict().DecodeString(tok)
	if err != nil {
		t.Fatalf("decode valid tok: %v", err)
	}
	for _, field := range []struct {
		name     string
		startIdx int
		endIdx   int
	}{
		{"version", 0, 1},
		{"base_run_seq", 1, 9},
		{"last_node_id", 9, 25},
		{"issued_at_us", 25, 33},
		{"mac", 33, 65},
	} {
		for idx := field.startIdx; idx < field.endIdx; idx++ {
			tampered := bytes.Clone(raw)
			tampered[idx] ^= 0xff
			_, tErr := codec.Verify(base64.RawURLEncoding.EncodeToString(tampered), tenantID, op1, run1, issuedAtUs+1)
			assertResyncRequired(t, tErr, fmt.Sprintf("tampered:%s:%d", field.name, idx))
		}
	}

	// Unsupported key_version even if validly MACed with key -> ERROR_CODE_RESYNC_REQUIRED.
	v2Buf := make([]byte, snapshotPageTokenSize)
	v2Buf[0] = 2
	binary.BigEndian.PutUint64(v2Buf[1:9], 42)
	rawNode := node1.Bytes()
	copy(v2Buf[9:25], rawNode[:])
	binary.BigEndian.PutUint64(v2Buf[25:33], uint64(issuedAtUs))
	copy(v2Buf[33:65], computeSnapshotPageTokenMAC(key, 2, tenantID, op1, run1, 42, node1, issuedAtUs))
	_, v2Err := codec.Verify(base64.RawURLEncoding.EncodeToString(v2Buf), tenantID, op1, run1, issuedAtUs+1)
	assertResyncRequired(t, v2Err, "unsupported version")

	// Nil last_node_id even if validly MACed -> ERROR_CODE_RESYNC_REQUIRED.
	nilNodeBuf := make([]byte, snapshotPageTokenSize)
	nilNodeBuf[0] = snapshotPageTokenVersion
	binary.BigEndian.PutUint64(nilNodeBuf[1:9], 42)
	binary.BigEndian.PutUint64(nilNodeBuf[25:33], uint64(issuedAtUs))
	var zeroUUID identity.BinaryUUID
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("1|" + tenantID.String() + "|" + op1.String() + "|" + run1.String() + "|42|" + zeroUUID.String() + "|1700000000000000"))
	copy(nilNodeBuf[33:65], mac.Sum(nil))
	_, nilNodeErr := codec.Verify(base64.RawURLEncoding.EncodeToString(nilNodeBuf), tenantID, op1, run1, issuedAtUs+1)
	assertResyncRequired(t, nilNodeErr, "nil last_node_id")
}
