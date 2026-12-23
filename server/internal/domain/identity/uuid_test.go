package identity_test

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // RFC 9562 UUIDv5 explicitly mandates SHA-1; test-only verification.
	"errors"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

func TestParseBinaryUUID(t *testing.T) {
	t.Parallel()

	valid := []struct {
		name    string
		input   string
		version int
	}{
		{name: "v4 variant 8", input: "550e8400-e29b-41d4-8716-446655440000", version: 4},
		{name: "v4 variant 9", input: "550e8400-e29b-41d4-9716-446655440000", version: 4},
		{name: "v4 variant a", input: "550e8400-e29b-41d4-a716-446655440000", version: 4},
		{name: "v4 variant b", input: "550e8400-e29b-41d4-b716-446655440000", version: 4},
		{name: "v5", input: "f324561a-d5b9-5253-bfe3-2312a96f006a", version: 5},
		{name: "v7", input: "018f4b2a-8c3d-7e91-8abc-1234567890ef", version: 7},
	}

	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := identity.ParseBinaryUUID(tc.input)
			if err != nil {
				t.Fatalf("ParseBinaryUUID(%q) unexpected error: %v", tc.input, err)
			}
			if got.String() != tc.input {
				t.Fatalf("String() = %q, want %q", got.String(), tc.input)
			}
			if got.Version() != tc.version {
				t.Fatalf("Version() = %d, want %d", got.Version(), tc.version)
			}
			if got.IsZero() {
				t.Fatal("IsZero() = true, want false")
			}
		})
	}

	invalid := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "local", input: "local"},
		{name: "slug solo-local", input: "solo-local"},
		{name: "slug platform", input: "platform"},
		{name: "nil uuid", input: "00000000-0000-0000-0000-000000000000"},
		{name: "max uuid", input: "ffffffff-ffff-ffff-ffff-ffffffffffff"},
		{name: "uppercase all", input: "550E8400-E29B-41D4-A716-446655440000"},
		{name: "uppercase single char", input: "550e8400-e29b-41d4-a716-44665544000A"},
		{name: "braces", input: "{550e8400-e29b-41d4-a716-446655440000}"},
		{name: "urn prefix", input: "urn:uuid:550e8400-e29b-41d4-a716-446655440000"},
		{name: "leading space", input: " 550e8400-e29b-41d4-a716-446655440000"},
		{name: "trailing space", input: "550e8400-e29b-41d4-a716-446655440000 "},
		{name: "no hyphens", input: "550e8400e29b41d4a716446655440000"},
		{name: "wrong hyphen position", input: "550e840-0e29b-41d4-a716-446655440000"},
		{name: "extra char", input: "550e8400-e29b-41d4-a716-4466554400000"},
		{name: "short", input: "550e8400-e29b-41d4-a716-44665544000"},
		{name: "non-hex char", input: "550e8400-e29b-41d4-a716-44665544000g"},
		{name: "version 0", input: "550e8400-e29b-01d4-a716-446655440000"},
		{name: "version 1", input: "550e8400-e29b-11d4-a716-446655440000"},
		{name: "version 2", input: "550e8400-e29b-21d4-a716-446655440000"},
		{name: "version 3", input: "550e8400-e29b-31d4-a716-446655440000"},
		{name: "version 6", input: "550e8400-e29b-61d4-a716-446655440000"},
		{name: "version 8", input: "550e8400-e29b-81d4-a716-446655440000"},
		{name: "version f", input: "550e8400-e29b-f1d4-a716-446655440000"},
		{name: "bad variant ncs 0", input: "550e8400-e29b-41d4-0716-446655440000"},
		{name: "bad variant ncs 7", input: "550e8400-e29b-41d4-7716-446655440000"},
		{name: "bad variant microsoft c", input: "550e8400-e29b-41d4-c716-446655440000"},
		{name: "bad variant future f", input: "550e8400-e29b-41d4-f716-446655440000"},
	}

	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := identity.ParseBinaryUUID(tc.input)
			if !errors.Is(err, identity.ErrInvalidUUID) {
				t.Fatalf("ParseBinaryUUID(%q) err = %v, want ErrInvalidUUID", tc.input, err)
			}
		})
	}
}

func TestBinaryUUIDFromBytes(t *testing.T) {
	t.Parallel()

	src := identity.ArchiteNamespaceUUID.Bytes()
	raw := append([]byte(nil), src[:]...)
	got, err := identity.BinaryUUIDFromBytes(raw)
	if err != nil {
		t.Fatalf("BinaryUUIDFromBytes valid failed: %v", err)
	}
	if got != identity.ArchiteNamespaceUUID {
		t.Fatalf("got %v, want %v", got, identity.ArchiteNamespaceUUID)
	}
	raw[0] ^= 0xff
	if got != identity.ArchiteNamespaceUUID {
		t.Fatal("mutating input slice mutated BinaryUUID")
	}

	for _, badLen := range [][]byte{nil, {}, make([]byte, 15), make([]byte, 17)} {
		if _, err := identity.BinaryUUIDFromBytes(badLen); !errors.Is(err, identity.ErrInvalidUUIDLength) {
			t.Fatalf("BinaryUUIDFromBytes(len=%d) err = %v, want ErrInvalidUUIDLength", len(badLen), err)
		}
	}

	nilBytes := make([]byte, 16)
	if _, err := identity.BinaryUUIDFromBytes(nilBytes); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("BinaryUUIDFromBytes(nilBytes) err = %v, want ErrInvalidUUID", err)
	}

	maxBytes := bytes.Repeat([]byte{0xff}, 16)
	if _, err := identity.BinaryUUIDFromBytes(maxBytes); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("BinaryUUIDFromBytes(maxBytes) err = %v, want ErrInvalidUUID", err)
	}

	v1Bytes := append([]byte(nil), src[:]...)
	v1Bytes[6] = (v1Bytes[6] & 0x0f) | 0x10
	if _, err := identity.BinaryUUIDFromBytes(v1Bytes); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("BinaryUUIDFromBytes(v1) err = %v, want ErrInvalidUUID", err)
	}

	// v4 and v7 must be accepted (positive cases, complementary to v5 above
	// and v1 rejection above).
	v4Bytes := append([]byte(nil), src[:]...)
	v4Bytes[6] = (v4Bytes[6] & 0x0f) | 0x40
	v4Bytes[8] = (v4Bytes[8] & 0x3f) | 0x80
	if _, err := identity.BinaryUUIDFromBytes(v4Bytes); err != nil {
		t.Fatalf("BinaryUUIDFromBytes(v4) err = %v, want nil", err)
	}

	v7Bytes := append([]byte(nil), src[:]...)
	v7Bytes[6] = (v7Bytes[6] & 0x0f) | 0x70
	v7Bytes[8] = (v7Bytes[8] & 0x3f) | 0x80
	if _, err := identity.BinaryUUIDFromBytes(v7Bytes); err != nil {
		t.Fatalf("BinaryUUIDFromBytes(v7) err = %v, want nil", err)
	}
}

func TestBinaryUUIDValueAndScan(t *testing.T) {
	t.Parallel()

	// Roundtrip valid BinaryUUID
	orig, err := identity.ParseBinaryUUID("018f4b2a-8c3d-7e91-8abc-1234567890ef")
	if err != nil {
		t.Fatalf("ParseBinaryUUID failed: %v", err)
	}
	val, err := orig.Value()
	if err != nil {
		t.Fatalf("Value() failed: %v", err)
	}
	blob, ok := val.([]byte)
	if !ok {
		t.Fatalf("Value() type = %T, want []byte", val)
	}
	if len(blob) != 16 {
		t.Fatalf("Value() len = %d, want 16", len(blob))
	}

	var scanned identity.BinaryUUID
	if err := scanned.Scan(blob); err != nil {
		t.Fatalf("Scan(blob) failed: %v", err)
	}
	if scanned != orig {
		t.Fatalf("scanned = %v, want %v", scanned, orig)
	}

	// Value() returns a fresh copy: mutating the returned slice must not
	// affect the original BinaryUUID.
	orig0 := orig[0]
	blob[0] ^= 0xff
	if orig[0] != orig0 {
		t.Fatal("mutating Value() output affected original")
	}

	// Zero Value() fails closed
	var zero identity.BinaryUUID
	if _, err := zero.Value(); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("zero.Value() err = %v, want ErrInvalidUUID", err)
	}

	// Scan error cases
	var nilPtr *identity.BinaryUUID
	if err := nilPtr.Scan(orig[:]); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("nil.Scan() err = %v, want ErrInvalidUUID", err)
	}
	if err := scanned.Scan(nil); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("Scan(nil) err = %v, want ErrInvalidUUID", err)
	}
	for _, badType := range []any{orig.String(), int64(42), true, 3.14} {
		if err := scanned.Scan(badType); !errors.Is(err, identity.ErrInvalidUUIDType) {
			t.Fatalf("Scan(%T) err = %v, want ErrInvalidUUIDType", badType, err)
		}
	}
	for _, badLen := range [][]byte{{}, make([]byte, 15), make([]byte, 17)} {
		if err := scanned.Scan(badLen); !errors.Is(err, identity.ErrInvalidUUIDLength) {
			t.Fatalf("Scan(len=%d) err = %v, want ErrInvalidUUIDLength", len(badLen), err)
		}
	}
}

func TestBinaryUUIDHelpersAndText(t *testing.T) {
	t.Parallel()

	u := identity.ArchiteNamespaceUUID
	text, err := u.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText() failed: %v", err)
	}
	if string(text) != "f324561a-d5b9-5253-bfe3-2312a96f006a" {
		t.Fatalf("MarshalText() = %q", string(text))
	}

	var parsed identity.BinaryUUID
	if err := parsed.UnmarshalText(text); err != nil {
		t.Fatalf("UnmarshalText() failed: %v", err)
	}
	if parsed != u {
		t.Fatalf("UnmarshalText() = %v, want %v", parsed, u)
	}

	if err := parsed.UnmarshalText([]byte("F324561A-D5B9-5253-BFE3-2312A96F006A")); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("UnmarshalText(uppercase) err = %v, want ErrInvalidUUID", err)
	}

	var nilPtr *identity.BinaryUUID
	if err := nilPtr.UnmarshalText(text); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("nil.UnmarshalText() err = %v, want ErrInvalidUUID", err)
	}

	var zero identity.BinaryUUID
	if !zero.IsZero() {
		t.Fatal("zero.IsZero() = false, want true")
	}
	if zero.String() != "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("zero.String() = %q", zero.String())
	}

	// MarshalText on zero UUID: pin the contract explicitly.
	// If the impl rejects zero, expect ErrInvalidUUID; if it serialises,
	// expect the canonical nil UUID string.
	zeroText, err := zero.MarshalText()
	if err != nil {
		if !errors.Is(err, identity.ErrInvalidUUID) {
			t.Fatalf("zero.MarshalText() err = %v, want nil or ErrInvalidUUID", err)
		}
	} else if string(zeroText) != "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("zero.MarshalText() = %q, want canonical nil UUID string", string(zeroText))
	}

	// UnmarshalText invalid inputs in isolation (independent of ParseBinaryUUID).
	badTexts := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "short", input: "550e8400-e29b-41d4-a716-44665544000"},
		{name: "long", input: "550e8400-e29b-41d4-a716-4466554400000"},
		{name: "no hyphens", input: "550e8400e29b41d4a716446655440000"},
		{name: "non-hex", input: "550e8400-e29b-41d4-a716-44665544000g"},
	}
	for _, tc := range badTexts {
		t.Run("UnmarshalText/"+tc.name, func(t *testing.T) {
			var dst identity.BinaryUUID
			if err := dst.UnmarshalText([]byte(tc.input)); !errors.Is(err, identity.ErrInvalidUUID) {
				t.Fatalf("UnmarshalText(%q) err = %v, want ErrInvalidUUID", tc.input, err)
			}
		})
	}
}

func TestFrozenUUIDv5Derivation(t *testing.T) {
	t.Parallel()

	// Standard RFC 9562 URL namespace: 6ba7b811-9dad-11d1-80b4-00c04fd430c8
	urlNS := [16]byte{
		0x6b, 0xa7, 0xb8, 0x11,
		0x9d, 0xad, 0x11, 0xd1,
		0x80, 0xb4, 0x00, 0xc0,
		0x4f, 0xd4, 0x30, 0xc8,
	}

	deriveV5 := func(ns [16]byte, name string) identity.BinaryUUID {
		h := sha1.New() //nolint:gosec // RFC 9562 UUIDv5 test vector check
		h.Write(ns[:])
		h.Write([]byte(name))
		sum := h.Sum(nil)

		var out identity.BinaryUUID
		copy(out[:], sum[:16])
		out[6] = (out[6] & 0x0f) | 0x50 // version 5
		out[8] = (out[8] & 0x3f) | 0x80 // variant 10xx
		return out
	}

	wantArchiteNS := deriveV5(urlNS, "https://archite.os/ns")
	if identity.ArchiteNamespaceUUID != wantArchiteNS {
		t.Fatalf("ArchiteNamespaceUUID = %s, want %s", identity.ArchiteNamespaceUUID, wantArchiteNS)
	}
	if identity.ArchiteNamespaceUUID.String() != "f324561a-d5b9-5253-bfe3-2312a96f006a" {
		t.Fatalf("ArchiteNamespaceUUID.String() = %s", identity.ArchiteNamespaceUUID)
	}

	wantPlatform := deriveV5(identity.ArchiteNamespaceUUID.Bytes(), "tenant:platform")
	if identity.PlatformTenantUUID.BinaryUUID() != wantPlatform {
		t.Fatalf("PlatformTenantUUID = %s, want %s", identity.PlatformTenantUUID, wantPlatform)
	}
	if identity.PlatformTenantUUID.String() != "b27fefe9-d750-5e93-8ff0-c27265874874" {
		t.Fatalf("PlatformTenantUUID.String() = %s", identity.PlatformTenantUUID)
	}

	wantSoloLocal := deriveV5(identity.ArchiteNamespaceUUID.Bytes(), "tenant:solo-local")
	if identity.SoloLocalTenantUUID.BinaryUUID() != wantSoloLocal {
		t.Fatalf("SoloLocalTenantUUID = %s, want %s", identity.SoloLocalTenantUUID, wantSoloLocal)
	}
	if identity.SoloLocalTenantUUID.String() != "928f8f3e-4501-5b6d-bcf6-88cd659bad83" {
		t.Fatalf("SoloLocalTenantUUID.String() = %s", identity.SoloLocalTenantUUID)
	}

	for _, id := range []identity.BinaryUUID{
		identity.ArchiteNamespaceUUID,
		identity.PlatformTenantUUID.BinaryUUID(),
		identity.SoloLocalTenantUUID.BinaryUUID(),
	} {
		if err := id.Validate(); err != nil {
			t.Fatalf("frozen UUID %s failed Validate(): %v", id, err)
		}
		if id.Version() != 5 {
			t.Fatalf("frozen UUID %s Version() = %d, want 5", id, id.Version())
		}
	}
}

func TestNewUUIDv5(t *testing.T) {
	t.Parallel()

	if got := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "tenant:platform"); got != identity.PlatformTenantUUID.BinaryUUID() {
		t.Fatalf("NewUUIDv5(platform) = %s, want %s", got, identity.PlatformTenantUUID)
	}
	if got := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "tenant:solo-local"); got != identity.SoloLocalTenantUUID.BinaryUUID() {
		t.Fatalf("NewUUIDv5(solo-local) = %s, want %s", got, identity.SoloLocalTenantUUID)
	}

	// RFC 9562 DNS namespace vector: SHA-1(DNS + "www.example.com") -> 2ed6657d-e927-568b-95e1-2665a8aea6a2.
	dnsNS := identity.BinaryUUID{
		0x6b, 0xa7, 0xb8, 0x10,
		0x9d, 0xad, 0x11, 0xd1,
		0x80, 0xb4, 0x00, 0xc0,
		0x4f, 0xd4, 0x30, 0xc8,
	}
	gotDNS := identity.NewUUIDv5(dnsNS, "www.example.com")
	if gotDNS.String() != "2ed6657d-e927-568b-95e1-2665a8aea6a2" {
		t.Fatalf("NewUUIDv5(DNS, www.example.com) = %s, want 2ed6657d-e927-568b-95e1-2665a8aea6a2", gotDNS)
	}
	if err := gotDNS.Validate(); err != nil {
		t.Fatalf("NewUUIDv5 Validate(): %v", err)
	}
	if gotDNS.Version() != 5 {
		t.Fatalf("Version() = %d, want 5", gotDNS.Version())
	}

	a := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "solo-operator:1000")
	b := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "solo-operator:1000")
	c := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "solo-operator:1001")
	if a != b {
		t.Fatalf("NewUUIDv5 not deterministic: %s != %s", a, b)
	}
	if a == c {
		t.Fatalf("NewUUIDv5 collision on distinct names: %s", a)
	}
	// Different namespaces must produce different UUIDs for the same name.
	customNS := identity.BinaryUUID{
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
		0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10,
	}
	e := identity.NewUUIDv5(customNS, "solo-operator:1000")
	if a == e {
		t.Fatalf("NewUUIDv5 collision across distinct namespaces: %s (ns ignored?)", a)
	}
}

func TestNewUUIDv7(t *testing.T) {
	t.Parallel()

	const count = 1000
	seen := make(map[identity.BinaryUUID]struct{}, count)
	beforeMs := time.Now().UTC().UnixMilli()

	for range count {
		u, err := identity.NewUUIDv7()
		if err != nil {
			t.Fatalf("NewUUIDv7() unexpected error: %v", err)
		}
		if err := u.Validate(); err != nil {
			t.Fatalf("NewUUIDv7() failed Validate(): %v", err)
		}
		if u.Version() != 7 {
			t.Fatalf("Version() = %d, want 7", u.Version())
		}
		if (u[8] & 0xc0) != 0x80 {
			t.Fatalf("variant bits = 0x%02x, want 10xx (0x80 mask)", u[8]&0xc0)
		}
		parsed, err := identity.ParseBinaryUUID(u.String())
		if err != nil {
			t.Fatalf("ParseBinaryUUID(%q) unexpected error: %v", u.String(), err)
		}
		if parsed != u {
			t.Fatalf("round-trip mismatch: got %v, want %v", parsed, u)
		}
		if _, dup := seen[u]; dup {
			t.Fatalf("duplicate UUIDv7 generated: %s", u)
		}
		seen[u] = struct{}{}
	}

	afterMs := time.Now().UTC().UnixMilli()
	for u := range seen {
		ms := decodeUUIDv7Millis(u)
		if ms < beforeMs || ms > afterMs {
			t.Fatalf("encoded ms %d outside [%d, %d] (UUID %s)", ms, beforeMs, afterMs, u)
		}
	}
}

func TestNewUUIDv7At(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		ts   time.Time
		ms   int64
	}{
		{name: "epoch_zero", ts: time.UnixMilli(0).UTC(), ms: 0},
		{name: "sample_2024", ts: time.UnixMilli(1715000000123).UTC(), ms: 1715000000123},
		{name: "max_48bit", ts: time.UnixMilli((int64(1) << 48) - 1).UTC(), ms: (int64(1) << 48) - 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			u, err := identity.NewUUIDv7At(tc.ts)
			if err != nil {
				t.Fatalf("NewUUIDv7At(%d) unexpected error: %v", tc.ms, err)
			}
			if err := u.Validate(); err != nil {
				t.Fatalf("Validate() unexpected error: %v", err)
			}
			if u.Version() != 7 {
				t.Fatalf("Version() = %d, want 7", u.Version())
			}
			if (u[8] & 0xc0) != 0x80 {
				t.Fatalf("variant bits = 0x%02x, want 0x80", u[8]&0xc0)
			}
			if gotMs := decodeUUIDv7Millis(u); gotMs != tc.ms {
				t.Fatalf("decoded ms = %d, want %d", gotMs, tc.ms)
			}
		})
	}

	// Lexicographical byte ordering follows millisecond timestamp.
	u1, err := identity.NewUUIDv7At(time.UnixMilli(1715000000100).UTC())
	if err != nil {
		t.Fatalf("NewUUIDv7At(u1): %v", err)
	}
	u2, err := identity.NewUUIDv7At(time.UnixMilli(1715000000101).UTC())
	if err != nil {
		t.Fatalf("NewUUIDv7At(u2): %v", err)
	}
	if bytes.Compare(u1[:], u2[:]) >= 0 {
		t.Fatalf("expected u1 (%s) < u2 (%s)", u1, u2)
	}

	for _, bad := range []time.Time{
		time.UnixMilli(-1).UTC(),
		time.UnixMilli(int64(1) << 48).UTC(),
	} {
		if _, err := identity.NewUUIDv7At(bad); !errors.Is(err, identity.ErrInvalidUUID) {
			t.Fatalf("NewUUIDv7At(%v) err = %v, want ErrInvalidUUID", bad, err)
		}
	}
}

func decodeUUIDv7Millis(u identity.BinaryUUID) int64 {
	return (int64(u[0]) << 40) |
		(int64(u[1]) << 32) |
		(int64(u[2]) << 24) |
		(int64(u[3]) << 16) |
		(int64(u[4]) << 8) |
		int64(u[5])
}
