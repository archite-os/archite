package identity_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

func TestParseTenantIDAndOperatorID(t *testing.T) {
	t.Parallel()

	valid := []string{
		"550e8400-e29b-41d4-a716-446655440000", // v4
		"b27fefe9-d750-5e93-8ff0-c27265874874", // v5
		"018f4b2a-8c3d-7e91-8abc-1234567890ef", // v7
	}

	for _, s := range valid {
		tid, err := identity.ParseTenantID(s)
		if err != nil {
			t.Fatalf("ParseTenantID(%q) unexpected error: %v", s, err)
		}
		if tid.String() != s {
			t.Fatalf("TenantID.String() = %q, want %q", tid.String(), s)
		}

		oid, err := identity.ParseOperatorID(s)
		if err != nil {
			t.Fatalf("ParseOperatorID(%q) unexpected error: %v", s, err)
		}
		if oid.String() != s {
			t.Fatalf("OperatorID.String() = %q, want %q", oid.String(), s)
		}
	}

	invalid := []string{
		"",
		"local",
		"platform",
		"solo-local",
		"00000000-0000-0000-0000-000000000000",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
		"550E8400-E29B-41D4-A716-446655440000",
		"{550e8400-e29b-41d4-a716-446655440000}",
		"urn:uuid:550e8400-e29b-41d4-a716-446655440000",
		"550e8400-e29b-11d4-a716-446655440000", // v1
		"550e8400-e29b-21d4-a716-446655440000", // v2
		"550e8400-e29b-31d4-a716-446655440000", // v3
		"550e8400-e29b-61d4-a716-446655440000", // v6
		"550e8400-e29b-81d4-a716-446655440000", // v8
		"550e8400-e29b-41d4-0716-446655440000", // bad variant
		"550e8400-e29b-41d4-c716-446655440000", // bad variant
	}

	for _, s := range invalid {
		if _, err := identity.ParseTenantID(s); !errors.Is(err, identity.ErrInvalidUUID) {
			t.Fatalf("ParseTenantID(%q) err = %v, want ErrInvalidUUID", s, err)
		}
		if _, err := identity.ParseOperatorID(s); !errors.Is(err, identity.ErrInvalidUUID) {
			t.Fatalf("ParseOperatorID(%q) err = %v, want ErrInvalidUUID", s, err)
		}
	}
}

func TestFromBytesTenantIDAndOperatorID(t *testing.T) {
	t.Parallel()

	validBytes := identity.PlatformTenantUUID.Bytes()
	tid, err := identity.TenantIDFromBytes(validBytes[:])
	if err != nil {
		t.Fatalf("TenantIDFromBytes valid failed: %v", err)
	}
	if tid != identity.PlatformTenantUUID {
		t.Fatalf("got %v, want %v", tid, identity.PlatformTenantUUID)
	}

	oid, err := identity.OperatorIDFromBytes(validBytes[:])
	if err != nil {
		t.Fatalf("OperatorIDFromBytes valid failed: %v", err)
	}
	if oid.BinaryUUID() != identity.PlatformTenantUUID.BinaryUUID() {
		t.Fatalf("got %v, want %v", oid, identity.PlatformTenantUUID)
	}

	for _, badLen := range [][]byte{nil, make([]byte, 15), make([]byte, 17)} {
		if _, err := identity.TenantIDFromBytes(badLen); !errors.Is(err, identity.ErrInvalidUUIDLength) {
			t.Fatalf("TenantIDFromBytes(len=%d) err = %v, want ErrInvalidUUIDLength", len(badLen), err)
		}
		if _, err := identity.OperatorIDFromBytes(badLen); !errors.Is(err, identity.ErrInvalidUUIDLength) {
			t.Fatalf("OperatorIDFromBytes(len=%d) err = %v, want ErrInvalidUUIDLength", len(badLen), err)
		}
	}

	nilBytes := make([]byte, 16)
	if _, err := identity.TenantIDFromBytes(nilBytes); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("TenantIDFromBytes(nilBytes) err = %v, want ErrInvalidUUID", err)
	}
	if _, err := identity.OperatorIDFromBytes(nilBytes); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("OperatorIDFromBytes(nilBytes) err = %v, want ErrInvalidUUID", err)
	}

	// v4 and v7 must be accepted (positive cases, complementary to v5 above
	// and the nil/v1 rejections).
	for _, version := range []struct {
		name string
		byte byte
	}{
		{name: "v4", byte: 0x40},
		{name: "v7", byte: 0x70},
	} {
		t.Run(version.name, func(t *testing.T) {
			raw := append([]byte(nil), validBytes[:]...)
			raw[6] = (raw[6] & 0x0f) | version.byte
			raw[8] = (raw[8] & 0x3f) | 0x80

			if _, err := identity.TenantIDFromBytes(raw); err != nil {
				t.Fatalf("TenantIDFromBytes(%s) err = %v, want nil", version.name, err)
			}
			if _, err := identity.OperatorIDFromBytes(raw); err != nil {
				t.Fatalf("OperatorIDFromBytes(%s) err = %v, want nil", version.name, err)
			}
		})
	}
}

func TestTenantIDAndOperatorIDValueScan(t *testing.T) {
	t.Parallel()

	origTenant := identity.SoloLocalTenantUUID
	tVal, err := origTenant.Value()
	if err != nil {
		t.Fatalf("TenantID.Value() failed: %v", err)
	}
	tBlob, ok := tVal.([]byte)
	if !ok || len(tBlob) != 16 {
		t.Fatalf("TenantID.Value() = %T (len %d), want []byte(16)", tVal, len(tBlob))
	}

	var scannedTenant identity.TenantID
	if err := scannedTenant.Scan(tBlob); err != nil {
		t.Fatalf("TenantID.Scan(blob) failed: %v", err)
	}
	if scannedTenant != origTenant {
		t.Fatalf("scannedTenant = %v, want %v", scannedTenant, origTenant)
	}

	origOp, err := identity.ParseOperatorID("018f4b2a-8c3d-7e91-8abc-1234567890ef")
	if err != nil {
		t.Fatalf("ParseOperatorID failed: %v", err)
	}
	oVal, err := origOp.Value()
	if err != nil {
		t.Fatalf("OperatorID.Value() failed: %v", err)
	}
	var scannedOp identity.OperatorID
	if err := scannedOp.Scan(oVal); err != nil {
		t.Fatalf("OperatorID.Scan(blob) failed: %v", err)
	}
	if scannedOp != origOp {
		t.Fatalf("scannedOp = %v, want %v", scannedOp, origOp)
	}

	// Zero values fail closed on Value()
	var zeroT identity.TenantID
	if _, err := zeroT.Value(); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("zero TenantID.Value() err = %v, want ErrInvalidUUID", err)
	}
	var zeroO identity.OperatorID
	if _, err := zeroO.Value(); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("zero OperatorID.Value() err = %v, want ErrInvalidUUID", err)
	}

	// Scan fail-closed cases must preserve existing value on error
	v1Blob := append([]byte(nil), tBlob...)
	v1Blob[6] = (v1Blob[6] & 0x0f) | 0x10
	invalidUUIDBlobs := [][]byte{
		make([]byte, 16),                 // Nil
		bytes.Repeat([]byte{0xff}, 16),   // Max
		v1Blob,                           // v1
	}

	for _, b := range invalidUUIDBlobs {
		if err := scannedTenant.Scan(b); !errors.Is(err, identity.ErrInvalidUUID) {
			t.Fatalf("TenantID.Scan(invalid 16B) err = %v, want ErrInvalidUUID", err)
		}
		if scannedTenant != origTenant {
			t.Fatal("TenantID mutated on failed Scan")
		}
		if err := scannedOp.Scan(b); !errors.Is(err, identity.ErrInvalidUUID) {
			t.Fatalf("OperatorID.Scan(invalid 16B) err = %v, want ErrInvalidUUID", err)
		}
		if scannedOp != origOp {
			t.Fatal("OperatorID mutated on failed Scan")
		}
	}

	// Value() must return a fresh copy: mutating the returned slice must not
	// affect the original.
	origSolo0 := origTenant.Bytes()[0]
	tBlob[0] ^= 0xff
	if origTenant.Bytes()[0] != origSolo0 {
		t.Fatal("mutating TenantID.Value() output affected original")
	}

	for _, badType := range []any{origTenant.String(), int64(42), true, 3.14} {
		if err := scannedTenant.Scan(badType); !errors.Is(err, identity.ErrInvalidUUIDType) {
			t.Fatalf("TenantID.Scan(%T) err = %v, want ErrInvalidUUIDType", badType, err)
		}
		if err := scannedOp.Scan(badType); !errors.Is(err, identity.ErrInvalidUUIDType) {
			t.Fatalf("OperatorID.Scan(%T) err = %v, want ErrInvalidUUIDType", badType, err)
		}
	}
	if err := scannedTenant.Scan(make([]byte, 15)); !errors.Is(err, identity.ErrInvalidUUIDLength) {
		t.Fatalf("TenantID.Scan(15B) err = %v, want ErrInvalidUUIDLength", err)
	}
	if err := scannedOp.Scan(make([]byte, 17)); !errors.Is(err, identity.ErrInvalidUUIDLength) {
		t.Fatalf("OperatorID.Scan(17B) err = %v, want ErrInvalidUUIDLength", err)
	}
	if err := scannedTenant.Scan(nil); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("TenantID.Scan(nil) err = %v, want ErrInvalidUUID", err)
	}
	if err := scannedOp.Scan(nil); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("OperatorID.Scan(nil) err = %v, want ErrInvalidUUID", err)
	}

	var nilT *identity.TenantID
	if err := nilT.Scan(tBlob); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("nil TenantID.Scan() err = %v, want ErrInvalidUUID", err)
	}
	var nilO *identity.OperatorID
	if err := nilO.Scan(oVal); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("nil OperatorID.Scan() err = %v, want ErrInvalidUUID", err)
	}
}

func TestTenantIDAndOperatorIDMethodsAndText(t *testing.T) {
	t.Parallel()

	if identity.PlatformTenantUUID.IsZero() || identity.SoloLocalTenantUUID.IsZero() {
		t.Fatal("frozen tenant UUIDs must not be zero")
	}
	if identity.PlatformTenantUUID == identity.SoloLocalTenantUUID {
		t.Fatal("PlatformTenantUUID and SoloLocalTenantUUID must be distinct")
	}

	tText, err := identity.PlatformTenantUUID.MarshalText()
	if err != nil {
		t.Fatalf("TenantID.MarshalText() failed: %v", err)
	}
	var tUnmarshaled identity.TenantID
	if err := tUnmarshaled.UnmarshalText(tText); err != nil {
		t.Fatalf("TenantID.UnmarshalText() failed: %v", err)
	}
	if tUnmarshaled != identity.PlatformTenantUUID {
		t.Fatalf("got %v, want %v", tUnmarshaled, identity.PlatformTenantUUID)
	}

	op, err := identity.ParseOperatorID("550e8400-e29b-41d4-a716-446655440000")
	if err != nil {
		t.Fatalf("ParseOperatorID failed: %v", err)
	}
	if op.IsZero() {
		t.Fatal("op.IsZero() = true, want false")
	}
	if op.Bytes() != op.BinaryUUID().Bytes() {
		t.Fatal("OperatorID.Bytes() mismatch")
	}
	oText, err := op.MarshalText()
	if err != nil {
		t.Fatalf("OperatorID.MarshalText() failed: %v", err)
	}
	var oUnmarshaled identity.OperatorID
	if err := oUnmarshaled.UnmarshalText(oText); err != nil {
		t.Fatalf("OperatorID.UnmarshalText() failed: %v", err)
	}
	if oUnmarshaled != op {
		t.Fatalf("got %v, want %v", oUnmarshaled, op)
	}

	var nilT *identity.TenantID
	if err := nilT.UnmarshalText(tText); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("nil TenantID.UnmarshalText() err = %v, want ErrInvalidUUID", err)
	}
	var nilO *identity.OperatorID
	if err := nilO.UnmarshalText(oText); !errors.Is(err, identity.ErrInvalidUUID) {
		t.Fatalf("nil OperatorID.UnmarshalText() err = %v, want ErrInvalidUUID", err)
	}

	var zeroT identity.TenantID
	if !zeroT.IsZero() {
		t.Fatal("zero TenantID.IsZero() = false")
	}
	var zeroO identity.OperatorID
	if !zeroO.IsZero() {
		t.Fatal("zero OperatorID.IsZero() = false")
	}

	// UnmarshalText error cases in isolation: uppercase, malformed, empty, length.
	badTexts := []struct {
		name  string
		input string
	}{
		{name: "empty", input: ""},
		{name: "uppercase", input: "B27FEFE9-D750-5E93-8FF0-C27265874874"},
		{name: "short", input: "b27fefe9-d750-5e93-8ff0-c2726587487"},
		{name: "long", input: "b27fefe9-d750-5e93-8ff0-c272658748740"},
		{name: "no hyphens", input: "b27fefe9d7505e938ff0c27265874874"},
		{name: "non-hex", input: "b27fefe9-d750-5e93-8ff0-c2726587487g"},
	}
	for _, tc := range badTexts {
		t.Run("TenantID.UnmarshalText/"+tc.name, func(t *testing.T) {
			var dst identity.TenantID
			if err := dst.UnmarshalText([]byte(tc.input)); !errors.Is(err, identity.ErrInvalidUUID) {
				t.Fatalf("TenantID.UnmarshalText(%q) err = %v, want ErrInvalidUUID", tc.input, err)
			}
		})
		t.Run("OperatorID.UnmarshalText/"+tc.name, func(t *testing.T) {
			var dst identity.OperatorID
			if err := dst.UnmarshalText([]byte(tc.input)); !errors.Is(err, identity.ErrInvalidUUID) {
				t.Fatalf("OperatorID.UnmarshalText(%q) err = %v, want ErrInvalidUUID", tc.input, err)
			}
		})
	}
}
