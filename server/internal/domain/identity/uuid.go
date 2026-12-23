// Package identity defines RFC 9562 UUID primitives and typed domain identifiers.
package identity

import (
	"crypto/rand"
	"crypto/sha1" //nolint:gosec // RFC 9562 UUIDv5 mandates SHA-1.
	"database/sql"
	"database/sql/driver"
	"encoding"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrInvalidUUID indicates a malformed, Nil, Max, or unsupported-version/variant RFC 9562 UUID.
	ErrInvalidUUID = errors.New("invalid RFC 9562 UUID")
	// ErrInvalidUUIDType indicates a non-BLOB SQL value was scanned into a BinaryUUID.
	ErrInvalidUUIDType = errors.New("uuid must be stored as SQLite BLOB, not TEXT or other type")
	// ErrInvalidUUIDLength indicates a BLOB with length other than 16 bytes was provided.
	ErrInvalidUUIDLength = errors.New("uuid BLOB must be exactly 16 bytes")
)

// ArchiteNamespaceUUID is the frozen RFC 9562 UUIDv5 namespace for Archite
// derived from the standard URL namespace and "https://archite.os/ns".
var ArchiteNamespaceUUID = BinaryUUID{
	0xf3, 0x24, 0x56, 0x1a,
	0xd5, 0xb9, 0x52, 0x53,
	0xbf, 0xe3, 0x23, 0x12,
	0xa9, 0x6f, 0x00, 0x6a,
}

var maxBinaryUUID = BinaryUUID{
	0xff, 0xff, 0xff, 0xff,
	0xff, 0xff, 0xff, 0xff,
	0xff, 0xff, 0xff, 0xff,
	0xff, 0xff, 0xff, 0xff,
}

// BinaryUUID is a 16-byte big-endian RFC 9562 UUID stored as a SQLite BLOB.
type BinaryUUID [16]byte

// NewUUIDv5 derives an RFC 9562 UUIDv5 from namespace and name using SHA-1.
func NewUUIDv5(namespace BinaryUUID, name string) BinaryUUID {
	h := sha1.New() //nolint:gosec // RFC 9562 UUIDv5 mandates SHA-1.
	h.Write(namespace[:])
	h.Write([]byte(name))
	sum := h.Sum(nil)

	var u BinaryUUID
	copy(u[:], sum[:16])
	u[6] = (u[6] & 0x0f) | 0x50
	u[8] = (u[8] & 0x3f) | 0x80
	return u
}

var (
	_ sql.Scanner             = (*BinaryUUID)(nil)
	_ driver.Valuer           = BinaryUUID{}
	_ encoding.TextMarshaler  = BinaryUUID{}
	_ encoding.TextUnmarshaler = (*BinaryUUID)(nil)
	_ fmt.Stringer            = BinaryUUID{}
)

// NewUUIDv7 generates an RFC 9562 UUIDv7 using current UTC time and crypto/rand.
func NewUUIDv7() (BinaryUUID, error) {
	return NewUUIDv7At(time.Now().UTC())
}

// NewUUIDv7At generates an RFC 9562 UUIDv7 encoding the 48-bit Unix ms timestamp of now.
func NewUUIDv7At(now time.Time) (BinaryUUID, error) {
	ms := now.UnixMilli()
	const maxUUIDv7Millis = int64(1)<<48 - 1
	if ms < 0 || ms > maxUUIDv7Millis {
		return BinaryUUID{}, fmt.Errorf("%w: timestamp out of 48-bit UUIDv7 range", ErrInvalidUUID)
	}

	var u BinaryUUID
	if _, err := rand.Read(u[6:]); err != nil {
		return BinaryUUID{}, fmt.Errorf("read UUIDv7 randomness: %w", err)
	}

	u[0] = byte((ms >> 40) & 0xff)
	u[1] = byte((ms >> 32) & 0xff)
	u[2] = byte((ms >> 24) & 0xff)
	u[3] = byte((ms >> 16) & 0xff)
	u[4] = byte((ms >> 8) & 0xff)
	u[5] = byte(ms & 0xff)
	u[6] = (u[6] & 0x0f) | 0x70
	u[8] = (u[8] & 0x3f) | 0x80

	if err := u.Validate(); err != nil {
		return BinaryUUID{}, err
	}
	return u, nil
}

// ParseBinaryUUID parses a strict lowercase 36-character hyphenated RFC 9562 UUID
// with version in {4, 5, 7}, RFC 9562 variant (10xx), and non-Nil/non-Max value.
func ParseBinaryUUID(s string) (BinaryUUID, error) {
	if len(s) != 36 {
		return BinaryUUID{}, ErrInvalidUUID
	}
	if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return BinaryUUID{}, ErrInvalidUUID
	}

	var u BinaryUUID
	pos := 0
	for i := 0; i < 16; i++ {
		if pos == 8 || pos == 13 || pos == 18 || pos == 23 {
			pos++
		}
		b, ok := parseLowerHexByte(s[pos], s[pos+1])
		if !ok {
			return BinaryUUID{}, ErrInvalidUUID
		}
		u[i] = b
		pos += 2
	}

	if err := u.Validate(); err != nil {
		return BinaryUUID{}, err
	}
	return u, nil
}

// BinaryUUIDFromBytes validates a 16-byte slice and returns a BinaryUUID.
func BinaryUUIDFromBytes(b []byte) (BinaryUUID, error) {
	if len(b) != 16 {
		return BinaryUUID{}, ErrInvalidUUIDLength
	}
	var u BinaryUUID
	copy(u[:], b)
	if err := u.Validate(); err != nil {
		return BinaryUUID{}, err
	}
	return u, nil
}

// Validate checks that u is non-Nil, non-Max, has RFC 9562 variant 10xx,
// and has version 4, 5, or 7.
func (u BinaryUUID) Validate() error {
	if u.IsZero() || u == maxBinaryUUID {
		return ErrInvalidUUID
	}
	if (u[8] & 0xc0) != 0x80 {
		return ErrInvalidUUID
	}
	switch u.Version() {
	case 4, 5, 7:
		return nil
	default:
		return ErrInvalidUUID
	}
}

// Scan implements sql.Scanner, requiring a 16-byte []byte BLOB value.
func (u *BinaryUUID) Scan(src any) error {
	if u == nil || src == nil {
		return ErrInvalidUUID
	}
	b, ok := src.([]byte)
	if !ok {
		return ErrInvalidUUIDType
	}
	if len(b) != 16 {
		return ErrInvalidUUIDLength
	}
	copy(u[:], b)
	return nil
}

// Value implements driver.Valuer, returning a fresh 16-byte []byte copy for SQLite BLOB binding.
func (u BinaryUUID) Value() (driver.Value, error) {
	if u.IsZero() {
		return nil, ErrInvalidUUID
	}
	b := make([]byte, 16)
	copy(b, u[:])
	return b, nil
}

// String formats u as a canonical lowercase 36-character hyphenated UUID string.
func (u BinaryUUID) String() string {
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], u[10:16])
	return string(buf[:])
}

// Bytes returns a copy of the underlying 16-byte array.
func (u BinaryUUID) Bytes() [16]byte {
	return u
}

// IsZero reports whether u is the all-zero Nil UUID.
func (u BinaryUUID) IsZero() bool {
	return u == BinaryUUID{}
}

// Version returns the RFC 9562 UUID version nibble.
func (u BinaryUUID) Version() int {
	return int(u[6] >> 4)
}

// MarshalText implements encoding.TextMarshaler.
func (u BinaryUUID) MarshalText() ([]byte, error) {
	return []byte(u.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler using strict ParseBinaryUUID rules.
func (u *BinaryUUID) UnmarshalText(text []byte) error {
	if u == nil {
		return ErrInvalidUUID
	}
	parsed, err := ParseBinaryUUID(string(text))
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}

func parseLowerHexByte(hi, lo byte) (byte, bool) {
	h, ok := parseLowerHexNibble(hi)
	if !ok {
		return 0, false
	}
	l, ok := parseLowerHexNibble(lo)
	if !ok {
		return 0, false
	}
	return (h << 4) | l, true
}

func parseLowerHexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	default:
		return 0, false
	}
}
