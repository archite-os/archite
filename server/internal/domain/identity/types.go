package identity

import (
	"database/sql"
	"database/sql/driver"
	"encoding"
	"fmt"
)

// PlatformTenantUUID is the frozen system platform tenant identifier
// (UUIDv5 of ArchiteNamespaceUUID + "tenant:platform").
var PlatformTenantUUID = TenantID{
	id: BinaryUUID{
		0xb2, 0x7f, 0xef, 0xe9,
		0xd7, 0x50, 0x5e, 0x93,
		0x8f, 0xf0, 0xc2, 0x72,
		0x65, 0x87, 0x48, 0x74,
	},
}

// SoloLocalTenantUUID is the frozen default solo-local tenant identifier
// (UUIDv5 of ArchiteNamespaceUUID + "tenant:solo-local").
var SoloLocalTenantUUID = TenantID{
	id: BinaryUUID{
		0x92, 0x8f, 0x8f, 0x3e,
		0x45, 0x01, 0x5b, 0x6d,
		0xbc, 0xf6, 0x88, 0xcd,
		0x65, 0x9b, 0xad, 0x83,
	},
}

// TenantID is a strictly typed tenant identifier backed by a 16-byte BinaryUUID.
type TenantID struct {
	id BinaryUUID
}

// OperatorID is a strictly typed operator identifier backed by a 16-byte BinaryUUID.
type OperatorID struct {
	id BinaryUUID
}

var (
	_ sql.Scanner              = (*TenantID)(nil)
	_ driver.Valuer            = TenantID{}
	_ encoding.TextMarshaler   = TenantID{}
	_ encoding.TextUnmarshaler = (*TenantID)(nil)
	_ fmt.Stringer             = TenantID{}

	_ sql.Scanner              = (*OperatorID)(nil)
	_ driver.Valuer            = OperatorID{}
	_ encoding.TextMarshaler   = OperatorID{}
	_ encoding.TextUnmarshaler = (*OperatorID)(nil)
	_ fmt.Stringer             = OperatorID{}
)

// ParseTenantID parses a strict lowercase RFC 9562 UUID into a TenantID.
func ParseTenantID(s string) (TenantID, error) {
	id, err := ParseBinaryUUID(s)
	if err != nil {
		return TenantID{}, fmt.Errorf("parse tenant id: %w", err)
	}
	return TenantID{id: id}, nil
}

// ParseOperatorID parses a strict lowercase RFC 9562 UUID into an OperatorID.
func ParseOperatorID(s string) (OperatorID, error) {
	id, err := ParseBinaryUUID(s)
	if err != nil {
		return OperatorID{}, fmt.Errorf("parse operator id: %w", err)
	}
	return OperatorID{id: id}, nil
}

// TenantIDFromBytes validates a 16-byte slice and returns a TenantID.
func TenantIDFromBytes(b []byte) (TenantID, error) {
	id, err := BinaryUUIDFromBytes(b)
	if err != nil {
		return TenantID{}, fmt.Errorf("tenant id from bytes: %w", err)
	}
	return TenantID{id: id}, nil
}

// OperatorIDFromBytes validates a 16-byte slice and returns an OperatorID.
func OperatorIDFromBytes(b []byte) (OperatorID, error) {
	id, err := BinaryUUIDFromBytes(b)
	if err != nil {
		return OperatorID{}, fmt.Errorf("operator id from bytes: %w", err)
	}
	return OperatorID{id: id}, nil
}

// String returns the canonical lowercase hyphenated UUID string.
func (t TenantID) String() string {
	return t.id.String()
}

// BinaryUUID returns the underlying BinaryUUID value.
func (t TenantID) BinaryUUID() BinaryUUID {
	return t.id
}

// Bytes returns a copy of the underlying 16-byte array.
func (t TenantID) Bytes() [16]byte {
	return t.id.Bytes()
}

// IsZero reports whether t is the zero TenantID.
func (t TenantID) IsZero() bool {
	return t.id.IsZero()
}

// Value implements driver.Valuer for SQLite BLOB binding.
func (t TenantID) Value() (driver.Value, error) {
	if err := t.id.Validate(); err != nil {
		return nil, fmt.Errorf("tenant id value: %w", err)
	}
	return t.id.Value()
}

// Scan implements sql.Scanner, enforcing BLOB type, 16-byte length, and RFC 9562 validity.
func (t *TenantID) Scan(src any) error {
	if t == nil {
		return fmt.Errorf("scan tenant id: %w", ErrInvalidUUID)
	}
	var id BinaryUUID
	if err := id.Scan(src); err != nil {
		return fmt.Errorf("scan tenant id: %w", err)
	}
	if err := id.Validate(); err != nil {
		return fmt.Errorf("scan tenant id: %w", err)
	}
	t.id = id
	return nil
}

// MarshalText implements encoding.TextMarshaler.
func (t TenantID) MarshalText() ([]byte, error) {
	return t.id.MarshalText()
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (t *TenantID) UnmarshalText(text []byte) error {
	if t == nil {
		return fmt.Errorf("unmarshal tenant id: %w", ErrInvalidUUID)
	}
	parsed, err := ParseTenantID(string(text))
	if err != nil {
		return err
	}
	*t = parsed
	return nil
}

// String returns the canonical lowercase hyphenated UUID string.
func (o OperatorID) String() string {
	return o.id.String()
}

// BinaryUUID returns the underlying BinaryUUID value.
func (o OperatorID) BinaryUUID() BinaryUUID {
	return o.id
}

// Bytes returns a copy of the underlying 16-byte array.
func (o OperatorID) Bytes() [16]byte {
	return o.id.Bytes()
}

// IsZero reports whether o is the zero OperatorID.
func (o OperatorID) IsZero() bool {
	return o.id.IsZero()
}

// Value implements driver.Valuer for SQLite BLOB binding.
func (o OperatorID) Value() (driver.Value, error) {
	if err := o.id.Validate(); err != nil {
		return nil, fmt.Errorf("operator id value: %w", err)
	}
	return o.id.Value()
}

// Scan implements sql.Scanner, enforcing BLOB type, 16-byte length, and RFC 9562 validity.
func (o *OperatorID) Scan(src any) error {
	if o == nil {
		return fmt.Errorf("scan operator id: %w", ErrInvalidUUID)
	}
	var id BinaryUUID
	if err := id.Scan(src); err != nil {
		return fmt.Errorf("scan operator id: %w", err)
	}
	if err := id.Validate(); err != nil {
		return fmt.Errorf("scan operator id: %w", err)
	}
	o.id = id
	return nil
}

// MarshalText implements encoding.TextMarshaler.
func (o OperatorID) MarshalText() ([]byte, error) {
	return o.id.MarshalText()
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (o *OperatorID) UnmarshalText(text []byte) error {
	if o == nil {
		return fmt.Errorf("unmarshal operator id: %w", ErrInvalidUUID)
	}
	parsed, err := ParseOperatorID(string(text))
	if err != nil {
		return err
	}
	*o = parsed
	return nil
}
