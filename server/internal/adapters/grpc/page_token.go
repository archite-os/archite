package grpcserver

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	"github.com/archite-os/archite/server/internal/domain/identity"
)

const (
	snapshotPageTokenVersion uint8 = 1
	snapshotPageTokenKeySize       = 32
	snapshotPageTokenTTL           = 2 * time.Minute
	snapshotPageTokenTTLUs   int64 = int64(snapshotPageTokenTTL / time.Microsecond)
	snapshotPageTokenSize          = 1 + 8 + 16 + 8 + sha256.Size
)

type snapshotPageToken struct {
	Version    uint8
	BaseRunSeq int64
	LastNodeID identity.BinaryUUID
	IssuedAtUs int64
}

type snapshotPageTokenCodec struct {
	key []byte
}

func newSnapshotPageTokenCodec(key []byte) (*snapshotPageTokenCodec, error) {
	if len(key) == 0 {
		ephemeral := make([]byte, snapshotPageTokenKeySize)
		if _, err := rand.Read(ephemeral); err != nil {
			return nil, fmt.Errorf("generate ephemeral page token key: %w", err)
		}
		return &snapshotPageTokenCodec{key: ephemeral}, nil
	}
	if len(key) != snapshotPageTokenKeySize {
		return nil, fmt.Errorf("page_token_key must be %d bytes, got %d", snapshotPageTokenKeySize, len(key))
	}
	return &snapshotPageTokenCodec{key: bytes.Clone(key)}, nil
}

func (c *snapshotPageTokenCodec) Sign(
	tenantID identity.TenantID,
	operatorID identity.OperatorID,
	runID identity.BinaryUUID,
	baseRunSeq int64,
	lastNodeID identity.BinaryUUID,
	issuedAtUs int64,
) (string, error) {
	if c == nil || len(c.key) != snapshotPageTokenKeySize {
		return "", errors.New("page token codec is not initialized")
	}
	if err := tenantID.BinaryUUID().Validate(); err != nil {
		return "", fmt.Errorf("invalid tenant_id: %w", err)
	}
	if err := operatorID.BinaryUUID().Validate(); err != nil {
		return "", fmt.Errorf("invalid operator_id: %w", err)
	}
	if err := runID.Validate(); err != nil {
		return "", fmt.Errorf("invalid run_id: %w", err)
	}
	if err := lastNodeID.Validate(); err != nil {
		return "", fmt.Errorf("invalid last_node_id: %w", err)
	}
	if baseRunSeq < 0 {
		return "", errors.New("base_run_seq must be >= 0")
	}
	if issuedAtUs < 0 {
		return "", errors.New("issued_at_us must be >= 0")
	}

	mac := computeSnapshotPageTokenMAC(
		c.key,
		snapshotPageTokenVersion,
		tenantID,
		operatorID,
		runID,
		baseRunSeq,
		lastNodeID,
		issuedAtUs,
	)

	var buf [snapshotPageTokenSize]byte
	buf[0] = snapshotPageTokenVersion
	binary.BigEndian.PutUint64(buf[1:9], uint64(baseRunSeq))
	rawNodeID := lastNodeID.Bytes()
	copy(buf[9:25], rawNodeID[:])
	binary.BigEndian.PutUint64(buf[25:33], uint64(issuedAtUs))
	copy(buf[33:65], mac)

	return base64.RawURLEncoding.EncodeToString(buf[:]), nil
}

func (c *snapshotPageTokenCodec) Verify(
	token string,
	tenantID identity.TenantID,
	operatorID identity.OperatorID,
	runID identity.BinaryUUID,
	nowUs int64,
) (snapshotPageToken, error) {
	if c == nil || len(c.key) != snapshotPageTokenKeySize {
		return snapshotPageToken{}, errors.New("page token codec is not initialized")
	}
	if err := tenantID.BinaryUUID().Validate(); err != nil {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("invalid tenant identity for snapshot page_token")
	}
	if err := operatorID.BinaryUUID().Validate(); err != nil {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("invalid operator identity for snapshot page_token")
	}
	if err := runID.Validate(); err != nil {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("invalid run_id for snapshot page_token")
	}

	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(raw) != snapshotPageTokenSize {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("malformed snapshot page_token")
	}
	version := raw[0]
	if version != snapshotPageTokenVersion {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("unsupported snapshot page_token version")
	}

	baseSeqU64 := binary.BigEndian.Uint64(raw[1:9])
	if baseSeqU64 > math.MaxInt64 {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("invalid base_run_seq in snapshot page_token")
	}
	baseRunSeq := int64(baseSeqU64)

	lastNodeID, err := identity.BinaryUUIDFromBytes(raw[9:25])
	if err != nil {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("invalid last_node_id in snapshot page_token")
	}

	issuedAtU64 := binary.BigEndian.Uint64(raw[25:33])
	if issuedAtU64 > math.MaxInt64 {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("invalid issued_at_us in snapshot page_token")
	}
	issuedAtUs := int64(issuedAtU64)

	expectedMAC := computeSnapshotPageTokenMAC(
		c.key,
		version,
		tenantID,
		operatorID,
		runID,
		baseRunSeq,
		lastNodeID,
		issuedAtUs,
	)
	if !hmac.Equal(raw[33:65], expectedMAC) {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("snapshot page_token authentication failed")
	}

	if issuedAtUs > nowUs {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("snapshot page_token issued in the future")
	}
	if nowUs-issuedAtUs > snapshotPageTokenTTLUs {
		return snapshotPageToken{}, architeerr.ResyncRequiredError("snapshot page_token expired")
	}

	return snapshotPageToken{
		Version:    version,
		BaseRunSeq: baseRunSeq,
		LastNodeID: lastNodeID,
		IssuedAtUs: issuedAtUs,
	}, nil
}

func computeSnapshotPageTokenMAC(
	key []byte,
	version uint8,
	tenantID identity.TenantID,
	operatorID identity.OperatorID,
	runID identity.BinaryUUID,
	baseRunSeq int64,
	lastNodeID identity.BinaryUUID,
	issuedAtUs int64,
) []byte {
	// Fixed '|' delimiter is collision-free: digits and lowercase RFC 9562 UUIDs never contain '|'.
	msg := make([]byte, 0, 160)
	msg = strconv.AppendUint(msg, uint64(version), 10)
	msg = append(msg, '|')
	msg = append(msg, tenantID.String()...)
	msg = append(msg, '|')
	msg = append(msg, operatorID.String()...)
	msg = append(msg, '|')
	msg = append(msg, runID.String()...)
	msg = append(msg, '|')
	msg = strconv.AppendInt(msg, baseRunSeq, 10)
	msg = append(msg, '|')
	msg = append(msg, lastNodeID.String()...)
	msg = append(msg, '|')
	msg = strconv.AppendInt(msg, issuedAtUs, 10)

	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(msg)
	return mac.Sum(nil)
}
