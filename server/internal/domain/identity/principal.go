package identity

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var ErrInvalidPrincipal = errors.New("invalid principal")

type Principal struct {
	TenantID   TenantID
	OperatorID OperatorID
}

func (p Principal) Validate() error {
	if err := p.TenantID.BinaryUUID().Validate(); err != nil {
		return fmt.Errorf("%w: tenant_id: %w", ErrInvalidPrincipal, err)
	}
	if err := p.OperatorID.BinaryUUID().Validate(); err != nil {
		return fmt.Errorf("%w: operator_id: %w", ErrInvalidPrincipal, err)
	}
	return nil
}

// DeriveSoloOperatorID deterministically maps an OS numeric UID or Windows SID to an OperatorID.
func DeriveSoloOperatorID(uidOrSID string) (OperatorID, error) {
	if !isValidUIDOrSID(uidOrSID) {
		return OperatorID{}, fmt.Errorf("%w: invalid uid or sid %q", ErrInvalidPrincipal, uidOrSID)
	}
	return OperatorID{id: NewUUIDv5(ArchiteNamespaceUUID, "solo-operator:"+uidOrSID)}, nil
}

type principalContextKey struct{}

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, p)
}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(principalContextKey{}).(Principal)
	if !ok || p.Validate() != nil {
		return Principal{}, false
	}
	return p, true
}

func isValidUIDOrSID(s string) bool {
	if s == "" {
		return false
	}
	if isASCIIDecimalUID(s) {
		return true
	}
	return isWindowsSID(s)
}

func isASCIIDecimalUID(s string) bool {
	if len(s) > 1 && s[0] == '0' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	_, err := strconv.ParseUint(s, 10, 64)
	return err == nil
}

func isWindowsSID(s string) bool {
	if !strings.HasPrefix(s, "S-") {
		return false
	}
	rest := s[2:]
	parts := strings.Split(rest, "-")
	if len(parts) < 2 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return false
			}
		}
	}
	return true
}
