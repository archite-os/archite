package identity_test

import (
	"context"
	"errors"
	"testing"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

func TestDeriveSoloOperatorID(t *testing.T) {
	t.Parallel()

	valid := []string{
		"0",
		"1000",
		"65534",
		"4294967295",
		"S-1-5-18",
		"S-1-5-21-3623811015-3361044348-30300820-1013",
	}

	seen := make(map[identity.OperatorID]string, len(valid))
	for _, in := range valid {
		op, err := identity.DeriveSoloOperatorID(in)
		if err != nil {
			t.Fatalf("DeriveSoloOperatorID(%q) unexpected err: %v", in, err)
		}
		if err := op.BinaryUUID().Validate(); err != nil {
			t.Fatalf("DeriveSoloOperatorID(%q) invalid UUID: %v", in, err)
		}
		if op.BinaryUUID().Version() != 5 {
			t.Fatalf("DeriveSoloOperatorID(%q) version = %d, want 5", in, op.BinaryUUID().Version())
		}
		again, err := identity.DeriveSoloOperatorID(in)
		if err != nil || again != op {
			t.Fatalf("DeriveSoloOperatorID(%q) not deterministic: %v vs %v (%v)", in, op, again, err)
		}
		if prev, dup := seen[op]; dup {
			t.Fatalf("collision between %q and %q: %s", prev, in, op)
		}
		seen[op] = in
	}

	invalid := []string{
		"",
		" ",
		"\t",
		"\n",
		" 1000",
		"1000 ",
		"10 00",
		"01",
		"-1",
		"+1000",
		"local",
		"platform",
		"solo-local",
		"alice",
		"user-1000",
		"S-",
		"S-1",
		"S-1-",
		"S-1-5-abc",
		"S-1-5-21-",        // trailing dash after subauthority
		"S-1-5-18 ",        // trailing whitespace
		"S- 1-5-18",        // whitespace after S-
		"S-1-5-21-abc-def", // non-numeric trailing subauthority
		"s-1-5-18",
		"00000000-0000-0000-0000-000000000000",
		"18446744073709551616",
	}

	for _, in := range invalid {
		if _, err := identity.DeriveSoloOperatorID(in); !errors.Is(err, identity.ErrInvalidPrincipal) {
			t.Fatalf("DeriveSoloOperatorID(%q) err = %v, want ErrInvalidPrincipal", in, err)
		}
	}
}

func TestPrincipalContextAndValidate(t *testing.T) {
	t.Parallel()

	op, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}

	valid := identity.Principal{
		TenantID:   identity.SoloLocalTenantUUID,
		OperatorID: op,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid.Validate(): %v", err)
	}

	ctx := identity.WithPrincipal(context.Background(), valid)
	got, ok := identity.PrincipalFromContext(ctx)
	if !ok || got != valid {
		t.Fatalf("PrincipalFromContext = (%+v, %v), want (%+v, true)", got, ok, valid)
	}

	var nilCtx context.Context
	if _, ok := identity.PrincipalFromContext(nilCtx); ok {
		t.Fatal("PrincipalFromContext(nil) = true, want false")
	}
	if _, ok := identity.PrincipalFromContext(context.Background()); ok {
		t.Fatal("PrincipalFromContext(empty) = true, want false")
	}

	badZeroTenant := identity.Principal{OperatorID: op}
	if err := badZeroTenant.Validate(); !errors.Is(err, identity.ErrInvalidPrincipal) {
		t.Fatalf("zero TenantID Validate() = %v, want ErrInvalidPrincipal", err)
	}
	if _, ok := identity.PrincipalFromContext(identity.WithPrincipal(context.Background(), badZeroTenant)); ok {
		t.Fatal("PrincipalFromContext(invalid principal) = true, want false")
	}

	childInvalidCtx := identity.WithPrincipal(ctx, badZeroTenant)
	if _, ok := identity.PrincipalFromContext(childInvalidCtx); ok {
		t.Fatal("PrincipalFromContext(child invalid override) = true, want false (no parent fallback)")
	}

	badZeroOp := identity.Principal{TenantID: identity.SoloLocalTenantUUID}
	if err := badZeroOp.Validate(); !errors.Is(err, identity.ErrInvalidPrincipal) {
		t.Fatalf("zero OperatorID Validate() = %v, want ErrInvalidPrincipal", err)
	}
}
