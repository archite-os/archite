package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/domain/identity"
)

type systemTenantSeed struct {
	ID       identity.TenantID
	Slug     string
	IsSystem int
}

var systemTenants = []systemTenantSeed{
	{
		ID:       identity.PlatformTenantUUID,
		Slug:     "platform",
		IsSystem: 1,
	},
	{
		ID:       identity.SoloLocalTenantUUID,
		Slug:     "solo-local",
		IsSystem: 0,
	},
}

// SeedSystemTenants idempotently inserts and verifies the frozen system tenants
// (PlatformTenantUUID and SoloLocalTenantUUID) in core.db.
func SeedSystemTenants(ctx context.Context, db *sqlite.DB) error {
	if db == nil {
		return errors.New("sqlite db must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		nowUs := time.Now().UTC().UnixMicro()

		for _, seed := range systemTenants {
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us)
				 VALUES (?, ?, 'active', ?, 1, ?)
				 ON CONFLICT(tenant_id) DO NOTHING`,
				seed.ID,
				seed.Slug,
				seed.IsSystem,
				nowUs,
			); err != nil {
				return fmt.Errorf("seed system tenant %q: %w", seed.Slug, err)
			}

			var gotSlug string
			var gotIsSystem int
			if err := tx.QueryRowContext(
				ctx,
				"SELECT slug, is_system FROM tenants WHERE tenant_id = ?",
				seed.ID,
			).Scan(&gotSlug, &gotIsSystem); err != nil {
				return fmt.Errorf("verify seeded tenant %q: %w", seed.Slug, err)
			}

			if gotSlug != seed.Slug || gotIsSystem != seed.IsSystem {
				return fmt.Errorf(
					"seeded tenant %s integrity mismatch: got (slug=%q, is_system=%d), want (slug=%q, is_system=%d)",
					seed.ID,
					gotSlug,
					gotIsSystem,
					seed.Slug,
					seed.IsSystem,
				)
			}
		}

		return nil
	})
}
