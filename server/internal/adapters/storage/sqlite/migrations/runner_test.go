package migrations

import (
	"context"
	"database/sql"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func openTestDB(t *testing.T) *sqlite.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, err := sqlite.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	})
	return db
}

func TestStaticEmbeddedSQLInvariants(t *testing.T) {
	entries, err := fs.ReadDir(FS, ".")
	if err != nil {
		t.Fatalf("ReadDir embedded FS: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("expected at least one embedded SQL migration")
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		raw, err := fs.ReadFile(FS, entry.Name())
		if err != nil {
			t.Fatalf("ReadFile(%q): %v", entry.Name(), err)
		}
		upper := strings.ToUpper(string(raw))
		if strings.Contains(upper, "ON DELETE CASCADE") {
			t.Fatalf("migration %q must not contain ON DELETE CASCADE", entry.Name())
		}
		if strings.Contains(strings.ToLower(string(raw)), "core.") {
			t.Fatalf("migration %q must not contain schema prefix core.", entry.Name())
		}
		if strings.Contains(upper, "BLOB(16)") {
			t.Fatalf("migration %q must use STRICT BLOB rather than BLOB(16)", entry.Name())
		}
	}
}

func TestMigrateAndSeedIdempotent(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("first Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("first SeedSystemTenants: %v", err)
	}

	// Capture applied_at_us and created_at_us to confirm second run is a true no-op.
	var firstAppliedAt int64
	if err := db.Reader().QueryRowContext(ctx, "SELECT applied_at_us FROM schema_migrations WHERE version = 1").Scan(&firstAppliedAt); err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	}

	var firstPlatformCreatedAt int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT created_at_us FROM tenants WHERE tenant_id = ?",
		identity.PlatformTenantUUID,
	).Scan(&firstPlatformCreatedAt); err != nil {
		t.Fatalf("query platform created_at_us: %v", err)
	}

	// Idempotent re-runs.
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("second SeedSystemTenants: %v", err)
	}

	var secondAppliedAt int64
	if err := db.Reader().QueryRowContext(ctx, "SELECT applied_at_us FROM schema_migrations WHERE version = 1").Scan(&secondAppliedAt); err != nil {
		t.Fatalf("query schema_migrations after second run: %v", err)
	}
	if secondAppliedAt != firstAppliedAt {
		t.Fatalf("schema_migrations applied_at_us changed on re-run: %d -> %d", firstAppliedAt, secondAppliedAt)
	}

	var secondPlatformCreatedAt int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT created_at_us FROM tenants WHERE tenant_id = ?",
		identity.PlatformTenantUUID,
	).Scan(&secondPlatformCreatedAt); err != nil {
		t.Fatalf("query platform created_at_us after second seed: %v", err)
	}
	if secondPlatformCreatedAt != firstPlatformCreatedAt {
		t.Fatalf("platform created_at_us changed on re-seed: %d -> %d", firstPlatformCreatedAt, secondPlatformCreatedAt)
	}

	type wantTenant struct {
		id       identity.TenantID
		slug     string
		isSystem int
	}
	wants := []wantTenant{
		{id: identity.PlatformTenantUUID, slug: "platform", isSystem: 1},
		{id: identity.SoloLocalTenantUUID, slug: "solo-local", isSystem: 0},
	}

	for _, w := range wants {
		var gotID identity.TenantID
		var gotSlug string
		var gotStatus string
		var gotIsSystem int
		var gotNextRevSeq int64
		if err := db.Reader().QueryRowContext(
			ctx,
			"SELECT tenant_id, slug, status, is_system, next_revocation_seq FROM tenants WHERE tenant_id = ?",
			w.id,
		).Scan(&gotID, &gotSlug, &gotStatus, &gotIsSystem, &gotNextRevSeq); err != nil {
			t.Fatalf("query tenant %s: %v", w.slug, err)
		}
		if gotID != w.id {
			t.Fatalf("tenant_id = %s, want %s", gotID, w.id)
		}
		if gotSlug != w.slug {
			t.Fatalf("slug = %q, want %q", gotSlug, w.slug)
		}
		if gotStatus != "active" {
			t.Fatalf("status = %q, want active", gotStatus)
		}
		if gotIsSystem != w.isSystem {
			t.Fatalf("tenant %s is_system = %d, want %d", w.slug, gotIsSystem, w.isSystem)
		}
		if gotNextRevSeq != 1 {
			t.Fatalf("tenant %s next_revocation_seq = %d, want 1", w.slug, gotNextRevSeq)
		}
	}

	var tenantCount int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM tenants").Scan(&tenantCount); err != nil {
		t.Fatalf("count tenants: %v", err)
	}
	if tenantCount != 2 {
		t.Fatalf("tenant count = %d, want 2", tenantCount)
	}
}

func TestSeedSystemTenantsDetectsTampering(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE tenants SET is_system = 0 WHERE tenant_id = ?", identity.PlatformTenantUUID)
		return err
	}); err != nil {
		t.Fatalf("tamper platform tenant: %v", err)
	}

	if err := SeedSystemTenants(ctx, db); err == nil {
		t.Fatal("SeedSystemTenants unexpectedly succeeded after is_system tampering")
	}

	// A failed seed must not "repair" the tampered row silently: the row must
	// still carry the tampered value so the operator sees the inconsistency.
	var gotIsSystem int
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT is_system FROM tenants WHERE tenant_id = ?",
		identity.PlatformTenantUUID,
	).Scan(&gotIsSystem); err != nil {
		t.Fatalf("query is_system after tamper test: %v", err)
	}
	if gotIsSystem != 0 {
		t.Fatalf("is_system = %d after failed seed, want 0 (seed must not silently revert tampering)", gotIsSystem)
	}
}

func TestOnDeleteRestrictRejectsParentDeletionWithChildren(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	runID, err := identity.ParseBinaryUUID("01965f2e-3b1d-7a24-8f3e-1a2b3c4d5e6f")
	if err != nil {
		t.Fatalf("ParseBinaryUUID runID: %v", err)
	}
	nodeID, err := identity.ParseBinaryUUID("01965f2e-3b1d-7a24-9a1b-2b3c4d5e6f70")
	if err != nil {
		t.Fatalf("ParseBinaryUUID nodeID: %v", err)
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 100, 100)",
			identity.SoloLocalTenantUUID,
			runID,
		); err != nil {
			return err
		}
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 100, 100)",
			identity.SoloLocalTenantUUID,
			runID,
			nodeID,
		)
		return err
	}); err != nil {
		t.Fatalf("insert run and node: %v", err)
	}

	// Deleting run while node exists must fail due to ON DELETE RESTRICT.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"DELETE FROM runs WHERE tenant_id = ? AND run_id = ?",
			identity.SoloLocalTenantUUID,
			runID,
		)
		return err
	}); err == nil {
		t.Fatal("deleting run with existing nodes unexpectedly succeeded")
	}

	// Deleting tenant while run exists must fail due to ON DELETE RESTRICT.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"DELETE FROM tenants WHERE tenant_id = ?",
			identity.SoloLocalTenantUUID,
		)
		return err
	}); err == nil {
		t.Fatal("deleting tenant with existing runs unexpectedly succeeded")
	}

	// Deleting bottom-up (nodes -> runs -> tenant) succeeds cleanly.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "DELETE FROM nodes WHERE tenant_id = ? AND run_id = ? AND node_id = ?", identity.SoloLocalTenantUUID, runID, nodeID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM runs WHERE tenant_id = ? AND run_id = ?", identity.SoloLocalTenantUUID, runID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "DELETE FROM tenants WHERE tenant_id = ?", identity.SoloLocalTenantUUID)
		return err
	}); err != nil {
		t.Fatalf("bottom-up deletion failed: %v", err)
	}
}

func TestUUIDCheckConstraintsRejectInvalidLengthsAndText(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	validRunID, err := identity.ParseBinaryUUID("01965f2e-3b1d-7a24-8f3e-1a2b3c4d5e6f")
	if err != nil {
		t.Fatalf("ParseBinaryUUID validRunID: %v", err)
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 100, 100)",
			identity.SoloLocalTenantUUID,
			validRunID,
		)
		return err
	}); err != nil {
		t.Fatalf("insert baseline run: %v", err)
	}

	blob0 := make([]byte, 0)
	blob15 := make([]byte, 15)
	blob17 := make([]byte, 17)
	textUUID := "01965f2e-3b1d-7a24-8f3e-1a2b3c4d5e6f"

	cases := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "tenants.tenant_id_0_bytes",
			sql:  "INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us) VALUES (?, 'empty0', 'active', 0, 1, 1)",
			args: []any{blob0},
		},
		{
			name: "tenants.tenant_id_15_bytes",
			sql:  "INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us) VALUES (?, 'bad15', 'active', 0, 1, 1)",
			args: []any{blob15},
		},
		{
			name: "tenants.tenant_id_17_bytes",
			sql:  "INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us) VALUES (?, 'bad17', 'active', 0, 1, 1)",
			args: []any{blob17},
		},
		{
			name: "tenants.tenant_id_text",
			sql:  "INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us) VALUES (?, 'badtext', 'active', 0, 1, 1)",
			args: []any{textUUID},
		},
		{
			name: "runs.tenant_id_0_bytes",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{blob0, validRunID},
		},
		{
			name: "runs.tenant_id_15_bytes",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{blob15, validRunID},
		},
		{
			name: "runs.tenant_id_17_bytes",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{blob17, validRunID},
		},
		{
			name: "runs.tenant_id_text",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{textUUID, validRunID},
		},
		{
			name: "runs.run_id_0_bytes",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, blob0},
		},
		{
			name: "runs.run_id_15_bytes",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, blob15},
		},
		{
			name: "runs.run_id_17_bytes",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, blob17},
		},
		{
			name: "runs.run_id_text",
			sql:  "INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, textUUID},
		},
		{
			name: "nodes.tenant_id_0_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{blob0, validRunID, validRunID},
		},
		{
			name: "nodes.tenant_id_15_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{blob15, validRunID, validRunID},
		},
		{
			name: "nodes.tenant_id_17_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{blob17, validRunID, validRunID},
		},
		{
			name: "nodes.tenant_id_text",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{textUUID, validRunID, validRunID},
		},
		{
			name: "nodes.run_id_0_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, blob0, validRunID},
		},
		{
			name: "nodes.run_id_15_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, blob15, validRunID},
		},
		{
			name: "nodes.run_id_17_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, blob17, validRunID},
		},
		{
			name: "nodes.run_id_text",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, textUUID, validRunID},
		},
		{
			name: "nodes.node_id_0_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, blob0},
		},
		{
			name: "nodes.node_id_15_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, blob15},
		},
		{
			name: "nodes.node_id_17_bytes",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, blob17},
		},
		{
			name: "nodes.node_id_text",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, textUUID},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
				_, execErr := tx.ExecContext(ctx, tc.sql, tc.args...)
				return execErr
			})
			if err == nil {
				t.Fatalf("%s: expected CHECK/STRICT constraint error, got nil", tc.name)
			}
		})
	}
}

func TestMigrationParserAndValidation(t *testing.T) {
	t.Run("rejects_malformed_and_duplicate_filenames", func(t *testing.T) {
		badFS := []struct {
			name string
			fsys fstest.MapFS
		}{
			{
				name: "missing_underscore",
				fsys: fstest.MapFS{"0001.sql": {Data: []byte("SELECT 1;")}},
			},
			{
				name: "zero_version",
				fsys: fstest.MapFS{"0000_init.sql": {Data: []byte("SELECT 1;")}},
			},
			{
				name: "negative_version",
				fsys: fstest.MapFS{"-001_init.sql": {Data: []byte("SELECT 1;")}},
			},
			{
				name: "empty_name",
				fsys: fstest.MapFS{"0001_.sql": {Data: []byte("SELECT 1;")}},
			},
			{
				name: "non_sql",
				fsys: fstest.MapFS{"0001_init.txt": {Data: []byte("SELECT 1;")}},
			},
			{
				name: "empty_sql",
				fsys: fstest.MapFS{"0001_init.sql": {Data: []byte("   \n\t ")}},
			},
			{
				name: "duplicate_version",
				fsys: fstest.MapFS{
					"0001_first.sql":  {Data: []byte("SELECT 1;")},
					"0001_second.sql": {Data: []byte("SELECT 2;")},
				},
			},
		}

		for _, tc := range badFS {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := loadMigrations(tc.fsys); err == nil {
					t.Fatalf("%s: expected loadMigrations error, got nil", tc.name)
				}
			})
		}
	})

	t.Run("rejects_applied_name_mismatch", func(t *testing.T) {
		db := openTestDB(t)
		ctx := context.Background()

		if err := Migrate(ctx, db); err != nil {
			t.Fatalf("Migrate: %v", err)
		}

		err := migrateFromList(ctx, db, []migration{
			{Version: 1, Name: "different_name", SQL: "SELECT 1;"},
		})
		if err == nil {
			t.Fatal("expected migration name mismatch error, got nil")
		}
	})
}
