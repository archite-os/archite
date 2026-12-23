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

func TestMigrate0002IdempotentAndStrict(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("first Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	var v2Name string
	var firstAppliedAt int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT name, applied_at_us FROM schema_migrations WHERE version = 2",
	).Scan(&v2Name, &firstAppliedAt); err != nil {
		t.Fatalf("query schema_migrations v2: %v", err)
	}
	if v2Name != "outbox_and_replay" {
		t.Fatalf("v2 migration name = %q, want outbox_and_replay", v2Name)
	}

	// Idempotent re-run must keep v2 applied_at_us untouched.
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	var secondAppliedAt int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT applied_at_us FROM schema_migrations WHERE version = 2",
	).Scan(&secondAppliedAt); err != nil {
		t.Fatalf("query schema_migrations v2 after second Migrate: %v", err)
	}
	if secondAppliedAt != firstAppliedAt {
		t.Fatalf("v2 applied_at_us changed on re-run: %d -> %d", firstAppliedAt, secondAppliedAt)
	}

	for _, table := range []string{"outbox_events", "run_events_replay", "runs"} {
		var strict int
		if err := db.Reader().QueryRowContext(
			ctx,
			"SELECT strict FROM pragma_table_list WHERE name = ?",
			table,
		).Scan(&strict); err != nil {
			t.Fatalf("pragma_table_list(%q): %v", table, err)
		}
		if strict != 1 {
			t.Fatalf("table %q strict = %d, want 1", table, strict)
		}
	}

	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 runID: %v", err)
	}
	evID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 evID: %v", err)
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 100, 100)",
			identity.SoloLocalTenantUUID,
			runID,
		)
		return err
	}); err != nil {
		t.Fatalf("insert baseline run: %v", err)
	}

	var minRetained int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT min_retained_run_seq FROM runs WHERE tenant_id = ? AND run_id = ?",
		identity.SoloLocalTenantUUID,
		runID,
	).Scan(&minRetained); err != nil {
		t.Fatalf("query min_retained_run_seq: %v", err)
	}
	if minRetained != 1 {
		t.Fatalf("default min_retained_run_seq = %d, want 1", minRetained)
	}

	// STRICT rejects non-INTEGER text values in INTEGER columns.
	strictCases := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "outbox_events.run_seq_text_strict",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, attempts, next_attempt_at_us, last_error, occurred_at_us, created_at_us, dispatched_at_us) VALUES (?, ?, ?, 'not-an-int', 'run.started', X'01', 'PENDING', 0, 100, '', 100, 100, 0)",
			args: []any{evID, identity.SoloLocalTenantUUID, runID},
		},
		{
			name: "run_events_replay.run_seq_text_strict",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 'not-an-int', ?, 'run.started', X'01', 100, 300000100)",
			args: []any{identity.SoloLocalTenantUUID, runID, evID},
		},
		{
			name: "runs.min_retained_run_seq_text_strict",
			sql:  "UPDATE runs SET min_retained_run_seq = 'not-an-int' WHERE tenant_id = ? AND run_id = ?",
			args: []any{identity.SoloLocalTenantUUID, runID},
		},
	}
	for _, tc := range strictCases {
		t.Run(tc.name, func(t *testing.T) {
			err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
				_, execErr := tx.ExecContext(ctx, tc.sql, tc.args...)
				return execErr
			})
			if err == nil {
				t.Fatalf("%s: expected STRICT type error, got nil", tc.name)
			}
		})
	}
}

func TestOutboxAndReplayCheckConstraints(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	validRunID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 validRunID: %v", err)
	}
	validEventID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 validEventID: %v", err)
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
	textUUID := validEventID.String()

	cases := []struct {
		name string
		sql  string
		args []any
	}{
		// outbox_events UUID CHECKs
		{
			name: "outbox.event_id_0_bytes",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{blob0, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.event_id_15_bytes",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{blob15, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.event_id_17_bytes",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{blob17, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.event_id_text",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{textUUID, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.tenant_id_15_bytes",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{validEventID, blob15, validRunID},
		},
		{
			name: "outbox.tenant_id_text",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{validEventID, textUUID, validRunID},
		},
		{
			name: "outbox.run_id_17_bytes",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, blob17},
		},
		{
			name: "outbox.run_id_text",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, textUUID},
		},
		// outbox_events value CHECKs
		{
			name: "outbox.invalid_status_lowercase",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'pending', 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.invalid_status_unknown",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'FAILED', 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.run_seq_zero",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 0, 'e', X'01', 'PENDING', 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.empty_event_type",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, '', X'01', 'PENDING', 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, validRunID},
		},
		{
			name: "outbox.negative_attempts",
			sql:  "INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, attempts, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'e', X'01', 'PENDING', -1, 1, 1, 1)",
			args: []any{validEventID, identity.SoloLocalTenantUUID, validRunID},
		},
		// run_events_replay UUID CHECKs
		{
			name: "replay.tenant_id_0_bytes",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300001000)",
			args: []any{blob0, validRunID, validEventID},
		},
		{
			name: "replay.tenant_id_text",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300001000)",
			args: []any{textUUID, validRunID, validEventID},
		},
		{
			name: "replay.run_id_15_bytes",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300001000)",
			args: []any{identity.SoloLocalTenantUUID, blob15, validEventID},
		},
		{
			name: "replay.run_id_text",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300001000)",
			args: []any{identity.SoloLocalTenantUUID, textUUID, validEventID},
		},
		{
			name: "replay.event_id_17_bytes",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300001000)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, blob17},
		},
		{
			name: "replay.event_id_text",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300001000)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, textUUID},
		},
		// run_events_replay retention & value CHECKs
		{
			name: "replay.retain_until_below_5m",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'e', X'01', 1000, 300000999)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, validEventID},
		},
		{
			name: "replay.run_seq_zero",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 0, ?, 'e', X'01', 1000, 300001000)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, validEventID},
		},
		{
			name: "replay.empty_event_type",
			sql:  "INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, '', X'01', 1000, 300001000)",
			args: []any{identity.SoloLocalTenantUUID, validRunID, validEventID},
		},
		// runs.min_retained_run_seq CHECK
		{
			name: "runs.min_retained_run_seq_zero",
			sql:  "UPDATE runs SET min_retained_run_seq = 0 WHERE tenant_id = ? AND run_id = ?",
			args: []any{identity.SoloLocalTenantUUID, validRunID},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
				_, execErr := tx.ExecContext(ctx, tc.sql, tc.args...)
				return execErr
			})
			if err == nil {
				t.Fatalf("%s: expected CHECK constraint error, got nil", tc.name)
			}
		})
	}

	// Exact +5m boundary and valid statuses must succeed.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(
			ctx,
			"INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'run.started', X'01', 1000, 300001000)",
			identity.SoloLocalTenantUUID,
			validRunID,
			validEventID,
		); err != nil {
			return err
		}
		for seq, status := range []string{"PENDING", "DISPATCHED", "QUARANTINED"} {
			evID, idErr := identity.NewUUIDv7()
			if idErr != nil {
				return idErr
			}
			if _, err := tx.ExecContext(
				ctx,
				"INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, ?, 'run.started', X'01', ?, 100, 100, 100)",
				evID,
				identity.SoloLocalTenantUUID,
				validRunID,
				seq+1,
				status,
			); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("valid boundary inserts failed: %v", err)
	}
}

func TestOutboxAndReplayOnDeleteRestrict(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 runID: %v", err)
	}
	evID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 evID: %v", err)
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 2, 100, 100)",
			identity.SoloLocalTenantUUID,
			runID,
		); err != nil {
			return err
		}
		if _, err := tx.ExecContext(
			ctx,
			"INSERT INTO outbox_events (event_id, tenant_id, run_id, run_seq, event_type, payload_bytes, status, next_attempt_at_us, occurred_at_us, created_at_us) VALUES (?, ?, ?, 1, 'run.started', X'01', 'PENDING', 100, 100, 100)",
			evID,
			identity.SoloLocalTenantUUID,
			runID,
		); err != nil {
			return err
		}
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO run_events_replay (tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us) VALUES (?, ?, 1, ?, 'run.started', X'01', 100, 300000100)",
			identity.SoloLocalTenantUUID,
			runID,
			evID,
		)
		return err
	}); err != nil {
		t.Fatalf("seed run + outbox + replay: %v", err)
	}

	// Reject deleting run or tenant while outbox_events + run_events_replay rows exist.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM runs WHERE tenant_id = ? AND run_id = ?", identity.SoloLocalTenantUUID, runID)
		return err
	}); err == nil {
		t.Fatal("deleting run with outbox/replay rows unexpectedly succeeded")
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM tenants WHERE tenant_id = ?", identity.SoloLocalTenantUUID)
		return err
	}); err == nil {
		t.Fatal("deleting tenant with outbox/replay rows unexpectedly succeeded")
	}

	// Delete outbox row; run_events_replay alone still blocks deleting run/tenant.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM outbox_events WHERE event_id = ?", evID)
		return err
	}); err != nil {
		t.Fatalf("delete outbox row: %v", err)
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM runs WHERE tenant_id = ? AND run_id = ?", identity.SoloLocalTenantUUID, runID)
		return err
	}); err == nil {
		t.Fatal("deleting run with replay row unexpectedly succeeded")
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM tenants WHERE tenant_id = ?", identity.SoloLocalTenantUUID)
		return err
	}); err == nil {
		t.Fatal("deleting tenant with replay row unexpectedly succeeded")
	}

	// Delete replay row, then run, then tenant bottom-up.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "DELETE FROM run_events_replay WHERE tenant_id = ? AND run_id = ? AND run_seq = 1", identity.SoloLocalTenantUUID, runID); err != nil {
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

func TestMigrate0003IdempotentAndStrict(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("first Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	var v3Name string
	var firstAppliedAt int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT name, applied_at_us FROM schema_migrations WHERE version = 3",
	).Scan(&v3Name, &firstAppliedAt); err != nil {
		t.Fatalf("query schema_migrations v3: %v", err)
	}
	if v3Name != "m3_idempotency_and_runs" {
		t.Fatalf("v3 migration name = %q, want m3_idempotency_and_runs", v3Name)
	}

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	var secondAppliedAt int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT applied_at_us FROM schema_migrations WHERE version = 3",
	).Scan(&secondAppliedAt); err != nil {
		t.Fatalf("query schema_migrations v3 after second Migrate: %v", err)
	}
	if secondAppliedAt != firstAppliedAt {
		t.Fatalf("v3 applied_at_us changed on re-run: %d -> %d", firstAppliedAt, secondAppliedAt)
	}

	var strict int
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT strict FROM pragma_table_list WHERE name = 'rpc_idempotency_keys'",
	).Scan(&strict); err != nil {
		t.Fatalf("pragma_table_list(rpc_idempotency_keys): %v", err)
	}
	if strict != 1 {
		t.Fatalf("rpc_idempotency_keys strict = %d, want 1", strict)
	}

	opID, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	validDigest := strings.Repeat("a", 64)

	err = db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(
			ctx,
			"INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'COMPLETED', ?, X'01', 'bad-int', 100)",
			identity.SoloLocalTenantUUID,
			opID,
			validDigest,
		)
		return execErr
	})
	if err == nil {
		t.Fatal("expected STRICT error for non-INTEGER created_at_us, got nil")
	}

	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 100, 100)",
			identity.SoloLocalTenantUUID,
			runID,
		)
		return execErr
	}); err != nil {
		t.Fatalf("insert baseline run: %v", err)
	}

	var scopeID, objective, runState string
	var effectiveTier int64
	if err := db.Reader().QueryRowContext(
		ctx,
		"SELECT scope_id, objective, effective_tier, run_state FROM runs WHERE tenant_id = ? AND run_id = ?",
		identity.SoloLocalTenantUUID,
		runID,
	).Scan(&scopeID, &objective, &effectiveTier, &runState); err != nil {
		t.Fatalf("query new runs columns: %v", err)
	}
	if scopeID != "" || objective != "" || effectiveTier != 1 || runState != "" {
		t.Fatalf("unexpected defaults: scope=%q obj=%q tier=%d state=%q", scopeID, objective, effectiveTier, runState)
	}
}

func TestIdempotencyAndRunsM3CheckConstraints(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("SeedSystemTenants: %v", err)
	}

	opID, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, 100, 100)",
			identity.SoloLocalTenantUUID,
			runID,
		)
		return err
	}); err != nil {
		t.Fatalf("insert baseline run: %v", err)
	}

	validDigest := strings.Repeat("a", 64)
	blob15 := make([]byte, 15)
	textUUID := opID.String()

	cases := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "idemp.tenant_id_15_bytes",
			sql:  "INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'IN_PROGRESS', ?, NULL, 10, 20)",
			args: []any{blob15, opID, validDigest},
		},
		{
			name: "idemp.operator_id_text",
			sql:  "INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'IN_PROGRESS', ?, NULL, 10, 20)",
			args: []any{identity.SoloLocalTenantUUID, textUUID, validDigest},
		},
		{
			name: "idemp.completed_without_response_bytes",
			sql:  "INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'COMPLETED', ?, NULL, 10, 20)",
			args: []any{identity.SoloLocalTenantUUID, opID, validDigest},
		},
		{
			name: "idemp.bad_status",
			sql:  "INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'FAILED', ?, X'01', 10, 20)",
			args: []any{identity.SoloLocalTenantUUID, opID, validDigest},
		},
		{
			name: "idemp.short_digest",
			sql:  "INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'COMPLETED', 'abc', X'01', 10, 20)",
			args: []any{identity.SoloLocalTenantUUID, opID},
		},
		{
			name: "idemp.expires_before_created",
			sql:  "INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k', 'COMPLETED', ?, X'01', 20, 10)",
			args: []any{identity.SoloLocalTenantUUID, opID, validDigest},
		},
		{
			name: "runs.invalid_run_state",
			sql:  "UPDATE runs SET run_state = 'UNKNOWN' WHERE tenant_id = ? AND run_id = ?",
			args: []any{identity.SoloLocalTenantUUID, runID},
		},
		{
			name: "runs.negative_effective_tier",
			sql:  "UPDATE runs SET effective_tier = -1 WHERE tenant_id = ? AND run_id = ?",
			args: []any{identity.SoloLocalTenantUUID, runID},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
				_, execErr := tx.ExecContext(ctx, tc.sql, tc.args...)
				return execErr
			})
			if err == nil {
				t.Fatalf("%s: expected CHECK/STRICT error, got nil", tc.name)
			}
		})
	}

	// ON DELETE RESTRICT on tenants referenced by rpc_idempotency_keys.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, '/m', 'k1', 'COMPLETED', ?, X'01', 10, 20)",
			identity.SoloLocalTenantUUID,
			opID,
			validDigest,
		)
		return err
	}); err != nil {
		t.Fatalf("insert valid idempotency row: %v", err)
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM tenants WHERE tenant_id = ?", identity.SoloLocalTenantUUID)
		return err
	}); err == nil {
		t.Fatal("deleting tenant with idempotency row unexpectedly succeeded")
	}
}
