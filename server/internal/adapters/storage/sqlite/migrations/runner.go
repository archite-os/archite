package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
)

const createSchemaMigrationsSQL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at_us INTEGER NOT NULL
) STRICT;
`

type migration struct {
	Version int
	Name    string
	SQL     string
}

// Migrate applies all embedded SQL migrations to db inside a single write transaction.
// Re-running Migrate when all embedded migrations are already applied is a no-op.
func Migrate(ctx context.Context, db *sqlite.DB) error {
	if db == nil {
		return errors.New("sqlite db must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	migrations, err := loadMigrations(FS)
	if err != nil {
		return fmt.Errorf("load embedded migrations: %w", err)
	}

	return migrateFromList(ctx, db, migrations)
}

func migrateFromList(ctx context.Context, db *sqlite.DB, migrations []migration) error {
	if db == nil {
		return errors.New("sqlite db must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, createSchemaMigrationsSQL); err != nil {
			return fmt.Errorf("create schema_migrations table: %w", err)
		}

		applied, err := readAppliedMigrations(ctx, tx)
		if err != nil {
			return err
		}

		for _, m := range migrations {
			if existingName, ok := applied[m.Version]; ok {
				if existingName != m.Name {
					return fmt.Errorf("migration version %d name mismatch: applied %q, embedded %q", m.Version, existingName, m.Name)
				}
				continue
			}

			if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
				return fmt.Errorf("apply migration %04d_%s: %w", m.Version, m.Name, err)
			}

			nowUs := time.Now().UTC().UnixMicro()
			if _, err := tx.ExecContext(
				ctx,
				"INSERT INTO schema_migrations (version, name, applied_at_us) VALUES (?, ?, ?)",
				m.Version,
				m.Name,
				nowUs,
			); err != nil {
				return fmt.Errorf("record migration %04d_%s: %w", m.Version, m.Name, err)
			}
			applied[m.Version] = m.Name
		}

		return nil
	})
}

func readAppliedMigrations(ctx context.Context, tx *sql.Tx) (map[int]string, error) {
	rows, err := tx.QueryContext(ctx, "SELECT version, name FROM schema_migrations")
	if err != nil {
		return nil, fmt.Errorf("query schema_migrations: %w", err)
	}

	applied := make(map[int]string)
	for rows.Next() {
		var version int
		var name string
		if err := rows.Scan(&version, &name); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan schema_migrations row: %w", err)
		}
		applied[version] = name
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate schema_migrations: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close schema_migrations rows: %w", err)
	}
	return applied, nil
}

func loadMigrations(fsys fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations directory: %w", err)
	}

	migrations := make([]migration, 0, len(entries))
	seenVersions := make(map[int]string, len(entries))

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		filename := entry.Name()
		version, name, err := parseMigrationFilename(filename)
		if err != nil {
			return nil, err
		}
		if prev, exists := seenVersions[version]; exists {
			return nil, fmt.Errorf("duplicate migration version %d: %q and %q", version, prev, filename)
		}

		raw, err := fs.ReadFile(fsys, filename)
		if err != nil {
			return nil, fmt.Errorf("read migration %q: %w", filename, err)
		}
		sqlText := string(raw)
		if strings.TrimSpace(sqlText) == "" {
			return nil, fmt.Errorf("migration %q must not be empty", filename)
		}

		seenVersions[version] = filename
		migrations = append(migrations, migration{
			Version: version,
			Name:    name,
			SQL:     sqlText,
		})
	}

	if len(migrations) == 0 {
		return nil, errors.New("no embedded SQL migrations found")
	}

	sort.Slice(migrations, func(i, j int) bool {
		return migrations[i].Version < migrations[j].Version
	})

	return migrations, nil
}

func parseMigrationFilename(filename string) (int, string, error) {
	if !strings.HasSuffix(filename, ".sql") {
		return 0, "", fmt.Errorf("invalid migration filename %q: must end with .sql", filename)
	}
	stem := strings.TrimSuffix(filename, ".sql")
	versionStr, name, found := strings.Cut(stem, "_")
	if !found || versionStr == "" || name == "" {
		return 0, "", fmt.Errorf("invalid migration filename %q: expected <NNNN>_<name>.sql", filename)
	}
	for i := 0; i < len(versionStr); i++ {
		if versionStr[i] < '0' || versionStr[i] > '9' {
			return 0, "", fmt.Errorf("invalid migration filename %q: version must be positive digits", filename)
		}
	}
	version, err := strconv.Atoi(versionStr)
	if err != nil || version <= 0 {
		return 0, "", fmt.Errorf("invalid migration filename %q: version must be > 0", filename)
	}
	return version, name, nil
}
