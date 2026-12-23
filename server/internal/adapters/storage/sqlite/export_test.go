package sqlite

import (
	"context"
	"database/sql"
)

// SetAfterEmitHook installs a test seam invoked at the end of AtomicEmit
// inside the write transaction, before commit. Test-only: single-goroutine,
// call before any AtomicEmit on the same store. Pass nil to clear.
func (s *ControlPlaneStore) SetAfterEmitHook(fn func(ctx context.Context, tx *sql.Tx) error) {
	s.afterEmitHook = fn
}
