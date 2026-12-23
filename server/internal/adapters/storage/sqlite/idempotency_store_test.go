package sqlite_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestIdempotencyStore_CommitReplayConflictRollbackAndExpiry(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	op1, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID(1000): %v", err)
	}
	op2, err := identity.DeriveSoloOperatorID("1001")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID(1001): %v", err)
	}

	t0 := time.Unix(1_700_000_000, 0).UTC()
	digestA := strings.Repeat("a", 64)
	digestB := strings.Repeat("b", 64)

	key := ports.IdempotencyKey{
		TenantID:       identity.SoloLocalTenantUUID,
		OperatorID:     op1,
		RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
		IdempotencyKey: "req-1",
	}

	// 1. Fresh execution + atomic domain write in same TX.
	runID1 := mustUUIDv7(t, 1)
	postCommitCalls := 0
	res1, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              key,
		RequestJCSSHA256: digestA,
		NowUs:            t0.UnixMicro(),
		TTL:              ports.IdempotencyTTL,
	}, func(txCtx context.Context) ([]byte, func(), error) {
		if err := store.InWriteTx(txCtx, func(ctx context.Context, tx *sql.Tx) error {
			_, execErr := tx.ExecContext(
				ctx,
				"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, ?, ?)",
				identity.SoloLocalTenantUUID,
				runID1,
				t0.UnixMicro(),
				t0.UnixMicro(),
			)
			return execErr
		}); err != nil {
			return nil, nil, err
		}
		return []byte("resp-A"), func() { postCommitCalls++ }, nil
	})
	if err != nil {
		t.Fatalf("ExecuteIdempotent fresh: %v", err)
	}
	if res1.Replayed || string(res1.ResponseBytes) != "resp-A" || postCommitCalls != 1 {
		t.Fatalf("fresh res1 = %+v postCommit=%d, want Replayed=false resp-A postCommit=1", res1, postCommitCalls)
	}

	rec, err := store.GetIdempotencyKey(ctx, key)
	if err != nil {
		t.Fatalf("GetIdempotencyKey: %v", err)
	}
	if rec.Status != ports.IdempotencyStatusCompleted ||
		rec.RequestJCSSHA256 != digestA ||
		string(rec.ResponseBytes) != "resp-A" ||
		rec.ExpiresAtUs != t0.UnixMicro()+ports.IdempotencyTTL.Microseconds() {
		t.Fatalf("unexpected stored record: %+v", rec)
	}

	// 2. Replay with same key + digest returns cached bytes without re-running fn or postCommit.
	fnCalls := 0
	res2, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              key,
		RequestJCSSHA256: digestA,
		NowUs:            t0.Add(time.Hour).UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		fnCalls++
		return []byte("should-not-run"), func() { postCommitCalls++ }, nil
	})
	if err != nil {
		t.Fatalf("ExecuteIdempotent replay: %v", err)
	}
	if !res2.Replayed || string(res2.ResponseBytes) != "resp-A" || fnCalls != 0 || postCommitCalls != 1 {
		t.Fatalf("replay = %+v fnCalls=%d postCommit=%d", res2, fnCalls, postCommitCalls)
	}

	// 3. Same key + different digest returns ErrIdempotencyConflict.
	if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              key,
		RequestJCSSHA256: digestB,
		NowUs:            t0.Add(2 * time.Hour).UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		fnCalls++
		return nil, nil, nil
	}); !errors.Is(err, ports.ErrIdempotencyConflict) || fnCalls != 0 {
		t.Fatalf("conflict err = %v fnCalls=%d, want ErrIdempotencyConflict and 0", err, fnCalls)
	}

	// 4. Different operator or RPC method is isolated.
	otherOpKey := key
	otherOpKey.OperatorID = op2
	resOther, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              otherOpKey,
		RequestJCSSHA256: digestB,
		NowUs:            t0.Add(2 * time.Hour).UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		return []byte("resp-op2"), nil, nil
	})
	if err != nil || resOther.Replayed || string(resOther.ResponseBytes) != "resp-op2" {
		t.Fatalf("other operator = (%+v, %v), want fresh resp-op2", resOther, err)
	}

	// 4b. Different tenant is isolated (same operator, method, and key).
	otherTenantKey := key
	otherTenantKey.TenantID = identity.PlatformTenantUUID
	resOtherTenant, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              otherTenantKey,
		RequestJCSSHA256: digestB,
		NowUs:            t0.Add(2 * time.Hour).UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		return []byte("resp-platform"), nil, nil
	})
	if err != nil || resOtherTenant.Replayed || string(resOtherTenant.ResponseBytes) != "resp-platform" {
		t.Fatalf("other tenant = (%+v, %v), want fresh resp-platform (tenant isolation broken?)", resOtherTenant, err)
	}

	// 5. Mid-TX rollback leaves ZERO COMPLETED idempotency row AND ZERO domain row.
	rollbackKey := key
	rollbackKey.IdempotencyKey = "req-rollback"
	runIDRollback := mustUUIDv7(t, 2)
	sentinel := errors.New("boom mid-tx")
	_, err = store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              rollbackKey,
		RequestJCSSHA256: digestA,
		NowUs:            t0.UnixMicro(),
	}, func(txCtx context.Context) ([]byte, func(), error) {
		if err := store.InWriteTx(txCtx, func(ctx context.Context, tx *sql.Tx) error {
			_, execErr := tx.ExecContext(
				ctx,
				"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 1, ?, ?)",
				identity.SoloLocalTenantUUID,
				runIDRollback,
				t0.UnixMicro(),
				t0.UnixMicro(),
			)
			return execErr
		}); err != nil {
			return nil, nil, err
		}
		return []byte("resp-rollback"), func() { postCommitCalls++ }, sentinel
	})
	if !errors.Is(err, sentinel) || postCommitCalls != 1 {
		t.Fatalf("rollback err = %v postCommit=%d, want sentinel and postCommit=1", err, postCommitCalls)
	}
	if _, err := store.GetIdempotencyKey(ctx, rollbackKey); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("rolled-back idempotency key err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runIDRollback); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("rolled-back run err = %v, want ErrNotFound", err)
	}

	// 6. Existing IN_PROGRESS row returns ErrIdempotencyInProgress.
	inProgKey := key
	inProgKey.IdempotencyKey = "req-in-prog"
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			ctx,
			"INSERT INTO rpc_idempotency_keys (tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us) VALUES (?, ?, ?, ?, 'IN_PROGRESS', ?, NULL, ?, ?)",
			inProgKey.TenantID,
			inProgKey.OperatorID,
			inProgKey.RPCMethod,
			inProgKey.IdempotencyKey,
			digestA,
			t0.UnixMicro(),
			t0.Add(ports.IdempotencyTTL).UnixMicro(),
		)
		return err
	}); err != nil {
		t.Fatalf("insert IN_PROGRESS row: %v", err)
	}
	if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              inProgKey,
		RequestJCSSHA256: digestA,
		NowUs:            t0.Add(time.Minute).UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		fnCalls++
		return nil, nil, nil
	}); !errors.Is(err, ports.ErrIdempotencyInProgress) || fnCalls != 0 {
		t.Fatalf("in-progress err = %v fnCalls=%d, want ErrIdempotencyInProgress and 0", err, fnCalls)
	}

	// 7. Expired key (>= 24h) can be overwritten cleanly with a new payload.
	resExpiredReuse, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              key,
		RequestJCSSHA256: digestB,
		NowUs:            t0.Add(ports.IdempotencyTTL).UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		return []byte("resp-B-new"), nil, nil
	})
	if err != nil || resExpiredReuse.Replayed || string(resExpiredReuse.ResponseBytes) != "resp-B-new" {
		t.Fatalf("expired reuse = (%+v, %v), want fresh resp-B-new", resExpiredReuse, err)
	}

	// 7b. Verify overwritten row carries new digest, response, and refreshed ExpiresAtUs.
	recExpired, err := store.GetIdempotencyKey(ctx, key)
	if err != nil {
		t.Fatalf("GetIdempotencyKey after expired reuse: %v", err)
	}
	if recExpired.RequestJCSSHA256 != digestB {
		t.Fatalf("recExpired.RequestJCSSHA256 = %q, want digestB", recExpired.RequestJCSSHA256)
	}
	if string(recExpired.ResponseBytes) != "resp-B-new" {
		t.Fatalf("recExpired.ResponseBytes = %q, want resp-B-new", recExpired.ResponseBytes)
	}
	wantExpiry := t0.Add(ports.IdempotencyTTL).UnixMicro() + ports.IdempotencyTTL.Microseconds()
	if recExpired.ExpiresAtUs != wantExpiry {
		t.Fatalf("recExpired.ExpiresAtUs = %d, want %d (nowUs + IdempotencyTTL default)", recExpired.ExpiresAtUs, wantExpiry)
	}
}

func TestIdempotencyStore_PurgeBatchesAndValidation(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	op, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	digest := strings.Repeat("c", 64)
	t0 := time.Unix(1_700_000_000, 0).UTC()

	for i := 0; i < 5; i++ {
		key := ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     op,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: "k-" + string(rune('a'+i)),
		}
		if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
			Key:              key,
			RequestJCSSHA256: digest,
			NowUs:            t0.Add(time.Duration(i) * time.Minute).UnixMicro(),
			TTL:              ports.IdempotencyTTL,
		}, func(context.Context) ([]byte, func(), error) {
			return []byte{byte(i)}, nil, nil
		}); err != nil {
			t.Fatalf("seed key %d: %v", i, err)
		}
	}

	// Idle check before expiry returns 0.
	if n, err := store.PurgeExpiredIdempotencyBatch(ctx, t0.Add(23*time.Hour).UnixMicro(), 10); err != nil || n != 0 {
		t.Fatalf("idle purge = (%d, %v), want (0, nil)", n, err)
	}

	// At t0 + 24h + 2m + 30s, keys 0, 1, 2 (expired at +0m, +1m, +2m) are due.
	purgeNow := t0.Add(ports.IdempotencyTTL + 2*time.Minute + 30*time.Second).UnixMicro()
	n1, err := store.PurgeExpiredIdempotencyBatch(ctx, purgeNow, 2)
	if err != nil || n1 != 2 {
		t.Fatalf("batch 1 purge = (%d, %v), want (2, nil)", n1, err)
	}
	n2, err := store.PurgeExpiredIdempotencyBatch(ctx, purgeNow, 2)
	if err != nil || n2 != 1 {
		t.Fatalf("batch 2 purge = (%d, %v), want (1, nil)", n2, err)
	}
	n3, err := store.PurgeExpiredIdempotencyBatch(ctx, purgeNow, 2)
	if err != nil || n3 != 0 {
		t.Fatalf("batch 3 purge = (%d, %v), want (0, nil)", n3, err)
	}

	var remain int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys").Scan(&remain); err != nil {
		t.Fatalf("count remaining: %v", err)
	}
	if remain != 2 {
		t.Fatalf("remaining = %d, want 2", remain)
	}

	// Verify exact survivors: k-a..k-c purged (ErrNotFound), k-d..k-e present.
	for i := 0; i < 5; i++ {
		survivorKey := ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     op,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: "k-" + string(rune('a'+i)),
		}
		rec, err := store.GetIdempotencyKey(ctx, survivorKey)
		if i < 3 {
			if !errors.Is(err, ports.ErrNotFound) {
				t.Fatalf("k-%c err = %v, want ErrNotFound", rune('a'+i), err)
			}
		} else {
			if err != nil {
				t.Fatalf("k-%c err = %v, want present", rune('a'+i), err)
			}
			wantResp := []byte{byte(i)}
			if !bytes.Equal(rec.ResponseBytes, wantResp) {
				t.Fatalf("k-%c response = %v, want %v", rune('a'+i), rec.ResponseBytes, wantResp)
			}
		}
	}

	// Boundary: expires_at_us < now_us is strict (idempotency.sql).
	exactBoundary := t0.Add(ports.IdempotencyTTL + 3*time.Minute).UnixMicro()
	if n, err := store.PurgeExpiredIdempotencyBatch(ctx, exactBoundary, 10); err != nil || n != 0 {
		t.Fatalf("purge at exact boundary = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := store.PurgeExpiredIdempotencyBatch(ctx, exactBoundary+1, 10); err != nil || n != 1 {
		t.Fatalf("purge at exact boundary+1us = (%d, %v), want (1, nil)", n, err)
	}
	if _, err := store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
		TenantID:       identity.SoloLocalTenantUUID,
		OperatorID:     op,
		RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
		IdempotencyKey: "k-d",
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("k-d after boundary+1us err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
		TenantID:       identity.SoloLocalTenantUUID,
		OperatorID:     op,
		RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
		IdempotencyKey: "k-e",
	}); err != nil {
		t.Fatalf("k-e after boundary+1us err = %v, want present", err)
	}

	// Empty response slice persists as non-NULL empty BLOB (passes CHECK constraint).
	emptyRespKey := ports.IdempotencyKey{
		TenantID:       identity.SoloLocalTenantUUID,
		OperatorID:     op,
		RPCMethod:      "/archite.v1.ArchiteuthisService/CancelRun",
		IdempotencyKey: "k-empty",
	}
	resEmpty, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              emptyRespKey,
		RequestJCSSHA256: digest,
		NowUs:            t0.UnixMicro(),
	}, func(context.Context) ([]byte, func(), error) {
		return nil, nil, nil
	})
	if err != nil || !bytes.Equal(resEmpty.ResponseBytes, []byte{}) {
		t.Fatalf("empty resp = (%+v, %v), want empty non-nil bytes", resEmpty, err)
	}

	// Validation guards.
	if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key: ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     op,
			RPCMethod:      "/m",
			IdempotencyKey: "   ",
		},
		RequestJCSSHA256: digest,
	}, func(context.Context) ([]byte, func(), error) {
		return nil, nil, nil
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("blank key err = %v, want ErrInvalidInput", err)
	}

	if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              emptyRespKey,
		RequestJCSSHA256: "short",
	}, func(context.Context) ([]byte, func(), error) {
		return nil, nil, nil
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("short digest err = %v, want ErrInvalidInput", err)
	}
}
