package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestLogsStore_AppendFilterAnd7DayPurge(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	runID := mustUUIDv7(t, 3001)
	nodeA := mustUUIDv7(t, 3002)
	nodeB := mustUUIDv7(t, 3003)
	att1 := mustUUIDv7(t, 3004)
	att2 := mustUUIDv7(t, 3005)

	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		ScopeID:          "repo/logs",
		Objective:        "logs test",
		OccurredAtUs:     1000,
		ServerEventBytes: []byte("init"),
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}
	for _, nid := range []identity.BinaryUUID{nodeA, nodeB} {
		if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			NodeID:      nid,
			State:       ports.NodeStateRunning,
			CreatedAtUs: 1000,
		}); err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}
	}
	if _, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeA,
		AttemptID:   att1,
		StartedAtUs: 1000,
	}); err != nil {
		t.Fatalf("CreateAttempt 1: %v", err)
	}
	if _, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeB,
		AttemptID:   att2,
		StartedAtUs: 1100,
	}); err != nil {
		t.Fatalf("CreateAttempt 2: %v", err)
	}

	baseTs := int64(1_700_000_000_000_000)
	sevenDaysUs := (7 * 24 * time.Hour).Microseconds()

	r1, err := store.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          runID,
		NodeID:         nodeA,
		AttemptID:      att1,
		Stream:         ports.LogStreamStdout,
		RawLen:         100,
		SegmentRelPath: "run1/nodeA/att1.log.zst",
		ByteOffset:     0,
		CompressedLen:  50,
		CreatedAtUs:    baseTs,
	})
	if err != nil {
		t.Fatalf("AppendLogChunkRecord 1: %v", err)
	}
	if r1.LogSeq != 1 || r1.RunSeq != 1 || r1.RetainedUntilUs != baseTs+sevenDaysUs {
		t.Fatalf("unexpected record 1: %+v", r1)
	}

	r2, err := store.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
		TenantID:        identity.SoloLocalTenantUUID,
		RunID:           runID,
		NodeID:          nodeB,
		AttemptID:       att2,
		Stream:          ports.LogStreamStderr,
		RawLen:          200,
		SegmentRelPath:  "run1/nodeB/att2.log.zst",
		ByteOffset:      0,
		CompressedLen:   80,
		CreatedAtUs:     baseTs + 10_000_000,
		RetainedUntilUs: baseTs + sevenDaysUs + 10_000_000,
	})
	if err != nil {
		t.Fatalf("AppendLogChunkRecord 2: %v", err)
	}
	if r2.LogSeq != 2 {
		t.Fatalf("r2.LogSeq = %d, want 2", r2.LogSeq)
	}

	// Filter by after_log_seq, node_id, attempt_id, and cross-tenant isolation.
	all, err := store.ListLogChunkRecordsAfter(ctx, ports.LogFilter{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterLogSeq: 0,
	})
	if err != nil || len(all) != 2 {
		t.Fatalf("ListLogChunkRecordsAfter all = (%d, %v), want 2", len(all), err)
	}

	filteredNode, err := store.ListLogChunkRecordsAfter(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
		NodeID:   &nodeB,
	})
	if err != nil || len(filteredNode) != 1 || filteredNode[0].LogSeq != 2 {
		t.Fatalf("ListLogChunkRecordsAfter nodeB = (%+v, %v), want [seq=2]", filteredNode, err)
	}

	crossTenant, err := store.ListLogChunkRecordsAfter(ctx, ports.LogFilter{
		TenantID: identity.PlatformTenantUUID,
		RunID:    runID,
	})
	if err != nil || len(crossTenant) != 0 {
		t.Fatalf("cross-tenant ListLogChunkRecordsAfter = (%+v, %v), want empty", crossTenant, err)
	}

	// Purge at baseTs + 7d + 1s deletes r1 and reports att1.log.zst as unreferenced while keeping r2.
	deleted, unref, err := store.PurgeExpiredLogChunkRecords(ctx, baseTs+sevenDaysUs+1_000_000, 10)
	if err != nil {
		t.Fatalf("PurgeExpiredLogChunkRecords: %v", err)
	}
	if deleted != 1 || len(unref) != 1 || unref[0] != "run1/nodeA/att1.log.zst" {
		t.Fatalf("purge=(deleted=%d, unref=%v), want (1, [run1/nodeA/att1.log.zst])", deleted, unref)
	}

	// Monotonic next_log_seq must NOT reset after purge deletes old rows.
	r3, err := store.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          runID,
		NodeID:         nodeB,
		AttemptID:      att2,
		Stream:         ports.LogStreamVerifier,
		RawLen:         64,
		SegmentRelPath: "run1/nodeB/att2.log.zst",
		ByteOffset:     80,
		CompressedLen:  30,
		CreatedAtUs:    baseTs + sevenDaysUs + 2_000_000,
	})
	if err != nil {
		t.Fatalf("AppendLogChunkRecord 3: %v", err)
	}
	if r3.LogSeq != 3 {
		t.Fatalf("r3.LogSeq = %d, want 3 (must not reset after purge)", r3.LogSeq)
	}

	// Invalid raw_len > 64 KiB and invalid stream are rejected fail-closed.
	if _, err := store.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          runID,
		NodeID:         nodeB,
		AttemptID:      att2,
		Stream:         ports.LogStreamStdout,
		RawLen:         ports.MaxLogChunkBytes + 1,
		SegmentRelPath: "seg",
		CompressedLen:  10,
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("raw_len > 64KiB err = %v, want ErrInvalidInput", err)
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(ctx,
			"INSERT INTO log_chunks (tenant_id, run_id, node_id, attempt_id, log_seq, run_seq, stream, raw_len, segment_rel_path, byte_offset, compressed_len, created_at_us, retained_until_us) VALUES (?, ?, ?, ?, 99, 1, 'bad', 1, 'seg', 0, 1, 1, 1)",
			identity.SoloLocalTenantUUID, runID, nodeB, att2)
		return execErr
	}); err == nil {
		t.Fatal("expected CHECK constraint error for invalid log stream")
	}
}
