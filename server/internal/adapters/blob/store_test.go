package blob_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"go.uber.org/goleak"

	"github.com/archite-os/archite/server/internal/adapters/blob"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func openTestSQLite(t *testing.T) *sqlite.ControlPlaneStore {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	if err := migrations.Migrate(ctx, db); err != nil {
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}
	return sqlite.NewControlPlaneStore(db)
}

func mustUUIDv7(t *testing.T) identity.BinaryUUID {
	t.Helper()
	id, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	return id
}

func seedRunNodeAttempt(t *testing.T, store *sqlite.ControlPlaneStore) (identity.BinaryUUID, identity.BinaryUUID, identity.BinaryUUID) {
	t.Helper()
	ctx := context.Background()
	runID := mustUUIDv7(t)
	nodeID := mustUUIDv7(t)
	attemptID := mustUUIDv7(t)

	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		ScopeID:          "repo/blob",
		Objective:        "blob store test",
		OccurredAtUs:     1000,
		ServerEventBytes: []byte("init"),
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeID,
		State:       ports.NodeStateRunning,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	if _, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeID,
		AttemptID:   attemptID,
		StartedAtUs: 1000,
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	return runID, nodeID, attemptID
}

func seedAttempt(t *testing.T, store *sqlite.ControlPlaneStore, runID, nodeID identity.BinaryUUID) identity.BinaryUUID {
	t.Helper()
	ctx := context.Background()
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeID,
		State:       ports.NodeStateRunning,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}
	attemptID := mustUUIDv7(t)
	if _, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeID,
		AttemptID:   attemptID,
		StartedAtUs: 1000,
	}); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	return attemptID
}

func TestNewLogStore_ValidationFailClosed(t *testing.T) {
	cp := openTestSQLite(t)
	dir := t.TempDir()

	cases := []struct {
		name      string
		logsDir   string
		index     ports.LogChunkIndexStore
		retention time.Duration
		maxBytes  int
	}{
		{name: "empty_dir", logsDir: "", index: cp, retention: time.Hour, maxBytes: 1024},
		{name: "whitespace_dir", logsDir: "   ", index: cp, retention: time.Hour, maxBytes: 1024},
		{name: "nil_index", logsDir: dir, index: nil, retention: time.Hour, maxBytes: 1024},
		{name: "zero_retention", logsDir: dir, index: cp, retention: 0, maxBytes: 1024},
		{name: "negative_retention", logsDir: dir, index: cp, retention: -time.Second, maxBytes: 1024},
		{name: "zero_max_chunk", logsDir: dir, index: cp, retention: time.Hour, maxBytes: 0},
		{name: "negative_max_chunk", logsDir: dir, index: cp, retention: time.Hour, maxBytes: -1},
		{name: "oversized_max_chunk", logsDir: dir, index: cp, retention: time.Hour, maxBytes: ports.MaxLogChunkBytes + 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := blob.NewLogStore(tc.logsDir, tc.index, tc.retention, tc.maxBytes); !errors.Is(err, ports.ErrInvalidInput) {
				t.Fatalf("NewLogStore error = %v, want ErrInvalidInput", err)
			}
		})
	}
}

func TestLogStore_ZstRoundtripMagicAndSecretRedaction(t *testing.T) {
	cp := openTestSQLite(t)
	logsDir := filepath.Join(t.TempDir(), "logs")
	store, err := blob.NewLogStore(logsDir, cp, 7*24*time.Hour, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	runID, nodeID, attemptID := seedRunNodeAttempt(t, cp)

	secret1 := "sk-ant-supersecretkey1234567890"
	secret2 := "bearer_tok_secret_value_abc"
	raw := []byte("hello line\n" + secret1 + "\nAuthorization: Bearer " + secret2 + "\npassword=my_db_pass\n")

	res, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamStdout,
		Data:      raw,
	})
	if err != nil {
		t.Fatalf("PutChunk: %v", err)
	}
	if res.FirstLogSeq != 1 || res.LastLogSeq != 1 || len(res.Chunks) != 1 {
		t.Fatalf("unexpected PutChunk result: %+v", res)
	}

	segPath := filepath.Join(logsDir, runID.String(), nodeID.String(), attemptID.String()+".log.zst")
	onDisk, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	zstdMagic := []byte{0x28, 0xb5, 0x2f, 0xfd}
	if len(onDisk) < 4 || !bytes.Equal(onDisk[:4], zstdMagic) {
		t.Fatalf("segment header = %x, want zstd magic %x", onDisk[:min(4, len(onDisk))], zstdMagic)
	}

	// Decompress raw .log.zst directly to ensure plaintext secrets never hit disk.
	dec, err := zstd.NewReader(bytes.NewReader(onDisk), zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	decompressedOnDisk, err := io.ReadAll(dec)
	dec.Close()
	if err != nil {
		t.Fatalf("ReadAll zstd: %v", err)
	}
	for _, secret := range []string{secret1, secret2, "my_db_pass"} {
		if bytes.Contains(decompressedOnDisk, []byte(secret)) {
			t.Fatalf("plaintext secret %q found inside .log.zst on disk", secret)
		}
	}
	if !bytes.Contains(decompressedOnDisk, []byte(obs.RedactedSecret)) {
		t.Fatalf("expected %s in decompressed .log.zst, got %q", obs.RedactedSecret, decompressedOnDisk)
	}

	got, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
	})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("OpenStream len = %d, want 1", len(got))
	}
	if !bytes.Equal(got[0].Data, decompressedOnDisk) {
		t.Fatalf("OpenStream data mismatch: got %q, want %q", got[0].Data, decompressedOnDisk)
	}

	// Defensive scrub on read: inject a raw unredacted zstd frame directly into DB+disk and read via OpenStream.
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer func() { _ = enc.Close() }()
	unscrubbedPayload := []byte("late leak ghp_1234567890abcdefghijklmnop\n")
	frame := enc.EncodeAll(unscrubbedPayload, nil)

	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile append: %v", err)
	}
	offset := int64(len(onDisk))
	if _, err := f.Write(frame); err != nil {
		_ = f.Close()
		t.Fatalf("Write frame: %v", err)
	}
	_ = f.Close()

	if _, err := cp.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          runID,
		NodeID:         nodeID,
		AttemptID:      attemptID,
		Stream:         ports.LogStreamStderr,
		RawLen:         int64(len(unscrubbedPayload)),
		SegmentRelPath: filepath.ToSlash(filepath.Join(runID.String(), nodeID.String(), attemptID.String()+".log.zst")),
		ByteOffset:     offset,
		CompressedLen:  int64(len(frame)),
		CreatedAtUs:    2000,
	}); err != nil {
		t.Fatalf("AppendLogChunkRecord: %v", err)
	}

	gotAfter, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterLogSeq: 1,
	})
	if err != nil || len(gotAfter) != 1 {
		t.Fatalf("OpenStream defensive scrub = (%d, %v), want 1", len(gotAfter), err)
	}
	if bytes.Contains(gotAfter[0].Data, []byte("ghp_1234567890abcdefghijklmnop")) {
		t.Fatalf("OpenStream failed defensive scrub on read: %q", gotAfter[0].Data)
	}
	if !bytes.Contains(gotAfter[0].Data, []byte(obs.RedactedSecret)) {
		t.Fatalf("OpenStream expected %s, got %q", obs.RedactedSecret, gotAfter[0].Data)
	}
}

func TestLogStore_SplitOver64KiBAndExactReassembly(t *testing.T) {
	cp := openTestSQLite(t)
	logsDir := filepath.Join(t.TempDir(), "logs")
	store, err := blob.NewLogStore(logsDir, cp, 7*24*time.Hour, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	// Intentionally skip store.Close() here too so goleak verifies zero background goroutines leak.

	ctx := context.Background()
	runID, nodeID, attemptID := seedRunNodeAttempt(t, cp)

	// 150 KiB payload -> 3 chunks (64 KiB, 64 KiB, 22 KiB).
	totalLen := 150 * 1024
	input := make([]byte, totalLen)
	for i := range input {
		input[i] = byte('a' + (i % 26))
	}

	res, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamStdout,
		Data:      input,
	})
	if err != nil {
		t.Fatalf("PutChunk: %v", err)
	}
	if res.FirstLogSeq != 1 || res.LastLogSeq != 3 || len(res.Chunks) != 3 {
		t.Fatalf("PutChunk result = (first=%d, last=%d, n=%d), want (1, 3, 3)", res.FirstLogSeq, res.LastLogSeq, len(res.Chunks))
	}

	chunks, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
	})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if len(chunks) != 3 {
		t.Fatalf("OpenStream len = %d, want 3", len(chunks))
	}

	var reassembled bytes.Buffer
	for i, c := range chunks {
		if len(c.Data) == 0 || len(c.Data) > ports.MaxLogChunkBytes {
			t.Fatalf("chunk[%d] len = %d, want (0, %d]", i, len(c.Data), ports.MaxLogChunkBytes)
		}
		if c.LogSeq != int64(i+1) {
			t.Fatalf("chunk[%d].LogSeq = %d, want %d", i, c.LogSeq, i+1)
		}
		reassembled.Write(c.Data)
	}
	if !bytes.Equal(reassembled.Bytes(), input) {
		t.Fatalf("reassembled len = %d, want %d (content mismatch)", reassembled.Len(), len(input))
	}

	// Whole concatenated .log.zst stream must also decode cleanly as a single zstd stream.
	segPath := filepath.Join(logsDir, runID.String(), nodeID.String(), attemptID.String()+".log.zst")
	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("os.Open(%s): %v", segPath, err)
	}
	defer func() { _ = f.Close() }()
	dec, err := zstd.NewReader(f, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer dec.Close()
	streamDecoded, err := io.ReadAll(dec)
	if err != nil {
		t.Fatalf("ReadAll concatenated .zst: %v", err)
	}
	if !bytes.Equal(streamDecoded, input) {
		t.Fatalf("concatenated .zst decoded mismatch: len=%d, want=%d", len(streamDecoded), len(input))
	}
}

func TestLogStore_OpenStreamFiltersAndResume(t *testing.T) {
	cp := openTestSQLite(t)
	store, err := blob.NewLogStore(t.TempDir(), cp, 7*24*time.Hour, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	runID, nodeA, attA := seedRunNodeAttempt(t, cp)
	nodeB := mustUUIDv7(t)
	attB := seedAttempt(t, cp, runID, nodeB)

	puts := []struct {
		node    identity.BinaryUUID
		attempt identity.BinaryUUID
		stream  ports.LogStreamName
		text    string
	}{
		{nodeA, attA, ports.LogStreamStdout, "a1\n"},
		{nodeB, attB, ports.LogStreamStderr, "b1\n"},
		{nodeA, attA, ports.LogStreamVerifier, "a2\n"},
		{nodeB, attB, ports.LogStreamStdout, "b2\n"},
	}
	for _, p := range puts {
		if _, err := store.PutChunk(ctx, ports.LogChunk{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     runID,
			NodeID:    p.node,
			AttemptID: p.attempt,
			Stream:    p.stream,
			Data:      []byte(p.text),
		}); err != nil {
			t.Fatalf("PutChunk: %v", err)
		}
	}

	resumed, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterLogSeq: 2,
	})
	if err != nil || len(resumed) != 2 || resumed[0].LogSeq != 3 || resumed[1].LogSeq != 4 {
		t.Fatalf("resume after 2 = (%+v, %v), want seq [3, 4]", resumed, err)
	}

	byNode, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
		NodeID:   &nodeB,
	})
	if err != nil || len(byNode) != 2 || string(byNode[0].Data) != "b1\n" || string(byNode[1].Data) != "b2\n" {
		t.Fatalf("filter by nodeB = (%+v, %v)", byNode, err)
	}

	byAttemptResume, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AttemptID:   &attA,
		AfterLogSeq: 1,
	})
	if err != nil || len(byAttemptResume) != 1 || byAttemptResume[0].LogSeq != 3 || byAttemptResume[0].Stream != ports.LogStreamVerifier {
		t.Fatalf("filter by attA after 1 = (%+v, %v)", byAttemptResume, err)
	}
}

func TestLogStore_ConcurrentStdoutStderrMonotonicAndSubscribe(t *testing.T) {
	cp := openTestSQLite(t)
	store, err := blob.NewLogStore(t.TempDir(), cp, 7*24*time.Hour, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	runID, nodeID, attemptID := seedRunNodeAttempt(t, cp)

	sub, err := store.Subscribe(identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	const workers = 4
	const perWorker = 25
	total := workers * perWorker

	var wg sync.WaitGroup
	errs := make(chan error, total)
	streams := []ports.LogStreamName{ports.LogStreamStdout, ports.LogStreamStderr}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_, putErr := store.PutChunk(ctx, ports.LogChunk{
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     runID,
					NodeID:    nodeID,
					AttemptID: attemptID,
					Stream:    streams[worker%len(streams)],
					Data:      []byte(strings.Repeat("x", 64)),
				})
				if putErr != nil {
					errs <- putErr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for putErr := range errs {
		t.Fatalf("concurrent PutChunk error: %v", putErr)
	}

	got, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
	})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if len(got) != total {
		t.Fatalf("OpenStream len = %d, want %d", len(got), total)
	}
	for i, c := range got {
		wantSeq := int64(i + 1)
		if c.LogSeq != wantSeq {
			t.Fatalf("OpenStream[%d].LogSeq = %d, want %d", i, c.LogSeq, wantSeq)
		}
	}

	// Subscriber must observe strictly monotonic 1..total post-commit chunks.
	for i := 0; i < total; i++ {
		select {
		case c := <-sub.Chunks():
			wantSeq := int64(i + 1)
			if c.LogSeq != wantSeq {
				t.Fatalf("sub chunk[%d].LogSeq = %d, want %d", i, c.LogSeq, wantSeq)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for subscriber chunk %d", i+1)
		}
	}
	sub.Close()
	sub.Close() // idempotent close
}

func TestLogStore_SubscribeOverflowAndPostCommit(t *testing.T) {
	cp := openTestSQLite(t)
	failing := &failAfterNIndex{inner: cp, failOnCall: 2}
	store, err := blob.NewLogStore(t.TempDir(), failing, 7*24*time.Hour, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	runID, nodeID, attemptID := seedRunNodeAttempt(t, cp)

	sub, err := store.Subscribe(identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	// Call 1 commits -> subscriber receives seq 1.
	if _, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamStdout,
		Data:      []byte("first\n"),
	}); err != nil {
		t.Fatalf("PutChunk 1: %v", err)
	}
	// Call 2 fails in index -> must NOT notify subscriber.
	if _, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamStdout,
		Data:      []byte("failed\n"),
	}); err == nil {
		t.Fatal("expected PutChunk 2 to fail on injected index error")
	}

	got := <-sub.Chunks()
	if got.LogSeq != 1 || string(got.Data) != "first\n" {
		t.Fatalf("unexpected sub chunk: %+v", got)
	}
	select {
	case extra := <-sub.Chunks():
		t.Fatalf("uncommitted PutChunk leaked to subscriber: %+v", extra)
	default:
	}

	// Overflow subscriber buffer (>256) without draining; PutChunk must never block and Resync must fire.
	for i := 0; i < 300; i++ {
		if _, err := store.PutChunk(ctx, ports.LogChunk{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     runID,
			NodeID:    nodeID,
			AttemptID: attemptID,
			Stream:    ports.LogStreamStdout,
			Data:      []byte("burst\n"),
		}); err != nil {
			t.Fatalf("PutChunk burst %d: %v", i, err)
		}
	}

	select {
	case <-sub.Resync():
	case <-time.After(time.Second):
		t.Fatal("expected Resync signal on subscriber overflow")
	}
}

func TestLogStore_PurgeExpiredAndMonotonicSeq(t *testing.T) {
	cp := openTestSQLite(t)
	logsDir := filepath.Join(t.TempDir(), "logs")
	retention := 7 * 24 * time.Hour
	store, err := blob.NewLogStore(logsDir, cp, retention, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	runID, nodeA, attA := seedRunNodeAttempt(t, cp)
	nodeB := mustUUIDv7(t)
	attB := seedAttempt(t, cp, runID, nodeB)

	baseTs := int64(1_700_000_000_000_000)
	if _, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeA,
		AttemptID:   attA,
		Stream:      ports.LogStreamStdout,
		Data:        []byte("old log\n"),
		CreatedAtUs: baseTs,
	}); err != nil {
		t.Fatalf("PutChunk old: %v", err)
	}
	if _, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeB,
		AttemptID:   attB,
		Stream:      ports.LogStreamStdout,
		Data:        []byte("fresh log\n"),
		CreatedAtUs: baseTs + (2 * time.Hour).Microseconds(),
	}); err != nil {
		t.Fatalf("PutChunk fresh: %v", err)
	}

	segOld := filepath.Join(logsDir, runID.String(), nodeA.String(), attA.String()+".log.zst")
	segFresh := filepath.Join(logsDir, runID.String(), nodeB.String(), attB.String()+".log.zst")

	purgeAt := baseTs + retention.Microseconds() + time.Minute.Microseconds()
	deleted, err := store.PurgeExpired(ctx, purgeAt, 10)
	if err != nil {
		t.Fatalf("PurgeExpired: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("PurgeExpired deleted = %d, want 1", deleted)
	}

	if _, err := os.Stat(segOld); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expired segment %s stat err = %v, want ErrNotExist", segOld, err)
	}
	if _, err := os.Stat(segFresh); err != nil {
		t.Fatalf("fresh segment %s missing: %v", segFresh, err)
	}

	// Subsequent PutChunk on same run must retain strictly monotonic log_seq (3).
	res, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeB,
		AttemptID:   attB,
		Stream:      ports.LogStreamVerifier,
		Data:        []byte("post purge\n"),
		CreatedAtUs: purgeAt + time.Second.Microseconds(),
	})
	if err != nil {
		t.Fatalf("PutChunk post purge: %v", err)
	}
	if res.FirstLogSeq != 3 {
		t.Fatalf("post-purge LogSeq = %d, want 3", res.FirstLogSeq)
	}

	// Verify fresh + post-purge chunks read cleanly and old chunk is gone.
	remaining, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
	})
	if err != nil || len(remaining) != 2 || remaining[0].LogSeq != 2 || remaining[1].LogSeq != 3 {
		t.Fatalf("remaining after purge = (%+v, %v), want seq [2, 3]", remaining, err)
	}
}

func TestLogStore_EmptyChunkAndPathTraversalRejected(t *testing.T) {
	cp := openTestSQLite(t)
	store, err := blob.NewLogStore(t.TempDir(), cp, time.Hour, ports.MaxLogChunkBytes)
	if err != nil {
		t.Fatalf("NewLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	runID, nodeID, attemptID := seedRunNodeAttempt(t, cp)

	// Empty chunk with valid IDs is a clean no-op.
	res, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamStdout,
		Data:      nil,
	})
	if err != nil {
		t.Fatalf("PutChunk empty: %v", err)
	}
	if res.FirstLogSeq != 0 || len(res.Chunks) != 0 {
		t.Fatalf("expected empty result for empty chunk, got %+v", res)
	}

	// Invalid stream must still fail closed even when Data is empty.
	if _, err := store.PutChunk(ctx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamName("bogus"),
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("invalid stream err = %v, want ErrInvalidInput", err)
	}

	// Path traversal in index record must be rejected fail-closed.
	if _, err := cp.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          runID,
		NodeID:         nodeID,
		AttemptID:      attemptID,
		Stream:         ports.LogStreamStdout,
		RawLen:         1,
		SegmentRelPath: "../../etc/passwd",
		ByteOffset:     0,
		CompressedLen:  10,
		CreatedAtUs:    1000,
	}); err != nil {
		t.Fatalf("AppendLogChunkRecord traversal: %v", err)
	}
	if _, err := store.OpenStream(ctx, ports.LogFilter{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("OpenStream traversal err = %v, want ErrInvalidInput", err)
	}
}

type failAfterNIndex struct {
	inner      ports.LogChunkIndexStore
	mu         sync.Mutex
	calls      int
	failOnCall int
}

func (f *failAfterNIndex) AppendLogChunkRecord(ctx context.Context, params ports.AppendLogChunkRecordParams) (ports.LogChunkRecord, error) {
	f.mu.Lock()
	f.calls++
	c := f.calls
	f.mu.Unlock()
	if c == f.failOnCall {
		return ports.LogChunkRecord{}, errors.New("injected append failure")
	}
	return f.inner.AppendLogChunkRecord(ctx, params)
}

func (f *failAfterNIndex) ListLogChunkRecordsAfter(ctx context.Context, filter ports.LogFilter) ([]ports.LogChunkRecord, error) {
	return f.inner.ListLogChunkRecordsAfter(ctx, filter)
}

func (f *failAfterNIndex) PurgeExpiredLogChunkRecords(ctx context.Context, nowUs int64, batchSize int) (int64, []string, error) {
	return f.inner.PurgeExpiredLogChunkRecords(ctx, nowUs, batchSize)
}
