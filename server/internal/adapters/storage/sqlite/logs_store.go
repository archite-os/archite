package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	defaultLogChunkLimit   = 500
	maxLogChunkLimit       = 2000
	defaultLogPurgeBatch   = 100
	maxLogPurgeBatch       = 500
	defaultLogRetentionTTL = 7 * 24 * time.Hour
)

var _ ports.LogChunkIndexStore = (*ControlPlaneStore)(nil)

func (s *ControlPlaneStore) AppendLogChunkRecord(ctx context.Context, params ports.AppendLogChunkRecordParams) (ports.LogChunkRecord, error) {
	if s == nil || s.db == nil {
		return ports.LogChunkRecord{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.LogChunkRecord{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.LogChunkRecord{}, err
	}
	if err := validateBinaryUUID("node_id", params.NodeID); err != nil {
		return ports.LogChunkRecord{}, err
	}
	if err := validateBinaryUUID("attempt_id", params.AttemptID); err != nil {
		return ports.LogChunkRecord{}, err
	}
	if !params.Stream.Valid() {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: invalid log stream %q", ports.ErrInvalidInput, params.Stream)
	}
	if params.RawLen < 0 || params.RawLen > ports.MaxLogChunkBytes {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: raw_len %d out of range [0, %d]", ports.ErrInvalidInput, params.RawLen, ports.MaxLogChunkBytes)
	}
	if strings.TrimSpace(params.SegmentRelPath) == "" {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: segment_rel_path must not be empty", ports.ErrInvalidInput)
	}
	if params.ByteOffset < 0 {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: byte_offset must be >= 0", ports.ErrInvalidInput)
	}
	if params.CompressedLen <= 0 {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: compressed_len must be > 0", ports.ErrInvalidInput)
	}
	if params.CreatedAtUs < 0 {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: created_at_us must be >= 0", ports.ErrInvalidInput)
	}
	createdAtUs := params.CreatedAtUs
	if createdAtUs == 0 {
		createdAtUs = time.Now().UTC().UnixMicro()
	}
	retainedUntilUs := params.RetainedUntilUs
	if retainedUntilUs == 0 {
		retainedUntilUs = createdAtUs + defaultLogRetentionTTL.Microseconds()
	}
	if retainedUntilUs < createdAtUs {
		return ports.LogChunkRecord{}, fmt.Errorf("%w: retained_until_us must be >= created_at_us", ports.ErrInvalidInput)
	}

	var out ports.LogChunkRecord
	err := s.InWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		seqRow, err := q.AllocNextLogSeq(txCtx, sqlcgen.AllocNextLogSeqParams{
			TenantID: params.TenantID,
			RunID:    params.RunID,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		logSeq := seqRow.NextLogSeq - 1
		runSeq := max(int64(1), seqRow.NextRunSeq-1)

		row, err := q.InsertLogChunk(txCtx, sqlcgen.InsertLogChunkParams{
			TenantID:        params.TenantID,
			RunID:           params.RunID,
			NodeID:          params.NodeID,
			AttemptID:       params.AttemptID,
			LogSeq:          logSeq,
			RunSeq:          runSeq,
			Stream:          string(params.Stream),
			RawLen:          params.RawLen,
			SegmentRelPath:  params.SegmentRelPath,
			ByteOffset:      params.ByteOffset,
			CompressedLen:   params.CompressedLen,
			CreatedAtUs:     createdAtUs,
			RetainedUntilUs: retainedUntilUs,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		out = toPortLogChunkRecord(row)
		return nil
	})
	if err != nil {
		return ports.LogChunkRecord{}, err
	}
	return out, nil
}

func (s *ControlPlaneStore) ListLogChunkRecordsAfter(ctx context.Context, filter ports.LogFilter) ([]ports.LogChunkRecord, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(filter.TenantID); err != nil {
		return nil, err
	}
	if err := validateBinaryUUID("run_id", filter.RunID); err != nil {
		return nil, err
	}
	if filter.AfterLogSeq < 0 {
		return nil, fmt.Errorf("%w: after_log_seq must be >= 0", ports.ErrInvalidInput)
	}

	var filterNode int64
	nodeID := filter.RunID
	if filter.NodeID != nil {
		if err := validateBinaryUUID("node_id", *filter.NodeID); err != nil {
			return nil, err
		}
		filterNode = 1
		nodeID = *filter.NodeID
	}

	var filterAttempt int64
	attemptID := filter.RunID
	if filter.AttemptID != nil {
		if err := validateBinaryUUID("attempt_id", *filter.AttemptID); err != nil {
			return nil, err
		}
		filterAttempt = 1
		attemptID = *filter.AttemptID
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = defaultLogChunkLimit
	}
	if limit > maxLogChunkLimit {
		limit = maxLogChunkLimit
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	rows, err := sqlcgen.New(dbtx).ListLogChunksAfter(ctx, sqlcgen.ListLogChunksAfterParams{
		TenantID:      filter.TenantID,
		RunID:         filter.RunID,
		AfterLogSeq:   filter.AfterLogSeq,
		FilterNode:    filterNode,
		NodeID:        nodeID,
		FilterAttempt: filterAttempt,
		AttemptID:     attemptID,
		RowLimit:      int64(limit),
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}

	out := make([]ports.LogChunkRecord, len(rows))
	for i, r := range rows {
		out[i] = toPortLogChunkRecord(r)
	}
	return out, nil
}

func (s *ControlPlaneStore) PurgeExpiredLogChunkRecords(ctx context.Context, nowUs int64, batchSize int) (int64, []string, error) {
	if s == nil || s.db == nil {
		return 0, nil, errors.New("sqlite control plane store db must not be nil")
	}
	if nowUs <= 0 {
		nowUs = time.Now().UTC().UnixMicro()
	}
	if batchSize <= 0 {
		batchSize = defaultLogPurgeBatch
	}
	if batchSize > maxLogPurgeBatch {
		batchSize = maxLogPurgeBatch
	}

	// Peek on reader pool so idle purge ticks acquire zero writer lock.
	candidates, err := sqlcgen.New(s.db.Reader()).SelectExpiredLogChunksBatch(ctx, sqlcgen.SelectExpiredLogChunksBatchParams{
		NowUs:      nowUs,
		BatchLimit: int64(batchSize),
	})
	if err != nil {
		return 0, nil, mapSQLiteError(err)
	}
	if len(candidates) == 0 {
		return 0, []string{}, nil
	}

	var deleted int64
	var unreferenced []string
	err = s.db.WithBackgroundWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		expired, err := q.SelectExpiredLogChunksBatch(txCtx, sqlcgen.SelectExpiredLogChunksBatchParams{
			NowUs:      nowUs,
			BatchLimit: int64(batchSize),
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		if len(expired) == 0 {
			return nil
		}

		seenSegments := make(map[string]struct{})
		segmentOrder := make([]string, 0)
		for _, row := range expired {
			n, err := q.DeleteLogChunk(txCtx, sqlcgen.DeleteLogChunkParams{
				TenantID: row.TenantID,
				RunID:    row.RunID,
				LogSeq:   row.LogSeq,
			})
			if err != nil {
				return mapSQLiteError(err)
			}
			deleted += n
			if _, ok := seenSegments[row.SegmentRelPath]; !ok {
				seenSegments[row.SegmentRelPath] = struct{}{}
				segmentOrder = append(segmentOrder, row.SegmentRelPath)
			}
		}

		for _, segPath := range segmentOrder {
			cnt, err := q.CountLogChunksBySegment(txCtx, segPath)
			if err != nil {
				return mapSQLiteError(err)
			}
			if cnt == 0 {
				unreferenced = append(unreferenced, segPath)
			}
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	if unreferenced == nil {
		unreferenced = []string{}
	}
	return deleted, unreferenced, nil
}

func toPortLogChunkRecord(row sqlcgen.LogChunk) ports.LogChunkRecord {
	return ports.LogChunkRecord{
		TenantID:        row.TenantID,
		RunID:           row.RunID,
		NodeID:          row.NodeID,
		AttemptID:       row.AttemptID,
		LogSeq:          row.LogSeq,
		RunSeq:          row.RunSeq,
		Stream:          ports.LogStreamName(row.Stream),
		RawLen:          row.RawLen,
		SegmentRelPath:  row.SegmentRelPath,
		ByteOffset:      row.ByteOffset,
		CompressedLen:   row.CompressedLen,
		CreatedAtUs:     row.CreatedAtUs,
		RetainedUntilUs: row.RetainedUntilUs,
	}
}
