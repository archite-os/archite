package blob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	defaultSubBufferSize = 256
	dirPerm              = 0o700
	filePerm             = 0o600
	minDecoderMaxMemory  = uint64(4 << 20)
)

var _ ports.LogStore = (*LogStore)(nil)

type subKey struct {
	tenantID identity.TenantID
	runID    identity.BinaryUUID
}

type runLockEntry struct {
	mu   sync.Mutex
	refs int
}

type LogStore struct {
	logsDir       string
	index         ports.LogChunkIndexStore
	retention     time.Duration
	maxChunkBytes int
	enc           *zstd.Encoder
	dec           *zstd.Decoder

	runMuMapLock sync.Mutex
	runMus       map[identity.BinaryUUID]*runLockEntry

	subMu  sync.RWMutex
	closed bool
	nextID uint64
	subs   map[subKey]map[uint64]*logSubscription
}

func NewLogStore(logsDir string, index ports.LogChunkIndexStore, retention time.Duration, maxChunkBytes int) (*LogStore, error) {
	if strings.TrimSpace(logsDir) == "" {
		return nil, fmt.Errorf("%w: logsDir must not be empty", ports.ErrInvalidInput)
	}
	if index == nil {
		return nil, fmt.Errorf("%w: index store must not be nil", ports.ErrInvalidInput)
	}
	if retention <= 0 {
		return nil, fmt.Errorf("%w: retention must be > 0", ports.ErrInvalidInput)
	}
	if maxChunkBytes <= 0 || maxChunkBytes > ports.MaxLogChunkBytes {
		return nil, fmt.Errorf("%w: maxChunkBytes %d out of range (0, %d]", ports.ErrInvalidInput, maxChunkBytes, ports.MaxLogChunkBytes)
	}

	cleanDir := filepath.Clean(logsDir)
	if err := os.MkdirAll(cleanDir, dirPerm); err != nil {
		return nil, fmt.Errorf("create logs dir %s: %w", cleanDir, err)
	}

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithZeroFrames(true))
	if err != nil {
		return nil, fmt.Errorf("init zstd encoder: %w", err)
	}
	decMaxMem := max(minDecoderMaxMemory, uint64(maxChunkBytes)*16)
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(decMaxMem))
	if err != nil {
		_ = enc.Close()
		return nil, fmt.Errorf("init zstd decoder: %w", err)
	}

	return &LogStore{
		logsDir:       cleanDir,
		index:         index,
		retention:     retention,
		maxChunkBytes: maxChunkBytes,
		enc:           enc,
		dec:           dec,
		runMus:        make(map[identity.BinaryUUID]*runLockEntry),
		subs:          make(map[subKey]map[uint64]*logSubscription),
	}, nil
}

func (s *LogStore) PutChunk(ctx context.Context, chunk ports.LogChunk) (ports.LogPutResult, error) {
	if s == nil || s.index == nil {
		return ports.LogPutResult{}, errors.New("blob log store is not initialized")
	}
	if ctx == nil {
		return ports.LogPutResult{}, fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return ports.LogPutResult{}, err
	}
	if err := validateChunkInput(chunk); err != nil {
		return ports.LogPutResult{}, err
	}

	scrubbed := obs.ScrubBytes(chunk.Data)
	if len(scrubbed) == 0 {
		return ports.LogPutResult{}, nil
	}

	pieces := splitBytes(scrubbed, s.maxChunkBytes)
	compressedPieces := make([][]byte, len(pieces))
	for i, piece := range pieces {
		compressedPieces[i] = s.enc.EncodeAll(piece, nil)
	}

	createdAtUs := chunk.CreatedAtUs
	if createdAtUs == 0 {
		createdAtUs = time.Now().UTC().UnixMicro()
	}
	retainedUntilUs := createdAtUs + s.retention.Microseconds()

	relPath := path.Join(chunk.RunID.String(), chunk.NodeID.String(), chunk.AttemptID.String()+".log.zst")
	absPath, err := s.resolveSegmentPath(relPath)
	if err != nil {
		return ports.LogPutResult{}, err
	}

	unlockRun := s.lockRun(chunk.RunID)
	defer unlockRun()

	offsets, err := appendFrames(absPath, compressedPieces)
	if err != nil {
		return ports.LogPutResult{}, err
	}

	committed := make([]ports.LogChunk, 0, len(pieces))
	defer func() {
		// Fan out strictly after DB commit; publish any committed prefix even if later piece fails.
		if len(committed) > 0 {
			s.publish(chunk.TenantID, chunk.RunID, committed)
		}
	}()

	for i, piece := range pieces {
		rec, err := s.index.AppendLogChunkRecord(ctx, ports.AppendLogChunkRecordParams{
			TenantID:        chunk.TenantID,
			RunID:           chunk.RunID,
			NodeID:          chunk.NodeID,
			AttemptID:       chunk.AttemptID,
			Stream:          chunk.Stream,
			RawLen:          int64(len(piece)),
			SegmentRelPath:  relPath,
			ByteOffset:      offsets[i],
			CompressedLen:   int64(len(compressedPieces[i])),
			CreatedAtUs:     createdAtUs,
			RetainedUntilUs: retainedUntilUs,
		})
		if err != nil {
			return ports.LogPutResult{}, err
		}
		committed = append(committed, ports.LogChunk{
			TenantID:    rec.TenantID,
			RunID:       rec.RunID,
			NodeID:      rec.NodeID,
			AttemptID:   rec.AttemptID,
			RunSeq:      rec.RunSeq,
			LogSeq:      rec.LogSeq,
			Stream:      rec.Stream,
			Data:        append([]byte(nil), piece...),
			CreatedAtUs: rec.CreatedAtUs,
		})
	}

	last := committed[len(committed)-1]
	return ports.LogPutResult{
		FirstLogSeq: committed[0].LogSeq,
		LastLogSeq:  last.LogSeq,
		RunSeq:      last.RunSeq,
		Chunks:      committed,
	}, nil
}

func (s *LogStore) OpenStream(ctx context.Context, filter ports.LogFilter) ([]ports.LogChunk, error) {
	if s == nil || s.index == nil {
		return nil, errors.New("blob log store is not initialized")
	}
	if ctx == nil {
		return nil, fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	records, err := s.index.ListLogChunkRecordsAfter(ctx, filter)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return []ports.LogChunk{}, nil
	}

	opened := make(map[string]*os.File)
	defer func() {
		for _, f := range opened {
			_ = f.Close()
		}
	}()

	out := make([]ports.LogChunk, 0, len(records))
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if rec.CompressedLen <= 0 || rec.ByteOffset < 0 || rec.RawLen < 0 || rec.RawLen > int64(ports.MaxLogChunkBytes) {
			return nil, fmt.Errorf("invalid log chunk record log_seq=%d", rec.LogSeq)
		}

		f := opened[rec.SegmentRelPath]
		if f == nil {
			absPath, err := s.resolveSegmentPath(rec.SegmentRelPath)
			if err != nil {
				return nil, err
			}
			f, err = os.Open(absPath) //nolint:gosec // G304: absPath is validated within s.logsDir by resolveSegmentPath.
			if err != nil {
				return nil, fmt.Errorf("open log segment %s: %w", rec.SegmentRelPath, err)
			}
			opened[rec.SegmentRelPath] = f
		}

		compressed := make([]byte, rec.CompressedLen)
		sr := io.NewSectionReader(f, rec.ByteOffset, rec.CompressedLen)
		if _, err := io.ReadFull(sr, compressed); err != nil {
			return nil, fmt.Errorf("read log segment %s at %d: %w", rec.SegmentRelPath, rec.ByteOffset, err)
		}

		raw, err := s.dec.DecodeAll(compressed, nil)
		if err != nil {
			return nil, fmt.Errorf("decompress log chunk log_seq=%d: %w", rec.LogSeq, err)
		}
		if int64(len(raw)) != rec.RawLen {
			return nil, fmt.Errorf("log chunk log_seq=%d raw_len mismatch: got %d, want %d", rec.LogSeq, len(raw), rec.RawLen)
		}

		out = append(out, ports.LogChunk{
			TenantID:    rec.TenantID,
			RunID:       rec.RunID,
			NodeID:      rec.NodeID,
			AttemptID:   rec.AttemptID,
			RunSeq:      rec.RunSeq,
			LogSeq:      rec.LogSeq,
			Stream:      rec.Stream,
			Data:        obs.ScrubBytes(raw),
			CreatedAtUs: rec.CreatedAtUs,
		})
	}
	return out, nil
}

func (s *LogStore) Subscribe(tenantID identity.TenantID, runID identity.BinaryUUID) (ports.LogSubscription, error) {
	if s == nil {
		return nil, errors.New("blob log store is not initialized")
	}
	if err := tenantID.BinaryUUID().Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid tenant_id: %w", ports.ErrInvalidInput, err)
	}
	if err := runID.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid run_id: %w", ports.ErrInvalidInput, err)
	}

	key := subKey{tenantID: tenantID, runID: runID}

	s.subMu.Lock()
	defer s.subMu.Unlock()
	if s.closed {
		return nil, errors.New("blob log store closed")
	}

	s.nextID++
	sub := &logSubscription{
		store:  s,
		id:     s.nextID,
		key:    key,
		chunks: make(chan ports.LogChunk, defaultSubBufferSize),
		resync: make(chan struct{}, 1),
	}
	byRun := s.subs[key]
	if byRun == nil {
		byRun = make(map[uint64]*logSubscription)
		s.subs[key] = byRun
	}
	byRun[sub.id] = sub
	return sub, nil
}

func (s *LogStore) PurgeExpired(ctx context.Context, nowUs int64, batchSize int) (int64, error) {
	if s == nil || s.index == nil {
		return 0, errors.New("blob log store is not initialized")
	}
	if ctx == nil {
		return 0, fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	deleted, unref, err := s.index.PurgeExpiredLogChunkRecords(ctx, nowUs, batchSize)
	if err != nil {
		return 0, err
	}

	for _, relPath := range unref {
		absPath, err := s.resolveSegmentPath(relPath)
		if err != nil {
			return deleted, err
		}
		if err := os.Remove(absPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return deleted, fmt.Errorf("remove expired log segment %s: %w", relPath, err)
		}
		s.pruneEmptyParentDirs(filepath.Dir(absPath))
	}
	return deleted, nil
}

func (s *LogStore) Close() error {
	if s == nil {
		return nil
	}

	s.subMu.Lock()
	var toClose []*logSubscription
	if !s.closed {
		s.closed = true
		for _, byRun := range s.subs {
			for _, sub := range byRun {
				toClose = append(toClose, sub)
			}
		}
		clear(s.subs)
	}
	s.subMu.Unlock()

	for _, sub := range toClose {
		sub.closeChannels()
	}
	if s.enc != nil {
		_ = s.enc.Close()
	}
	if s.dec != nil {
		s.dec.Close()
	}
	return nil
}

func (s *LogStore) lockRun(runID identity.BinaryUUID) func() {
	s.runMuMapLock.Lock()
	entry := s.runMus[runID]
	if entry == nil {
		entry = &runLockEntry{}
		s.runMus[runID] = entry
	}
	entry.refs++
	s.runMuMapLock.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.runMuMapLock.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(s.runMus, runID)
		}
		s.runMuMapLock.Unlock()
	}
}

func (s *LogStore) publish(tenantID identity.TenantID, runID identity.BinaryUUID, chunks []ports.LogChunk) {
	key := subKey{tenantID: tenantID, runID: runID}

	// RLock keeps sub channels open during non-blocking sends; Close unlinks under Lock first.
	s.subMu.RLock()
	defer s.subMu.RUnlock()
	if s.closed {
		return
	}
	byRun := s.subs[key]
	if len(byRun) == 0 {
		return
	}

	for _, c := range chunks {
		c.Data = append([]byte(nil), c.Data...)
		for _, sub := range byRun {
			sub.deliver(c)
		}
	}
}

func (s *LogStore) removeSubscription(sub *logSubscription) {
	s.subMu.Lock()
	if !s.closed {
		if byRun := s.subs[sub.key]; byRun != nil {
			delete(byRun, sub.id)
			if len(byRun) == 0 {
				delete(s.subs, sub.key)
			}
		}
	}
	s.subMu.Unlock()
}

func (s *LogStore) resolveSegmentPath(relPath string) (string, error) {
	if strings.TrimSpace(relPath) == "" {
		return "", fmt.Errorf("%w: segment_rel_path must not be empty", ports.ErrInvalidInput)
	}
	cleanRel := filepath.Clean(filepath.FromSlash(relPath))
	if filepath.IsAbs(cleanRel) || cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: invalid segment_rel_path %q", ports.ErrInvalidInput, relPath)
	}
	absPath := filepath.Join(s.logsDir, cleanRel)
	relCheck, err := filepath.Rel(s.logsDir, absPath)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: segment_rel_path escapes logsDir: %q", ports.ErrInvalidInput, relPath)
	}
	return absPath, nil
}

func (s *LogStore) pruneEmptyParentDirs(dir string) {
	for dir != s.logsDir && strings.HasPrefix(dir, s.logsDir+string(filepath.Separator)) {
		if err := os.Remove(dir); err != nil {
			return
		}
		dir = filepath.Dir(dir)
	}
}

func validateChunkInput(chunk ports.LogChunk) error {
	if err := chunk.TenantID.BinaryUUID().Validate(); err != nil {
		return fmt.Errorf("%w: invalid tenant_id: %w", ports.ErrInvalidInput, err)
	}
	if err := chunk.RunID.Validate(); err != nil {
		return fmt.Errorf("%w: invalid run_id: %w", ports.ErrInvalidInput, err)
	}
	if err := chunk.NodeID.Validate(); err != nil {
		return fmt.Errorf("%w: invalid node_id: %w", ports.ErrInvalidInput, err)
	}
	if err := chunk.AttemptID.Validate(); err != nil {
		return fmt.Errorf("%w: invalid attempt_id: %w", ports.ErrInvalidInput, err)
	}
	if !chunk.Stream.Valid() {
		return fmt.Errorf("%w: invalid log stream %q", ports.ErrInvalidInput, chunk.Stream)
	}
	if chunk.CreatedAtUs < 0 {
		return fmt.Errorf("%w: created_at_us must be >= 0", ports.ErrInvalidInput)
	}
	return nil
}

func splitBytes(b []byte, maxLen int) [][]byte {
	if len(b) <= maxLen {
		return [][]byte{b}
	}
	n := (len(b) + maxLen - 1) / maxLen
	out := make([][]byte, 0, n)
	for len(b) > 0 {
		end := min(len(b), maxLen)
		out = append(out, b[:end])
		b = b[end:]
	}
	return out
}

func appendFrames(absPath string, frames [][]byte) ([]int64, error) {
	if err := os.MkdirAll(filepath.Dir(absPath), dirPerm); err != nil {
		return nil, fmt.Errorf("create segment dir: %w", err)
	}
	f, err := os.OpenFile(absPath, os.O_CREATE|os.O_WRONLY, filePerm) //nolint:gosec // G304: absPath is validated within logsDir by resolveSegmentPath.
	if err != nil {
		return nil, fmt.Errorf("open segment %s: %w", absPath, err)
	}
	defer func() {
		_ = f.Close()
	}()

	offset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, fmt.Errorf("seek segment end %s: %w", absPath, err)
	}

	offsets := make([]int64, len(frames))
	for i, frame := range frames {
		offsets[i] = offset
		if err := writeAll(f, frame); err != nil {
			return nil, fmt.Errorf("write segment %s: %w", absPath, err)
		}
		offset += int64(len(frame))
	}
	if err := f.Sync(); err != nil {
		return nil, fmt.Errorf("sync segment %s: %w", absPath, err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("close segment %s: %w", absPath, err)
	}
	return offsets, nil
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

type logSubscription struct {
	store     *LogStore
	id        uint64
	key       subKey
	chunks    chan ports.LogChunk
	resync    chan struct{}
	slow      atomic.Bool
	closeOnce sync.Once
}

func (sub *logSubscription) Chunks() <-chan ports.LogChunk {
	return sub.chunks
}

func (sub *logSubscription) Resync() <-chan struct{} {
	return sub.resync
}

func (sub *logSubscription) Close() {
	if sub == nil {
		return
	}
	if sub.store != nil {
		sub.store.removeSubscription(sub)
	}
	sub.closeChannels()
}

func (sub *logSubscription) deliver(chunk ports.LogChunk) {
	if sub.slow.Load() {
		return
	}
	select {
	case sub.chunks <- chunk:
	default:
		sub.slow.Store(true)
		select {
		case sub.resync <- struct{}{}:
		default:
		}
	}
}

func (sub *logSubscription) closeChannels() {
	sub.closeOnce.Do(func() {
		close(sub.chunks)
		close(sub.resync)
	})
}
