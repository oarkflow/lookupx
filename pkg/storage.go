package lookupx

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ValueKind describes how a source column is written into the index.
type ValueKind uint8

const (
	ValueKeyword ValueKind = iota
	ValueText
	ValueNumber
	ValueTimeUnix
	ValueVector
)

// SourceValue is a typed reusable cell emitted by a Source.
type SourceValue struct {
	Field      FieldID
	Kind       ValueKind
	String     string
	Number     float64
	Vector     []float64
	Source     any // original datasource-facing value used in returned documents
	Normalized bool
}

// SourceRecord is reused by cursors to avoid per-row allocations.
type SourceRecord struct {
	ID     string
	Seq    uint64
	Values []SourceValue
}

func (r *SourceRecord) Reset() {
	r.ID = ""
	r.Seq = 0
	clear(r.Values)
	r.Values = r.Values[:0]
}
func (r *SourceRecord) AddKeyword(fid FieldID, value string, normalized bool) {
	if value == "" {
		return
	}
	r.Values = append(r.Values, SourceValue{Field: fid, Kind: ValueKeyword, String: value, Normalized: normalized})
}
func (r *SourceRecord) AddText(fid FieldID, value string, normalized bool) {
	if value == "" {
		return
	}
	r.Values = append(r.Values, SourceValue{Field: fid, Kind: ValueText, String: value, Normalized: normalized})
}
func (r *SourceRecord) AddNumber(fid FieldID, value float64) {
	r.Values = append(r.Values, SourceValue{Field: fid, Kind: ValueNumber, Number: value})
}
func (r *SourceRecord) AddUnixTime(fid FieldID, value int64) {
	r.Values = append(r.Values, SourceValue{Field: fid, Kind: ValueTimeUnix, Number: float64(value)})
}
func (r *SourceRecord) AddVector(fid FieldID, value []float64) {
	if len(value) == 0 {
		return
	}
	r.Values = append(r.Values, SourceValue{Field: fid, Kind: ValueVector, Vector: value})
}

// Source streams records from any backing store without loading the full dataset.
type Source interface {
	Open(ctx context.Context) (Cursor, error)
}

// ResumableSource can begin a new cursor immediately after a durable sequence
// checkpoint. Sources that do not implement it remain correct through the
// IndexFrom fallback scan, but may need to reread the source prefix.
type ResumableSource interface {
	Source
	OpenAfter(ctx context.Context, seq uint64) (Cursor, error)
}

// SourceIdentity returns a stable, non-secret fingerprint of the source query
// and connection target. It is used to reject a checkpoint from another source.
type SourceIdentity interface {
	ResumeIdentity() string
}

type Cursor interface {
	Next(ctx context.Context, dst *SourceRecord) bool
	Err() error
	Close() error
}

// CheckpointStore tracks ingestion progress for resumable database/file imports.
type CheckpointStore interface {
	Load(ctx context.Context, name string) (uint64, error)
	Save(ctx context.Context, name string, seq uint64) error
	Reset(ctx context.Context, name string) error
}

type MemoryCheckpoint struct {
	mu   sync.Mutex
	vals map[string]uint64
}

func NewMemoryCheckpoint() *MemoryCheckpoint { return &MemoryCheckpoint{vals: map[string]uint64{}} }
func (m *MemoryCheckpoint) Load(ctx context.Context, name string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.vals[name], nil
}
func (m *MemoryCheckpoint) Save(ctx context.Context, name string, seq uint64) error {
	m.mu.Lock()
	m.vals[name] = seq
	m.mu.Unlock()
	return nil
}
func (m *MemoryCheckpoint) Reset(ctx context.Context, name string) error {
	m.mu.Lock()
	delete(m.vals, name)
	m.mu.Unlock()
	return nil
}

type FileCheckpoint struct{ Path string }

var fileCheckpointMu sync.Mutex

func (f FileCheckpoint) Load(ctx context.Context, name string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	b, err := os.ReadFile(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var all map[string]uint64
	if err := json.Unmarshal(b, &all); err != nil {
		return 0, err
	}
	return all[name], nil
}
func (f FileCheckpoint) Save(ctx context.Context, name string, seq uint64) error {
	fileCheckpointMu.Lock()
	defer fileCheckpointMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	all := map[string]uint64{}
	if b, err := os.ReadFile(f.Path); err == nil {
		if err := json.Unmarshal(b, &all); err != nil {
			return fmt.Errorf("decode checkpoint file: %w", err)
		}
		if all == nil {
			all = map[string]uint64{}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	all[name] = seq
	b, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	return writeCheckpoint(ctx, f.Path, b)
}
func writeCheckpoint(ctx context.Context, path string, b []byte) error {
	if err := mkdirAllPrivate(dir(path)); err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir(path), ".checkpoint-*.tmp")
	if err != nil {
		return err
	}
	tmp := tmpFile.Name()
	if err := tmpFile.Chmod(0600); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmp)
		return err
	}
	file := tmpFile
	if _, err = file.Write(b); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return closeErr
	}
	if err := ctx.Err(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	dirFile, err := os.Open(dir(path))
	if err != nil {
		return err
	}
	if err := dirFile.Sync(); err != nil {
		_ = dirFile.Close()
		return err
	}
	if err := dirFile.Close(); err != nil {
		return err
	}
	return nil
}
func (f FileCheckpoint) Reset(ctx context.Context, name string) error {
	fileCheckpointMu.Lock()
	defer fileCheckpointMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	all := map[string]uint64{}
	if b, err := os.ReadFile(f.Path); err == nil {
		if err := json.Unmarshal(b, &all); err != nil {
			return fmt.Errorf("decode checkpoint file: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	delete(all, name)
	b, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	return writeCheckpoint(ctx, f.Path, b)
}

type BulkOptions struct {
	// Prefetch lets IndexFrom read up to one batch ahead (at most 65,536
	// records). Use with replayable sources whose values remain immutable
	// and whose Next honors cancellation. Reading may pass a failed batch.
	// SourceTook measures time outside indexing, excluding overlapped work.
	Prefetch          bool
	Name              string
	BatchSize         int
	MaxBatchBytes     int64
	MaxPartitionBytes int64
	CheckpointEvery   int
	Checkpoint        CheckpointStore
	Resume            bool
	SkipBadRecords    bool
	Progress          func(BulkProgress)
	// SourceFingerprint binds checkpoints to a source identity; when empty
	// it is derived from SourceIdentity if the source provides one.
	SourceFingerprint string
	// ExpectedBinding, when set, must match the stored checkpoint binding
	// or resume is refused with ErrCheckpointMismatch.
	ExpectedBinding *CheckpointBinding
}

type BulkProgress struct {
	SourceName           string        `json:"source_name"`
	Seen                 uint64        `json:"seen"`
	Indexed              uint64        `json:"indexed"`
	Skipped              uint64        `json:"skipped"`
	LastSeq              uint64        `json:"last_seq"`
	Partition            int           `json:"partition,omitempty"`
	Partitions           int           `json:"partitions,omitempty"`
	CurrentPartitionRows uint64        `json:"current_partition_rows,omitempty"`
	StartedAt            time.Time     `json:"started_at"`
	Took                 time.Duration `json:"took"`
}

type BulkStats struct {
	SourceName    string        `json:"source_name"`
	Seen          uint64        `json:"seen"`
	Indexed       uint64        `json:"indexed"`
	Skipped       uint64        `json:"skipped"`
	LastSeq       uint64        `json:"last_seq"`
	Took          time.Duration `json:"took"`
	SourceTook    time.Duration `json:"source_took"`
	IndexTook     time.Duration `json:"index_took"`
	RowsPerSecond float64       `json:"rows_per_second"`
}

// IndexFrom streams a Source into the index. It is safe for very large datasets
// because it reuses one SourceRecord and never buffers all rows in memory.
func (ix *Index) IndexFrom(ctx context.Context, src Source, opt BulkOptions) (BulkStats, error) {
	if opt.Name == "" {
		opt.Name = "source"
	}
	if opt.BatchSize <= 0 {
		opt.BatchSize = 4096
	}
	if opt.CheckpointEvery <= 0 {
		opt.CheckpointEvery = opt.BatchSize
	}
	started := time.Now()
	binding := CheckpointBinding{SourceFingerprint: opt.SourceFingerprint, SchemaHash: SchemaHash(ix.cfg.Schema)}
	if binding.SourceFingerprint == "" {
		binding.SourceFingerprint = SourceFingerprintOf(src)
	}
	var resumeAfter uint64
	if opt.Resume && opt.Checkpoint != nil {
		if bound, ok := opt.Checkpoint.(BoundCheckpointStore); ok {
			stored, exists, err := bound.LoadBinding(ctx, opt.Name)
			if err != nil {
				return BulkStats{}, err
			}
			if exists {
				if err := stored.verifyAgainst(binding); err != nil {
					return BulkStats{}, err
				}
				if opt.ExpectedBinding != nil {
					if err := stored.verifyAgainst(*opt.ExpectedBinding); err != nil {
						return BulkStats{}, err
					}
				}
				resumeAfter = stored.LastSeq
			}
		}
		v, err := opt.Checkpoint.Load(ctx, opt.Name)
		if err != nil {
			return BulkStats{}, err
		}
		if v > resumeAfter {
			resumeAfter = v
		}
		if v > 0 {
			ix.mu.RLock()
			empty := ix.nextDocID <= 1
			ix.mu.RUnlock()
			if empty {
				return BulkStats{}, fmt.Errorf("cannot resume from source checkpoint %d into an empty index", v)
			}
		}
	}
	var cancel context.CancelFunc
	if opt.Prefetch {
		ctx, cancel = context.WithCancel(ctx)
	}
	var cur Cursor
	var err error
	if resumeAfter > 0 {
		if resumable, ok := src.(ResumableSource); ok {
			cur, err = resumable.OpenAfter(ctx, resumeAfter)
		} else {
			cur, err = src.Open(ctx)
		}
	} else {
		cur, err = src.Open(ctx)
	}
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return BulkStats{}, err
	}
	defer cur.Close()
	if cancel != nil {
		cur = prefetch(ctx, cur, opt.BatchSize, len(ix.fieldList))
		defer cur.Close()
		defer cancel()
	}

	rec := SourceRecord{Values: make([]SourceValue, 0, len(ix.fieldList))}
	batch := make([]SourceRecord, 0, opt.BatchSize)
	var batchBytes, totalBytes uint64
	var stats BulkStats
	stats.SourceName = opt.Name
	lastCheckpointSeen := uint64(0)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		indexStarted := time.Now()
		indexed, skipped, lastSeq, err := ix.indexSourceBatch(batch, opt.SkipBadRecords)
		stats.IndexTook += time.Since(indexStarted)
		stats.Indexed += indexed
		stats.Skipped += skipped
		if lastSeq > 0 {
			stats.LastSeq = lastSeq
		}
		for i := range batch {
			clear(batch[i].Values)
			batch[i].Values = batch[i].Values[:0]
			batch[i].ID = ""
			batch[i].Seq = 0
		}
		batch = batch[:0]
		batchBytes = 0
		if err != nil {
			return err
		}
		if opt.Checkpoint != nil && stats.LastSeq > 0 && stats.Seen-lastCheckpointSeen >= uint64(opt.CheckpointEvery) {
			if err := ix.Flush(); err != nil {
				return err
			}
			if err := saveBoundCheckpoint(ctx, ix, opt, binding, stats.LastSeq); err != nil {
				return err
			}
			lastCheckpointSeen = stats.Seen
		}
		if opt.Progress != nil {
			opt.Progress(BulkProgress{SourceName: opt.Name, Seen: stats.Seen, Indexed: stats.Indexed, Skipped: stats.Skipped, LastSeq: stats.LastSeq, StartedAt: started, Took: time.Since(started)})
		}
		return nil
	}

	for cur.Next(ctx, &rec) {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		stats.Seen++
		if rec.Seq == 0 {
			rec.Seq = stats.Seen
		}
		if resumeAfter > 0 && rec.Seq <= resumeAfter {
			rec.Reset()
			continue
		}
		if rec.ID == "" {
			stats.Skipped++
			if !opt.SkipBadRecords {
				return stats, errors.New("source record missing id")
			}
			rec.Reset()
			continue
		}
		recBytes := estimateSourceRecordBytes(&rec)
		if opt.MaxPartitionBytes > 0 && estimatedLimitExceeded(uint64(opt.MaxPartitionBytes), totalBytes, recBytes) {
			return stats, fmt.Errorf("%w: IndexFrom exceeds MaxPartitionBytes %d (use partitioned build to split)", ErrTooLarge, opt.MaxPartitionBytes)
		}
		totalBytes += recBytes
		if opt.MaxBatchBytes > 0 && len(batch) > 0 && estimatedLimitExceeded(uint64(opt.MaxBatchBytes), batchBytes, recBytes) {
			if err := flush(); err != nil {
				return stats, err
			}
		}
		batchBytes += recBytes
		batch = batch[:len(batch)+1]
		slot := &batch[len(batch)-1]
		slot.ID, slot.Seq = rec.ID, rec.Seq
		if opt.Prefetch {
			slot.Values, rec.Values = rec.Values, slot.Values
		} else {
			slot.Values = append(slot.Values[:0], rec.Values...)
		}
		if len(batch) >= opt.BatchSize {
			if err := flush(); err != nil {
				return stats, err
			}
		}
		rec.Reset()
	}
	if err := cur.Err(); err != nil {
		return stats, err
	}
	if err := flush(); err != nil {
		return stats, err
	}
	if opt.Checkpoint != nil && stats.LastSeq > 0 && stats.Seen > lastCheckpointSeen {
		if err := ix.Flush(); err != nil {
			return stats, err
		}
		if err := saveBoundCheckpoint(ctx, ix, opt, binding, stats.LastSeq); err != nil {
			return stats, err
		}
	}
	stats.Took = time.Since(started)
	stats.SourceTook = stats.Took - stats.IndexTook
	if stats.Took > 0 {
		stats.RowsPerSecond = float64(stats.Indexed) / stats.Took.Seconds()
	}
	return stats, nil
}

// saveBoundCheckpoint flushes WAL first, then persists the checkpoint with
// its binding. Without a WAL the checkpoint is only valid while the index
// (or its snapshot) survives; the binding records WAL seq to detect misuse.
func saveBoundCheckpoint(ctx context.Context, ix *Index, opt BulkOptions, binding CheckpointBinding, lastSeq uint64) error {
	if bound, ok := opt.Checkpoint.(BoundCheckpointStore); ok {
		b := binding
		b.LastSeq = lastSeq
		b.WALSeq = ix.WALSeq()
		return bound.SaveBinding(ctx, opt.Name, b)
	}
	return opt.Checkpoint.Save(ctx, opt.Name, lastSeq)
}

func (ix *Index) indexSourceBatch(batch []SourceRecord, skipBad bool) (indexed, skipped, lastSeq uint64, err error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for i := range batch {
		rec := &batch[i]
		if rec.ID == "" {
			skipped++
			if !skipBad {
				return indexed, skipped, lastSeq, errors.New("source record missing id")
			}
			continue
		}
		if err := ix.applyRecordLocked(rec, true); err != nil {
			skipped++
			var walErr *walWriteError
			if !skipBad || errors.As(err, &walErr) || errors.Is(err, os.ErrClosed) {
				return indexed, skipped, lastSeq, err
			}
			continue
		}
		indexed++
		lastSeq = rec.Seq
	}
	return indexed, skipped, lastSeq, nil
}

// Validation and WAL append must precede reserving a DocID, which retires the old row.
func (ix *Index) applyRecordLocked(rec *SourceRecord, log bool) error {
	if err := ix.guardMutationLocked(); err != nil {
		return err
	}
	lim := ix.storageLimits()
	if len(rec.Values) > lim.MaxFields {
		return fmt.Errorf("%w: record has %d values (max %d)", ErrTooLarge, len(rec.Values), lim.MaxFields)
	}
	for i := range rec.Values {
		if len(rec.Values[i].String) > lim.MaxFieldBytes {
			return fmt.Errorf("%w: field value %d bytes (max %d)", ErrTooLarge, len(rec.Values[i].String), lim.MaxFieldBytes)
		}
		if len(rec.Values[i].Vector) > lim.MaxVectorDim {
			return fmt.Errorf("%w: vector dim %d (max %d)", ErrTooLarge, len(rec.Values[i].Vector), lim.MaxVectorDim)
		}
	}
	if rec.ID == "" {
		return errors.New("id required")
	}
	for i := range rec.Values {
		v := &rec.Values[i]
		sf := ix.fieldByID(v.Field)
		if sf == nil || v.Kind > ValueVector {
			return errors.New("invalid source field")
		}
		if sf.opt.Unique && v.Kind != ValueKeyword || (v.Kind == ValueVector) != (sf.opt.Kind == FieldVector || sf.opt.Dim > 0) {
			return fmt.Errorf("incompatible source value for field %q", sf.name)
		}
		switch v.Kind {
		case ValueKeyword:
			if sf.opt.Unique {
				key := v.String
				if !v.Normalized || sf.opt.Lowercase {
					key = normalizeStringByKind(sf.special, key, sf.opt.Lowercase)
				}
				if old := sf.fi.unique[key]; old != 0 && !ix.isDeletedOrExpiredLocked(old) && (ix.cfg.AppendOnly || ix.externalID(old) != rec.ID) {
					return fmt.Errorf("unique constraint violation on %s", sf.name)
				}
			}
		case ValueNumber, ValueTimeUnix:
			if math.IsNaN(v.Number) || math.IsInf(v.Number, 0) {
				return errors.New("non-finite numeric value")
			}
		case ValueVector:
			if len(v.Vector) == 0 || sf.opt.Dim > 0 && len(v.Vector) != sf.opt.Dim {
				return errors.New("vector dimension mismatch")
			}
			for _, x := range v.Vector {
				if math.IsNaN(x) || math.IsInf(x, 0) {
					return errors.New("non-finite vector")
				}
			}
		}
	}
	if log && ix.wal != nil {
		if err := ix.appendWALLocked(walRecord{Op: "row", ID: rec.ID, Values: rec.Values}); err != nil {
			return &walWriteError{err}
		}
	}
	did := ix.reserveDocLocked(rec.ID)
	w := RowWriter{ix: ix, did: did}
	for i := range rec.Values {
		v := &rec.Values[i]
		switch v.Kind {
		case ValueKeyword:
			w.keyword(v.Field, v.String, v.Normalized)
		case ValueText:
			w.text(v.Field, v.String, v.Normalized)
		case ValueNumber:
			w.number(v.Field, v.Number)
		case ValueTimeUnix:
			w.timeValue(v.Field, v.Number, v.Source)
		case ValueVector:
			sf := &ix.fieldList[v.Field]
			sf.fi.exists.AddUnsafe(did)
			ix.addVectorLocked(sf.name, did, v.Vector)
		}
	}
	if !ix.cfg.DisableSource {
		ix.docs[did] = ix.sourceRecordDoc(rec)
	}
	if _, ok := extraIndexes.Load(ix); ok {
		ix.updateTupleCompositeFromSource(rec, did)
		ix.updateGenericCompositesFromSource(rec, did)
	}
	return nil
}

type walWriteError struct{ error }

func (e *walWriteError) Unwrap() error { return e.error }

// sourceRecordDoc reconstructs a best-effort Document from a SourceRecord's
// typed values, keyed by schema field name. Bulk sources (SQL/CSV/JSONL/
// slice) emit typed SourceValue cells rather than a Document map, so without
// this, with_docs search/lookup would silently return nothing for any
// bulk-ingested record even though the fields are indexed and searchable.
func (ix *Index) sourceRecordDoc(rec *SourceRecord) Document {
	doc := make(Document, len(ix.fieldList))
	for i := range rec.Values {
		v := &rec.Values[i]
		if int(v.Field) >= len(ix.fieldList) {
			continue
		}
		name := ix.fieldList[v.Field].name
		if v.Source != nil {
			doc[name] = v.Source
			continue
		}
		switch v.Kind {
		case ValueKeyword, ValueText:
			doc[name] = v.String
		case ValueNumber, ValueTimeUnix:
			doc[name] = v.Number
		case ValueVector:
			doc[name] = v.Vector
		}
	}
	// Preserve the SELECT shape without overwriting populated values. Sparse
	// NULL columns cost one write; non-NULL columns are written only once.
	for i := range ix.fieldList {
		name := ix.fieldList[i].name
		if _, exists := doc[name]; !exists {
			doc[name] = nil
		}
	}
	return doc
}

func (ix *Index) indexSourceRecord(rec *SourceRecord) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.applyRecordLocked(rec, true)
}

// SliceSource is useful for tests and small embedded imports.
type SliceSource struct{ Records []SourceRecord }

func (s SliceSource) Open(ctx context.Context) (Cursor, error) {
	return &sliceCursor{records: s.Records}, nil
}

type sliceCursor struct {
	records []SourceRecord
	i       int
	err     error
}

func (c *sliceCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	if c.i >= len(c.records) {
		return false
	}
	r := c.records[c.i]
	c.i++
	dst.Reset()
	dst.ID = r.ID
	dst.Seq = r.Seq
	dst.Values = append(dst.Values, r.Values...)
	return true
}
func (c *sliceCursor) Err() error   { return c.err }
func (c *sliceCursor) Close() error { return nil }

// ChannelSource streams records from producer goroutines.
type ChannelSource struct{ C <-chan SourceRecord }

func (s ChannelSource) Open(ctx context.Context) (Cursor, error) { return &channelCursor{c: s.C}, nil }

type channelCursor struct {
	c   <-chan SourceRecord
	err error
}

func (c *channelCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	select {
	case <-ctx.Done():
		c.err = ctx.Err()
		return false
	case r, ok := <-c.c:
		if !ok {
			return false
		}
		dst.Reset()
		dst.ID = r.ID
		dst.Seq = r.Seq
		dst.Values = append(dst.Values, r.Values...)
		return true
	}
}
func (c *channelCursor) Err() error   { return c.err }
func (c *channelCursor) Close() error { return nil }

// SQLColumn binds a database query column to an index field.
type SQLColumn struct {
	Column     string
	FieldName  string // schema field name; empty preserves the column-name default
	Field      FieldID
	Kind       ValueKind
	Normalized bool
	Layout     string // optional time layout for ValueTimeUnix
}

type SQLSource struct {
	DB        *sql.DB
	Query     string
	Args      []any
	IDColumn  string
	SeqColumn string
	// RequireNumericSeq is used by keyset-paged sources. Ordinary table
	// ingestion may use a string primary key for its page cursor and keeps the
	// per-query row ordinal as Seq in that case.
	RequireNumericSeq bool
	Columns           []SQLColumn
	FetchSize         int
}

func (s SQLSource) Open(ctx context.Context) (Cursor, error) {
	if s.DB == nil {
		return nil, errors.New("nil sql DB")
	}
	rows, err := s.DB.QueryContext(ctx, s.Query, s.Args...)
	if err != nil {
		return nil, err
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		return nil, err
	}
	colIndex := map[string]int{}
	for i, c := range cols {
		colIndex[strings.ToLower(c)] = i
	}
	idIdx := -1
	if strings.TrimSpace(s.IDColumn) != "" {
		var ok bool
		idIdx, ok = colIndex[strings.ToLower(s.IDColumn)]
		if !ok {
			rows.Close()
			return nil, fmt.Errorf("id column %q not found", s.IDColumn)
		}
	}
	seqIdx := -1
	if s.SeqColumn != "" {
		idx, ok := colIndex[strings.ToLower(s.SeqColumn)]
		if !ok && s.RequireNumericSeq {
			rows.Close()
			return nil, fmt.Errorf("sequence column %q not found", s.SeqColumn)
		}
		if ok {
			seqIdx = idx
		}
	}
	bindings := make([]sqlBinding, 0, len(s.Columns))
	for _, c := range s.Columns {
		idx, ok := colIndex[strings.ToLower(c.Column)]
		if !ok {
			rows.Close()
			return nil, fmt.Errorf("column %q not found", c.Column)
		}
		bindings = append(bindings, sqlBinding{idx: idx, col: c})
	}
	vals := make([]sql.NullString, len(cols))
	dest := make([]any, len(cols))
	for i := range vals {
		dest[i] = &vals[i]
	}
	return &sqlCursor{rows: rows, vals: vals, dest: dest, idIdx: idIdx, seqIdx: seqIdx, seqName: s.SeqColumn, strictSeq: s.RequireNumericSeq, bindings: bindings}, nil
}

type sqlBinding struct {
	idx int
	col SQLColumn
}
type sqlCursor struct {
	rows          *sql.Rows
	vals          []sql.NullString
	dest          []any
	idIdx, seqIdx int
	seqName       string
	strictSeq     bool
	bindings      []sqlBinding
	n             uint64
	err           error
}

func (c *sqlCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	if !c.rows.Next() {
		return false
	}
	if err := c.rows.Scan(c.dest...); err != nil {
		c.err = err
		return false
	}
	c.n++
	dst.Reset()
	if c.idIdx >= 0 {
		if !c.vals[c.idIdx].Valid || c.vals[c.idIdx].String == "" {
			c.err = fmt.Errorf("ID column contains NULL or an empty value")
			return false
		}
		dst.ID = c.vals[c.idIdx].String
	}
	dst.Seq = c.n
	if dst.ID == "" {
		dst.ID = "row-" + strconv.FormatUint(c.n, 10)
	}
	if c.seqIdx >= 0 {
		if !c.vals[c.seqIdx].Valid && c.strictSeq {
			c.err = fmt.Errorf("sequence column %q contains NULL", c.seqName)
			return false
		}
		if c.vals[c.seqIdx].Valid {
			u, err := strconv.ParseUint(c.vals[c.seqIdx].String, 10, 64)
			if err != nil || u == 0 {
				if c.strictSeq {
					if err == nil {
						err = errors.New("sequence value must be positive")
					}
					c.err = fmt.Errorf("parse sequence column %q value %q: %w", c.seqName, c.vals[c.seqIdx].String, err)
					return false
				}
			} else {
				dst.Seq = u
			}
		}
	}
	for _, b := range c.bindings {
		v := c.vals[b.idx]
		if !v.Valid || v.String == "" {
			continue
		}
		before := len(dst.Values)
		switch b.col.Kind {
		case ValueKeyword:
			dst.AddKeyword(b.col.Field, v.String, b.col.Normalized)
		case ValueText:
			dst.AddText(b.col.Field, v.String, b.col.Normalized)
		case ValueNumber:
			f, err := strconv.ParseFloat(v.String, 64)
			if err != nil {
				c.err = err
				return false
			}
			dst.AddNumber(b.col.Field, f)
		case ValueTimeUnix:
			unix, err := parseSourceTime(v.String, b.col.Layout)
			if err != nil {
				c.err = fmt.Errorf("column %q: %w", b.col.Column, err)
				return false
			}
			dst.AddUnixTime(b.col.Field, unix)
		}
		if len(dst.Values) > before {
			dst.Values[len(dst.Values)-1].Source = v.String
		}
	}
	return true
}
func (c *sqlCursor) Err() error {
	if c.err != nil {
		return c.err
	}
	return c.rows.Err()
}
func (c *sqlCursor) Close() error { return c.rows.Close() }

// SQLTableQuery builds a deterministic keyset-paginated query for large tables.
type SQLTableQuery struct {
	Table       string
	Columns     []string
	Where       string
	OrderColumn string
	LastValue   any
	Limit       int
}

func (q SQLTableQuery) SQL() (string, []any) {
	cols := "*"
	if len(q.Columns) > 0 {
		cols = strings.Join(q.Columns, ", ")
	}
	order := q.OrderColumn
	if order == "" {
		order = "id"
	}
	args := []any{}
	where := strings.TrimSpace(q.Where)
	if q.LastValue != nil {
		if where != "" {
			where += " AND "
		}
		where += order + " > ?"
		args = append(args, q.LastValue)
	}
	if where != "" {
		where = " WHERE " + where
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 10000
	}
	return fmt.Sprintf("SELECT %s FROM %s%s ORDER BY %s ASC LIMIT %d", cols, q.Table, where, order, limit), args
}

// JSONLSource indexes newline-delimited JSON objects. It is flexible, not the fastest path.
type JSONLSource struct {
	R        io.Reader
	IDField  string
	Bindings []JSONBinding
}
type JSONBinding struct {
	FieldName  string
	Field      FieldID
	Kind       ValueKind
	Normalized bool
	Layout     string // optional time layout for ValueTimeUnix; defaults to RFC3339Nano
}

func (s JSONLSource) Open(ctx context.Context) (Cursor, error) {
	sc := bufio.NewScanner(s.R)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	return &jsonlCursor{sc: sc, idField: s.IDField, bindings: s.Bindings, seq: 0}, nil
}

type jsonlCursor struct {
	sc       *bufio.Scanner
	idField  string
	bindings []JSONBinding
	seq      uint64
	err      error
}

func (c *jsonlCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	if !c.sc.Scan() {
		return false
	}
	var m map[string]any
	if err := json.Unmarshal(c.sc.Bytes(), &m); err != nil {
		c.err = err
		return false
	}
	c.seq++
	dst.Reset()
	dst.Seq = c.seq
	if c.idField != "" {
		if v, ok := m[c.idField]; ok && v != nil {
			dst.ID = fmt.Sprint(v)
		}
	}
	if dst.ID == "" {
		dst.ID = "row-" + strconv.FormatUint(c.seq, 10)
	}
	for _, b := range c.bindings {
		v, ok := m[b.FieldName]
		if !ok || v == nil {
			continue
		}
		before := len(dst.Values)
		switch b.Kind {
		case ValueKeyword:
			dst.AddKeyword(b.Field, fmt.Sprint(v), b.Normalized)
		case ValueText:
			dst.AddText(b.Field, fmt.Sprint(v), b.Normalized)
		case ValueNumber:
			switch x := v.(type) {
			case float64:
				dst.AddNumber(b.Field, x)
			case int:
				dst.AddNumber(b.Field, float64(x))
			case string:
				if f, err := strconv.ParseFloat(x, 64); err == nil {
					dst.AddNumber(b.Field, f)
				}
			}
		case ValueTimeUnix:
			switch x := v.(type) {
			case string:
				unix, err := parseSourceTime(x, b.Layout)
				if err != nil {
					c.err = fmt.Errorf("field %q: %w", b.FieldName, err)
					return false
				}
				dst.AddUnixTime(b.Field, unix)
			case float64:
				dst.AddUnixTime(b.Field, int64(x))
			}
		}
		if len(dst.Values) > before {
			dst.Values[len(dst.Values)-1].Source = v
		}
	}
	return true
}
func (c *jsonlCursor) Err() error {
	if c.err != nil {
		return c.err
	}
	return c.sc.Err()
}
func (c *jsonlCursor) Close() error { return nil }

// CSVSource streams CSV data with a header row.
type CSVSource struct {
	R        io.Reader
	IDColumn string
	Bindings []CSVBinding
}
type CSVBinding struct {
	Column     string
	Field      FieldID
	Kind       ValueKind
	Normalized bool
	Layout     string
}

func (s CSVSource) Open(ctx context.Context) (Cursor, error) {
	r := csv.NewReader(s.R)
	header, err := r.Read()
	if err != nil {
		return nil, err
	}
	idx := map[string]int{}
	for i, h := range header {
		idx[strings.ToLower(h)] = i
	}
	idIdx := -1
	if strings.TrimSpace(s.IDColumn) != "" {
		var ok bool
		idIdx, ok = idx[strings.ToLower(s.IDColumn)]
		if !ok {
			return nil, fmt.Errorf("id column %q not found", s.IDColumn)
		}
	}
	bs := make([]csvBinding, 0, len(s.Bindings))
	for _, b := range s.Bindings {
		i, ok := idx[strings.ToLower(b.Column)]
		if !ok {
			return nil, fmt.Errorf("column %q not found", b.Column)
		}
		bs = append(bs, csvBinding{idx: i, b: b})
	}
	return &csvCursor{r: r, idIdx: idIdx, bindings: bs}, nil
}

type csvBinding struct {
	idx int
	b   CSVBinding
}
type csvCursor struct {
	r        *csv.Reader
	idIdx    int
	bindings []csvBinding
	seq      uint64
	err      error
}

func (c *csvCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	row, err := c.r.Read()
	if errors.Is(err, io.EOF) {
		return false
	}
	if err != nil {
		c.err = err
		return false
	}
	c.seq++
	dst.Reset()
	dst.Seq = c.seq
	if c.idIdx >= 0 && c.idIdx < len(row) {
		dst.ID = row[c.idIdx]
	}
	if dst.ID == "" {
		dst.ID = "row-" + strconv.FormatUint(c.seq, 10)
	}
	for _, b := range c.bindings {
		if b.idx >= len(row) || row[b.idx] == "" {
			continue
		}
		v := row[b.idx]
		before := len(dst.Values)
		switch b.b.Kind {
		case ValueKeyword:
			dst.AddKeyword(b.b.Field, v, b.b.Normalized)
		case ValueText:
			dst.AddText(b.b.Field, v, b.b.Normalized)
		case ValueNumber:
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				c.err = err
				return false
			}
			dst.AddNumber(b.b.Field, f)
		case ValueTimeUnix:
			unix, err := parseSourceTime(v, b.b.Layout)
			if err != nil {
				c.err = fmt.Errorf("column %q: %w", b.b.Column, err)
				return false
			}
			dst.AddUnixTime(b.b.Field, unix)
		}
		if len(dst.Values) > before {
			dst.Values[len(dst.Values)-1].Source = v
		}
	}
	return true
}
func (c *csvCursor) Err() error   { return c.err }
func (c *csvCursor) Close() error { return nil }

func parseSourceTime(value, layout string) (int64, error) {
	value = strings.TrimSpace(value)
	if layout != "" {
		t, err := time.Parse(layout, value)
		if err != nil {
			return 0, fmt.Errorf("parse time %q with layout %q: %w", value, layout, err)
		}
		return t.Unix(), nil
	}
	if f, err := strconv.ParseFloat(value, 64); err == nil {
		return int64(f), nil
	}
	for _, candidate := range autoTimeLayouts {
		if t, err := time.Parse(candidate, value); err == nil {
			return t.Unix(), nil
		}
	}
	return 0, fmt.Errorf("parse time %q: expected Unix timestamp or a supported date/time format", value)
}

// TupleLookupSchema is optimized for domain-specific/group style lookup with
// exact term + group + date-of-service filters.
func TupleLookupSchema() Schema {
	return Schema{Fields: map[string]FieldOptions{
		"term":         {Kind: FieldKeyword, Lookup: true, Lowercase: true, Prefix: true},
		"group_id":     {Kind: FieldKeyword, Lookup: true},
		"date_key":     {Kind: FieldKeyword, Lookup: true},
		"partition_id": {Kind: FieldKeyword, Lookup: true},
		"entity_id":    {Kind: FieldKeyword, Lookup: true},
	}}
}

// TupleQuery builds: term=key-special AND group_id=4 AND date_key=2026-01-01.
func TupleQuery(term, groupID, date_key string) Query {
	filters := []Query{}
	if term != "" {
		filters = append(filters, Term{Field: "term", Value: strings.ToLower(term)})
	}
	if groupID != "" {
		filters = append(filters, Term{Field: "group_id", Value: groupID})
	}
	if date_key != "" {
		filters = append(filters, Term{Field: "date_key", Value: date_key})
	}
	if len(filters) == 0 {
		return MatchAll{}
	}
	return Bool{Filter: filters}
}

// ParseLookupQuery parses URL query strings such as term=key-special&group_id=4&date_key=2026-01-01.
// When the full record key is present it returns TupleCompositeQuery so
// indexes with the composite accelerator use one direct key lookup instead of a
// generic boolean intersection. If no composite accelerator exists, the query
// falls back automatically to the generic TupleQuery path.
func ParseLookupQuery(raw string) Query { return parseLookupQueryComposite(raw) }

// CompileLookupQuery validates URL-style field=value filters against the
// active schema and compiles each value using the field's storage type.
func (ix *Index) CompileDatasourceLookup(raw string) (Query, error) {
	vals, err := url.ParseQuery(strings.TrimPrefix(raw, "?"))
	if err != nil {
		return nil, fmt.Errorf("invalid lookup query: %w", err)
	}
	return ix.compileLookupValues(vals)
}
func (ix *Index) compileLookupValues(vals url.Values) (Query, error) {
	termFields := make([]string, 0, len(vals["term_field"]))
	termFieldSeen := make(map[string]struct{}, len(vals["term_field"]))
	for _, rawField := range vals["term_field"] {
		for _, field := range strings.Split(rawField, ",") {
			field = strings.TrimSpace(field)
			if field == "" {
				continue
			}
			opt, ok := ix.cfg.Schema.Fields[field]
			if !ok {
				return nil, fmt.Errorf("unknown term search field %q", field)
			}
			if opt.Kind != FieldText && opt.Kind != FieldKeyword && opt.Kind != FieldBool {
				return nil, fmt.Errorf("term search field %q must be text, keyword, or bool", field)
			}
			if len(ix.termSearchFields) > 0 && !opt.TermSearch {
				return nil, fmt.Errorf("term search field %q is not enabled for term search", field)
			}
			if _, exists := termFieldSeen[field]; !exists {
				termFieldSeen[field] = struct{}{}
				termFields = append(termFields, field)
			}
		}
	}
	if len(termFields) > 0 && len(vals["term"]) == 0 {
		return nil, fmt.Errorf("term_field requires term")
	}
	filters := make([]Query, 0, len(vals))
	latestDateField := ""
	var latestGroupBy []string
	for _, field := range slices.Sorted(maps.Keys(vals)) {
		values := vals[field]
		if field == "cursor" || field == "projection" || field == "limit" || field == "offset" || field == "fuzzy" || field == "profile" || field == "verbose" || field == "with_docs" || field == "term_field" {
			continue
		}
		if field == "term" {
			if _, schemaField := ix.cfg.Schema.Fields[field]; schemaField && len(termFields) == 0 {
				// Preserve exact filtering for schemas that define a real field named
				// "term" (for example TupleLookupSchema).
			} else {
				for _, value := range values {
					fuzzy, _ := strconv.ParseBool(vals.Get("fuzzy"))
					if q := ix.compileGlobalTerm(strings.TrimSpace(value), fuzzy, termFields); q != nil {
						filters = append(filters, q)
					}
				}
				continue
			}
		}
		name, operator := lookupFieldOperator(field)
		var matchedRule *LookupRule
		for _, rule := range ix.cfg.LookupRules {
			if strings.EqualFold(field, rule.Parameter) {
				name, operator = rule.Field, strings.ToLower(rule.Operator)
				ruleCopy := rule
				matchedRule = &ruleCopy
				break
			}
		}
		opt, ok := ix.cfg.Schema.Fields[name]
		if !ok {
			return nil, fmt.Errorf("unknown filter field %q", name)
		}
		// Stored-only aliases are exposed in documents and in the UI, but have
		// no postings of their own. Compile their filters against the indexed
		// source field so a visible alias such as owner can be searched.
		if opt.StoredOnly && opt.StoredAlias != "" {
			name = opt.StoredAlias
			opt, ok = ix.cfg.Schema.Fields[name]
			if !ok {
				return nil, fmt.Errorf("filter field %q has unknown stored alias %q", field, name)
			}
		}
		if operator == "latest_gte" {
			if matchedRule == nil || len(matchedRule.GroupBy) == 0 {
				return nil, fmt.Errorf("lookup rule %q requires group_by", field)
			}
			if opt.Kind != FieldInt && opt.Kind != FieldFloat && opt.Kind != FieldTime {
				return nil, fmt.Errorf("lookup rule %q requires a numeric or time field", field)
			}
			for _, groupField := range strings.Split(matchedRule.GroupBy, ",") {
				groupField = strings.TrimSpace(groupField)
				groupOpt, exists := ix.cfg.Schema.Fields[groupField]
				if !exists || !ix.hasStringColumn(groupField) || (groupOpt.Kind != FieldKeyword && groupOpt.Kind != FieldText && groupOpt.Kind != FieldBool) {
					return nil, fmt.Errorf("lookup rule %q group_by field %q must be a stored string field", field, groupField)
				}
				latestGroupBy = append(latestGroupBy, groupField)
			}
			for _, value := range values {
				value = strings.TrimSpace(value)
				if value == "" {
					continue
				}
				q, err := compileDatasourceFilter(name, "gte", value, opt)
				if err != nil {
					return nil, err
				}
				filters = append(filters, q)
				latestDateField = name
			}
			continue
		}
		for _, value := range values {
			value = strings.TrimSpace(value)
			if value == "" && operator != "exists" && operator != "missing" && operator != "not_zero" {
				continue
			}
			q, err := compileDatasourceFilter(name, operator, value, opt)
			if err != nil {
				return nil, err
			}
			filters = append(filters, q)
		}
	}
	if len(filters) == 0 {
		return MatchAll{}, nil
	}
	if latestDateField != "" {
		return latestPerGroupQuery{Candidate: Bool{Filter: filters}, DateField: latestDateField, GroupBy: latestGroupBy}, nil
	}
	return Bool{Filter: filters}, nil
}

// compileGlobalTerm searches each word across every text, keyword, and boolean
// field. Words are ANDed, while fields are ORed, so "nail repair" may match
// either one column or values distributed across multiple searchable columns.
func (ix *Index) compileGlobalTerm(value string, fuzzy bool, fields []string) Query {
	words := strings.Fields(value)
	if len(words) == 0 {
		return nil
	}
	return GlobalTerm{Words: words, Fields: fields, Fuzzy: fuzzy}
}

func lookupFieldOperator(key string) (string, string) {
	parts := strings.SplitN(key, "__", 2)
	if len(parts) == 1 {
		return key, "eq"
	}
	return parts[0], strings.ToLower(parts[1])
}

func compileDatasourceFilter(field, op, value string, opt FieldOptions) (Query, error) {
	numeric := opt.Kind == FieldInt || opt.Kind == FieldFloat || opt.Kind == FieldTime
	parseNumber := func(raw string) (float64, error) {
		if opt.Kind == FieldTime {
			n, err := parseTemporalValue(raw, opt.TimeFormat)
			return float64(n), err
		}
		n, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return 0, fmt.Errorf("filter %q requires a number: %w", field, err)
		}
		return n, nil
	}
	equal := func(raw string) (Query, error) {
		if numeric {
			n, err := parseNumber(raw)
			return Range{Field: field, GTE: n, LTE: n}, err
		}
		if opt.Kind == FieldText {
			return Simple(field, raw), nil
		}
		return Term{Field: field, Value: raw}, nil
	}
	switch op {
	case "eq", "equal", "equals":
		return equal(value)
	case "ne", "neq", "not_equal":
		q, err := equal(value)
		return Not{Q: q}, err
	case "exists":
		return Exists{Field: field}, nil
	case "not_null", "is_not_null":
		return Exists{Field: field}, nil
	case "null", "is_null":
		return Missing{Field: field}, nil
	case "missing", "not_exists":
		return Missing{Field: field}, nil
	case "not_zero":
		if !numeric {
			return nil, fmt.Errorf("operator %q requires a numeric field", op)
		}
		return Or{Range{Field: field, LT: 0}, Range{Field: field, GT: 0}}, nil
	case "gt", "gte", "lt", "lte":
		if !numeric {
			return nil, fmt.Errorf("operator %q requires a numeric or time field", op)
		}
		n, err := parseNumber(value)
		if err != nil {
			return nil, err
		}
		q := Range{Field: field}
		switch op {
		case "gt":
			q.GT = n
		case "gte":
			q.GTE = n
		case "lt":
			q.LT = n
		case "lte":
			q.LTE = n
		}
		return q, nil
	case "between":
		if !numeric {
			return nil, fmt.Errorf("operator %q requires a numeric or time field", op)
		}
		bounds := strings.SplitN(value, ",", 2)
		if len(bounds) != 2 {
			return nil, fmt.Errorf("filter %q between value must be min,max", field)
		}
		lo, err := parseNumber(strings.TrimSpace(bounds[0]))
		if err != nil {
			return nil, err
		}
		hi, err := parseNumber(strings.TrimSpace(bounds[1]))
		if err != nil {
			return nil, err
		}
		return Range{Field: field, GTE: lo, LTE: hi}, nil
	case "contains", "not_contains", "starts_with", "ends_with", "fuzzy":
		if numeric || opt.Kind == FieldVector {
			return nil, fmt.Errorf("operator %q requires a string field", op)
		}
		var q Query
		switch op {
		case "contains", "not_contains":
			if opt.Ngram {
				q = Contains{Field: field, Value: value}
			} else {
				q = sourceStringFilter{Field: field, Value: value, Operator: "contains"}
			}
		case "starts_with":
			if opt.Prefix {
				q = Prefix{Field: field, Value: value}
			} else {
				q = sourceStringFilter{Field: field, Value: value, Operator: op}
			}
		case "ends_with":
			if opt.Suffix {
				q = Suffix{Field: field, Value: value}
			} else {
				q = sourceStringFilter{Field: field, Value: value, Operator: op}
			}
		case "fuzzy":
			if opt.Fuzzy {
				q = Fuzzy{Field: field, Value: value, Distance: 1}
			} else {
				q = sourceStringFilter{Field: field, Value: value, Operator: op}
			}
		}
		if op == "not_contains" {
			return Not{Q: q}, nil
		}
		return q, nil
	case "in", "not_in":
		parts := strings.Split(value, ",")
		queries := make([]Query, 0, len(parts))
		for _, part := range parts {
			q, err := equal(strings.TrimSpace(part))
			if err != nil {
				return nil, err
			}
			queries = append(queries, q)
		}
		q := Query(Or(queries))
		if op == "not_in" {
			q = Not{Q: q}
		}
		return q, nil
	default:
		return nil, fmt.Errorf("unsupported operator %q for field %q", op, field)
	}
}

// PagedSQLSource streams database tables with keyset pagination when an order
// column is available. Without an order key it falls back to offset pages and
// assigns synthetic row IDs; keyset pagination is preferable for very large
// tables and stable ordering.
type PagedSQLSource struct {
	DB             *sql.DB
	Table          string
	Columns        []string
	Where          string
	OrderColumn    string
	StartAfter     uint64
	PageSize       int
	IDColumn       string
	SeqColumn      string
	ColumnBindings []SQLColumn
}

func (s PagedSQLSource) Open(ctx context.Context) (Cursor, error) {
	if s.DB == nil {
		return nil, errors.New("nil sql DB")
	}
	if s.Table == "" {
		return nil, errors.New("table required")
	}
	if s.OrderColumn == "" && s.IDColumn != "" {
		s.OrderColumn = s.IDColumn
	}
	if s.IDColumn == "" && s.OrderColumn != "" {
		s.IDColumn = s.OrderColumn
	}
	if s.SeqColumn == "" && s.OrderColumn != "" {
		s.SeqColumn = s.OrderColumn
	}
	if s.OrderColumn != "" && s.OrderColumn != s.IDColumn && s.SeqColumn != s.OrderColumn {
		return nil, errors.New("paged SQL source requires seq_column to match the numeric order_column")
	}
	if s.OrderColumn != "" && !validSQLIdentifier(s.OrderColumn) {
		return nil, errors.New("paged SQL source order_column must be a simple identifier")
	}
	if s.IDColumn != "" && !validSQLIdentifier(s.IDColumn) {
		return nil, errors.New("paged SQL source id_column must be a simple identifier")
	}
	if s.PageSize <= 0 {
		s.PageSize = 100000
	}
	return &pagedSQLCursor{src: s, ctx: ctx, last: s.StartAfter, offset: s.StartAfter}, nil
}

type pagedSQLCursor struct {
	src    PagedSQLSource
	ctx    context.Context
	last   uint64
	lastID string
	offset uint64
	cur    Cursor
	done   bool
	err    error
}

func (c *pagedSQLCursor) Next(ctx context.Context, dst *SourceRecord) bool {
	if c.err != nil {
		return false
	}
	retries := 0
	for {
		if c.cur != nil {
			if c.cur.Next(ctx, dst) {
				if c.src.OrderColumn != "" && c.src.OrderColumn != c.src.IDColumn && dst.Seq <= c.last {
					c.err = fmt.Errorf("SQL keyset sequence %d is not strictly greater than prior sequence %d; order_column must be unique, numeric, and ordered", dst.Seq, c.last)
					return false
				}
				c.recordCursor(dst)
				return true
			}
			if err := c.cur.Err(); err != nil {
				_ = c.cur.Close()
				c.cur = nil
				if transientSQLError(err) && retries < 5 {
					retries++
					if pauseErr := retryPause(ctx, retries); pauseErr == nil {
						continue
					} else {
						c.err = pauseErr
						return false
					}
				}
				c.err = err
				return false
			}
			_ = c.cur.Close()
			c.cur = nil
		}
		if c.done {
			return false
		}
		query, args := c.nextQuery()
		src := SQLSource{DB: c.src.DB, Query: query, Args: args, IDColumn: c.src.IDColumn, SeqColumn: c.src.SeqColumn, RequireNumericSeq: c.src.OrderColumn != "" && c.src.OrderColumn != c.src.IDColumn, Columns: c.src.ColumnBindings}
		cur, err := src.Open(ctx)
		if err != nil {
			if transientSQLError(err) && retries < 5 {
				retries++
				if pauseErr := retryPause(ctx, retries); pauseErr == nil {
					continue
				} else {
					c.err = pauseErr
					return false
				}
			}
			c.err = err
			return false
		}
		// Detect an empty page by attempting the first Next immediately.
		if !cur.Next(ctx, dst) {
			if err := cur.Err(); err != nil {
				_ = cur.Close()
				if transientSQLError(err) && retries < 5 {
					retries++
					if pauseErr := retryPause(ctx, retries); pauseErr == nil {
						continue
					} else {
						c.err = pauseErr
						return false
					}
				}
				c.err = err
				return false
			}
			_ = cur.Close()
			c.done = true
			return false
		}
		c.cur = cur
		if c.src.OrderColumn != "" && c.src.OrderColumn != c.src.IDColumn && dst.Seq <= c.last {
			c.err = fmt.Errorf("SQL keyset sequence %d is not strictly greater than prior sequence %d; order_column must be unique, numeric, and ordered", dst.Seq, c.last)
			return false
		}
		c.recordCursor(dst)
		return true
	}
}

func (c *pagedSQLCursor) recordCursor(dst *SourceRecord) {
	if c.src.OrderColumn == "" {
		c.offset++
		dst.Seq = c.offset
		dst.ID = "row-" + strconv.FormatUint(c.offset, 10)
		return
	}
	if c.src.OrderColumn == c.src.IDColumn {
		c.lastID = dst.ID
	}
	if dst.Seq > c.last {
		c.last = dst.Seq
	}
}
func (c *pagedSQLCursor) nextQuery() (string, []any) {
	cols := "*"
	if len(c.src.Columns) > 0 {
		cols = strings.Join(c.src.Columns, ", ")
	}
	where := strings.TrimSpace(c.src.Where)
	if c.src.OrderColumn == "" {
		if where != "" {
			where = " WHERE " + where
		}
		return fmt.Sprintf("SELECT %s FROM %s%s LIMIT %d OFFSET %d", cols, c.src.Table, where, c.src.PageSize, c.offset), nil
	}
	args := []any{}
	if c.src.OrderColumn == c.src.IDColumn && c.lastID != "" {
		if where != "" {
			where += " AND "
		}
		where += c.src.OrderColumn + " > ?"
		args = append(args, c.lastID)
	} else if c.last > 0 {
		if where != "" {
			where += " AND "
		}
		where += c.src.OrderColumn + " > ?"
		args = append(args, c.last)
	}
	if where != "" {
		where = " WHERE " + where
	}
	return fmt.Sprintf("SELECT %s FROM %s%s ORDER BY %s ASC LIMIT %d", cols, c.src.Table, where, c.src.OrderColumn, c.src.PageSize), args
}
func (c *pagedSQLCursor) Err() error { return c.err }
func (c *pagedSQLCursor) Close() error {
	if c.cur != nil {
		return c.cur.Close()
	}
	return nil
}
