package pkg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// -----------------------------------------------------------------------------
// Billion-row deployment layer.
//
// This file adds the operational pieces required for very large deployments:
// partition manifests, generation management, validation/repair, compaction,
// memory-budgeted bulk options, incremental SQL sync contracts and HTTP helpers.
// The in-memory Index remains the hot query engine; production deployments should
// use many partitions/segments rather than a single 1B-row heap object.
// -----------------------------------------------------------------------------

type StorageLayout string

const (
	LayoutGenerationGob StorageLayout = "generation-gob"
	LayoutMMapParts     StorageLayout = "mmap-parts-v1"
)

type IndexGeneration struct {
	IndexID     string        `json:"index_id"`
	Generation  uint64        `json:"generation"`
	CreatedAt   time.Time     `json:"created_at"`
	Docs        uint64        `json:"docs"`
	LiveDocs    uint64        `json:"live_docs"`
	DeletedDocs uint64        `json:"deleted_docs"`
	Layout      StorageLayout `json:"layout"`
	Path        string        `json:"path"`
	Checksum    string        `json:"checksum,omitempty"`
	Frozen      bool          `json:"frozen"`
}

type GenerationPolicy struct {
	KeepLast       int           `json:"keep_last"`
	MaxAge         time.Duration `json:"max_age"`
	DeleteDangling bool          `json:"delete_dangling"`
}

type ValidationIssue struct {
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}

type ValidationReport struct {
	IndexID    string             `json:"index_id"`
	OK         bool               `json:"ok"`
	Generation uint64             `json:"generation,omitempty"`
	Stats      Stats              `json:"stats"`
	Manifest   PersistentManifest `json:"manifest"`
	Issues     []ValidationIssue  `json:"issues,omitempty"`
	Took       time.Duration      `json:"took"`
}

func (r *ValidationReport) add(sev, code, msg string) {
	r.OK = false
	r.Issues = append(r.Issues, ValidationIssue{Severity: sev, Code: code, Message: msg})
}

// ListIndexGenerations returns generations newest first.
func ListIndexGenerations(ctx context.Context, store PersistentStore, indexID string) ([]PersistentManifest, error) {
	gens, err := store.ListGenerations(ctx, indexID)
	if err != nil {
		return nil, err
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i].Generation > gens[j].Generation })
	return gens, nil
}

// Validate the document domain and the two disjoint representations of each
// posting. Deleted rows may remain in immutable postings until compaction.
func (ix *Index) checkPostingsLocked() error {
	if ix.nextDocID == 0 || uint64(ix.externalIDCount()) != uint64(ix.nextDocID) {
		return errors.New("invalid external ID column length")
	}
	valid := func(b *Bitmap) bool {
		if b == nil || (len(b.words) > 0 && len(b.sparse) > 0) {
			return false
		}
		var prev DocID
		ok := true
		b.Each(func(id DocID) bool { ok = id > prev && id < ix.nextDocID; prev = id; return ok })
		return ok
	}
	if !valid(ix.live) || !valid(ix.deleted) || ix.live.IntersectionCount(ix.deleted) != 0 || ix.live.Count()+ix.deleted.Count() != int(ix.nextDocID)-1 {
		return errors.New("inconsistent live and deleted document sets")
	}
	for name, fi := range ix.fields {
		if fi == nil || !valid(fi.exists) {
			return fmt.Errorf("%s: invalid existence bitmap", name)
		}
		for _, pair := range []struct {
			many map[string]*Bitmap
			one  map[string]DocID
		}{
			{fi.terms, fi.termOne}, {fi.prefix, fi.prefixOne}, {fi.suffix, fi.suffixOne}, {fi.ngram, fi.ngramOne}, {fi.phrases, fi.phraseOne}, {nil, fi.unique},
		} {
			for k, b := range pair.many {
				if pair.one[k] != 0 || !valid(b) {
					return fmt.Errorf("%s: invalid or duplicated posting", name)
				}
			}
			for _, id := range pair.one {
				if id == 0 || id >= ix.nextDocID || !fi.exists.Has(id) {
					return fmt.Errorf("%s: invalid singleton posting", name)
				}
			}
		}
	}
	return nil
}

// ValidatePersistentIndex loads the current generation and verifies critical invariants.
func ValidatePersistentIndex(ctx context.Context, store PersistentStore, indexID string, cfg Config) (ValidationReport, error) {
	started := time.Now()
	ix, man, err := store.LoadIndex(ctx, indexID, cfg)
	rep := ValidationReport{IndexID: cleanIndexID(indexID), OK: true, Manifest: man, Generation: man.Generation}
	if err != nil {
		rep.add("error", "load_failed", err.Error())
		rep.Took = time.Since(started)
		return rep, err
	}
	defer ix.Close()
	rep.Stats = ix.Stats()
	if !ix.hasTTL && uint64(rep.Stats.LiveDocs) != man.Docs {
		rep.add("error", "doc_count_mismatch", "manifest live document count differs from index")
	}
	ix.mu.RLock()
	if err := ix.checkPostingsLocked(); err != nil {
		rep.add("error", "invalid_postings", err.Error())
	}
	if ix.nextDocID == 0 {
		rep.add("error", "bad_next_doc_id", "nextDocID is zero")
	}
	if ix.externalIDCount() == 0 {
		rep.add("error", "missing_doc_to_ext", "docToExt is empty")
	}
	if ix.externalIDCount() > 0 && ix.externalID(0) != "" {
		rep.add("warning", "doc_zero_reserved", "docToExt[0] should be reserved")
	}
	for ext, did := range ix.extToDoc {
		if did == 0 || int(did) >= ix.externalIDCount() {
			rep.add("error", "ext_to_doc_out_of_range", fmt.Sprintf("%s -> %d out of range", ext, did))
			continue
		}
		if ix.externalID(did) != ext {
			rep.add("error", "ext_doc_mismatch", fmt.Sprintf("%s -> %d but docToExt=%q", ext, did, ix.externalID(did)))
		}
	}
	for name, fi := range ix.fields {
		if fi.exists == nil {
			rep.add("error", "field_missing_exists", name+" has no exists bitmap")
		}
	}
	ix.mu.RUnlock()
	if ex := extras(ix); ex != nil {
		ex.mu.RLock()
		hasComposite := ex.composite != nil
		ex.mu.RUnlock()
		if !hasComposite && ix.fields["term"] != nil && ix.fields["group_id"] != nil && ix.fields["date_key"] != nil {
			rep.add("warning", "missing_composite", "record fields exist but composite accelerator is not built")
		}
	}
	rep.Took = time.Since(started)
	return rep, nil
}

// ValidatePartitionDataset bypasses the serving cache to detect on-disk
// corruption even for a previously warmed generation.
func ValidatePartitionDataset(ctx context.Context, dataset PartitionDataset, cfg Config) ValidationReport {
	start := time.Now()
	report := ValidationReport{OK: true}
	if !dataset.Complete {
		report.add("error", "incomplete", "catalog is incomplete")
	}
	seen := make(map[string]bool, len(dataset.Generations))
	for _, man := range dataset.Generations {
		if err := ctx.Err(); err != nil {
			report.add("error", "cancelled", err.Error())
			break
		}
		if seen[man.IndexID] {
			report.add("error", "duplicate_partition", man.IndexID)
			continue
		}
		seen[man.IndexID] = true
		if err := validatePartitionMetadata(man); err != nil {
			report.add("error", "invalid_generation", err.Error())
			continue
		}
		root := filepath.Dir(filepath.Dir(man.Path))
		var part ValidationReport
		if man.Format == string(LayoutMMapParts) {
			ix, _, err := openServingPartition(ctx, FileMMapSegmentStore{Root: root}, man, cfg)
			if err != nil {
				report.add("error", "load_failed", err.Error())
				continue
			}
			part.Stats = ix.Stats()
			if !ix.hasTTL && uint64(part.Stats.LiveDocs) != man.Docs {
				report.add("error", "doc_count_mismatch", man.IndexID)
			}
			if err := ix.checkPostingsLocked(); err != nil {
				report.add("error", "invalid_postings", man.IndexID+": "+err.Error())
			}
			_ = ix.Close()
		} else {
			part, _ = ValidatePersistentIndex(ctx, FileSegmentStore{Root: root}, man.IndexID, cfg)
		}
		for _, issue := range part.Issues {
			report.add(issue.Severity, issue.Code, man.IndexID+": "+issue.Message)
		}
		report.Stats.Docs += part.Stats.Docs
		report.Stats.LiveDocs += part.Stats.LiveDocs
		report.Stats.DeletedDocs += part.Stats.DeletedDocs
	}
	report.Took = time.Since(start)
	return report
}

// RepairPersistentIndex rebuilds derived/frozen structures and writes a new generation.
func RepairPersistentIndex(ctx context.Context, store PersistentStore, indexID string, cfg Config) (PersistentManifest, ValidationReport, error) {
	ix, _, err := store.LoadIndex(ctx, indexID, cfg)
	if err != nil {
		return PersistentManifest{}, ValidationReport{}, err
	}
	defer ix.Close()
	ix.EnableTupleComposite()
	if err := ix.Freeze(); err != nil {
		return PersistentManifest{}, ValidationReport{}, err
	}
	man, err := store.SaveIndex(ctx, indexID, ix)
	if err != nil {
		return man, ValidationReport{}, err
	}
	rep, err := ValidatePersistentIndex(ctx, store, indexID, cfg)
	return man, rep, err
}

// CompactPersistentGenerations removes old generations after a successful validation.
func CompactPersistentGenerations(ctx context.Context, store FileSegmentStore, indexID string, policy GenerationPolicy) ([]string, error) {
	if policy.KeepLast <= 0 {
		policy.KeepLast = 2
	}
	gens, err := ListIndexGenerations(ctx, store, indexID)
	if err != nil {
		return nil, err
	}
	if len(gens) <= policy.KeepLast {
		return nil, nil
	}
	curBytes, _ := os.ReadFile(filepath.Join(store.dir(indexID), "CURRENT"))
	currentName := strings.TrimSpace(string(curBytes))
	now := time.Now()
	removed := []string{}
	for i, g := range gens {
		base := filepath.Base(g.Path)
		if base == currentName {
			continue
		}
		if i < policy.KeepLast {
			continue
		}
		if policy.MaxAge > 0 && now.Sub(g.CreatedAt) < policy.MaxAge {
			continue
		}
		if err := os.RemoveAll(g.Path); err != nil {
			return removed, err
		}
		removed = append(removed, g.Path)
	}
	return removed, nil
}

// ChecksumFile returns a SHA-256 checksum for validation/backup manifests.
func ChecksumFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// MemoryBudget controls bulk loading and flush/partition recommendations. 1B-row
// deployments should keep individual partitions small enough to fit this budget.
type MemoryBudget struct {
	MaxHeapBytes           int64 `json:"max_heap_bytes"`
	MaxActiveSegmentBytes  int64 `json:"max_active_segment_bytes"`
	TargetRowsPerPartition int64 `json:"target_rows_per_partition"`
	DefaultBatchSize       int   `json:"default_batch_size"`
}

func DefaultBillionRowBudget() MemoryBudget {
	return MemoryBudget{MaxHeapBytes: 8 << 30, MaxActiveSegmentBytes: 512 << 20, TargetRowsPerPartition: 5_000_000, DefaultBatchSize: 131072}
}

func (b MemoryBudget) BulkOptions(name string, checkpoint CheckpointStore, resume bool) BulkOptions {
	bs := b.DefaultBatchSize
	if bs <= 0 {
		bs = 131072
	}
	return BulkOptions{Name: name, BatchSize: bs, CheckpointEvery: bs, Checkpoint: checkpoint, Resume: resume}
}

func (b MemoryBudget) RecommendedPartitions(rows int64) int {
	target := b.TargetRowsPerPartition
	if target <= 0 {
		target = 5_000_000
	}
	if rows <= target {
		return 1
	}
	n := int((rows + target - 1) / target)
	if n < 1 {
		n = 1
	}
	return n
}

type PartitionScheme struct {
	IndexID         string `json:"index_id"`
	GroupModulo     int    `json:"group_modulo,omitempty"`
	MonthPartitions bool   `json:"month_partitions"`
	PartitionModulo int    `json:"partition_modulo,omitempty"`
	MaxRowsHint     int64  `json:"max_rows_hint,omitempty"`
}

type PartitionManifest struct {
	IndexID        string    `json:"index_id"`
	PartitionID    string    `json:"partition_id"`
	GroupID        uint32    `json:"group_id,omitempty"`
	DateKeyMonth   string    `json:"date_key_month,omitempty"`
	PartitionValue uint32    `json:"partition_value,omitempty"`
	Rows           uint64    `json:"rows"`
	Generation     uint64    `json:"generation,omitempty"`
	Path           string    `json:"path,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}

func (s PartitionScheme) TuplePartition(term string, groupID uint32, date_key string, partitionID uint32) string {
	base := cleanIndexID(s.IndexID)
	if base == "" {
		base = "lookup"
	}
	parts := []string{base}
	if s.GroupModulo > 0 {
		parts = append(parts, fmt.Sprintf("wi%02d", int(groupID)%s.GroupModulo))
	} else if groupID > 0 {
		parts = append(parts, fmt.Sprintf("wi%d", groupID))
	}
	if s.MonthPartitions && len(date_key) >= 7 {
		parts = append(parts, strings.ReplaceAll(date_key[:7], "-", ""))
	}
	if s.PartitionModulo > 0 {
		parts = append(parts, fmt.Sprintf("fac%02d", int(partitionID)%s.PartitionModulo))
	}
	return cleanIndexID(strings.Join(parts, "-"))
}

type PartitionDataset struct {
	Root        string               `json:"root"`
	BuildID     string               `json:"build_id,omitempty"`
	Complete    bool                 `json:"complete,omitempty"`
	Fingerprint string               `json:"fingerprint,omitempty"`
	LastSeq     uint64               `json:"last_seq,omitempty"`
	Seen        uint64               `json:"seen,omitempty"`
	Indexed     uint64               `json:"indexed,omitempty"`
	Skipped     uint64               `json:"skipped,omitempty"`
	Partitions  []PartitionManifest  `json:"partitions,omitempty"`
	Generations []PersistentManifest `json:"generations,omitempty"`
}

func (c *PartitionDataset) Save(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".partition-catalog-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(dir)
}
func LoadPartitionDataset(path string) (PartitionDataset, error) {
	var c PartitionDataset
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(b, &c)
	return c, err
}

func PlanBillionRowDeployment(indexID string, estimatedRows int64, budget MemoryBudget) map[string]any {
	parts := budget.RecommendedPartitions(estimatedRows)
	rowsPer := estimatedRows
	if parts > 0 {
		rowsPer = (estimatedRows + int64(parts) - 1) / int64(parts)
	}
	return map[string]any{
		"index_id":                          cleanIndexID(indexID),
		"estimated_rows":                    estimatedRows,
		"recommended_partitions":            parts,
		"estimated_rows_per_partition":      rowsPer,
		"recommended_batch_size":            budget.BulkOptions(indexID, nil, false).BatchSize,
		"layout":                            "partitioned build with bounded-concurrency cold HTTP search",
		"production_ready_for_billion_rows": false,
		"readiness_warnings": []string{
			"cold HTTP lookup prunes partitions using each generation's PartitionSummary before opening them, but a summary only narrows by what it tracks (term/group/date-key membership); queries outside that coverage still open every partition",
			"RDS sql_query builds need a stable indexed paging key for bounded keyset pages and restart recovery; a computed document ID is not a paging index",
			"single-index heap requirements depend on indexed fields and analyzers and are not estimated by this row-count plan",
		},
	}
}

// -----------------------------------------------------------------------------
// Incremental SQL / CDC-style sync contracts.
// -----------------------------------------------------------------------------

type IncrementalCheckpoint struct {
	LastSeq       uint64    `json:"last_seq"`
	LastUpdatedAt time.Time `json:"last_updated_at"`
	LastID        string    `json:"last_id,omitempty"`
}

type IncrementalCheckpointStore interface {
	LoadIncremental(ctx context.Context, name string) (IncrementalCheckpoint, error)
	SaveIncremental(ctx context.Context, name string, cp IncrementalCheckpoint) error
}

type FileIncrementalCheckpoint struct{ Path string }

func (f FileIncrementalCheckpoint) LoadIncremental(ctx context.Context, name string) (IncrementalCheckpoint, error) {
	b, err := os.ReadFile(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return IncrementalCheckpoint{}, nil
	}
	if err != nil {
		return IncrementalCheckpoint{}, err
	}
	all := map[string]IncrementalCheckpoint{}
	if err := json.Unmarshal(b, &all); err != nil {
		return IncrementalCheckpoint{}, err
	}
	return all[name], nil
}
func (f FileIncrementalCheckpoint) SaveIncremental(ctx context.Context, name string, cp IncrementalCheckpoint) error {
	fileCheckpointMu.Lock()
	defer fileCheckpointMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	all := map[string]IncrementalCheckpoint{}
	if b, err := os.ReadFile(f.Path); err == nil {
		if err = json.Unmarshal(b, &all); err != nil {
			return err
		}
		if all == nil {
			return errors.New("invalid incremental checkpoint")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	all[name] = cp
	b, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	return writeCheckpoint(ctx, f.Path, b)
}

// IncrementalSQLQuery creates a keyset query based on (updated_at, id). It is a
// query builder, so callers can use it with SQLQuerySource/PagedSQLQuerySource.
type IncrementalSQLQuery struct {
	BaseSelect    string
	UpdatedColumn string
	IDColumn      string
	Dialect       SQLDialect
	PageSize      int
}

func (q IncrementalSQLQuery) Page(cp IncrementalCheckpoint) (string, []any) {
	if q.UpdatedColumn == "" {
		q.UpdatedColumn = "updated_at"
	}
	if q.IDColumn == "" {
		q.IDColumn = "id"
	}
	if q.PageSize <= 0 {
		q.PageSize = 100000
	}
	ph := q.Dialect.Placeholder
	// BaseSelect must be a SELECT without ORDER/LIMIT. It may already contain WHERE.
	sep := " WHERE "
	if strings.Contains(strings.ToLower(q.BaseSelect), " where ") {
		sep = " AND "
	}
	sql := q.BaseSelect + sep + fmt.Sprintf("(%s > %s OR (%s = %s AND %s > %s)) ORDER BY %s ASC, %s ASC LIMIT %s", q.UpdatedColumn, ph(1), q.UpdatedColumn, ph(2), q.IDColumn, ph(3), q.UpdatedColumn, q.IDColumn, ph(4))
	return sql, []any{cp.LastUpdatedAt, cp.LastUpdatedAt, cp.LastID, q.PageSize}
}

// MutationKind supports CDC/deletion streams.
type MutationKind uint8

const (
	MutationUpsert MutationKind = iota
	MutationDelete
)

type MutationRecord struct {
	Kind   MutationKind
	Record SourceRecord
}

type MutationCursor interface {
	NextMutation(ctx context.Context, dst *MutationRecord) bool
	Err() error
	Close() error
}
type MutationSource interface {
	OpenMutations(ctx context.Context) (MutationCursor, error)
}

// ResumableMutationSource can seek directly to the first change after a
// committed sequence. Other mutation sources replay and skip the prefix.
type ResumableMutationSource interface {
	MutationSource
	OpenMutationsAfter(context.Context, uint64) (MutationCursor, error)
}

type MutationStats struct {
	Seen, Upserted, Deleted, Skipped, LastSeq uint64
	Took                                      time.Duration
}

// ApplyMutations consumes a single ordered change stream. A checkpoint belongs
// to this index and must be restored with its corresponding snapshot and WAL.
// Without a WAL the checkpoint is only valid while this index remains alive.
func (ix *Index) ApplyMutations(ctx context.Context, src MutationSource, opt BulkOptions) (st MutationStats, err error) {
	if src == nil || ix.cfg.AppendOnly {
		return st, errors.New("mutations require a source and a mutable index")
	}
	ix.mutationMu.Lock()
	defer ix.mutationMu.Unlock()
	started := time.Now()
	defer func() { st.Took = time.Since(started) }()
	if err = ctx.Err(); err != nil {
		return st, err
	}
	if opt.Name == "" {
		opt.Name = "mutations"
	}
	if opt.CheckpointEvery <= 0 {
		opt.CheckpointEvery = max(1, opt.BatchSize)
		if opt.BatchSize <= 0 {
			opt.CheckpointEvery = 1000
		}
	}
	if opt.Resume && opt.Checkpoint != nil {
		if st.LastSeq, err = opt.Checkpoint.Load(ctx, opt.Name); err != nil {
			return st, err
		}
	}
	if st.LastSeq > 0 {
		ix.mu.RLock()
		empty := ix.nextDocID <= 1
		ix.mu.RUnlock()
		if empty {
			return st, errors.New("cannot resume mutations into an empty index without its matching recovery state")
		}
	}
	committed := st.LastSeq
	var cur MutationCursor
	if seek, ok := src.(ResumableMutationSource); ok && committed > 0 {
		cur, err = seek.OpenMutationsAfter(ctx, committed)
	} else {
		cur, err = src.OpenMutations(ctx)
	}
	if err != nil {
		return st, err
	}
	defer cur.Close()
	var pending int
	checkpoint := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if pending == 0 || opt.Checkpoint == nil {
			return nil
		}
		if err := ix.Flush(); err != nil {
			return err
		}
		if err := opt.Checkpoint.Save(ctx, opt.Name, st.LastSeq); err != nil {
			return err
		}
		pending = 0
		return nil
	}
	var change MutationRecord
	var prev uint64
	for cur.NextMutation(ctx, &change) {
		if err = ctx.Err(); err != nil {
			return st, err
		}
		st.Seen++
		rec := &change.Record
		if opt.Checkpoint != nil {
			if rec.Seq <= prev {
				return st, fmt.Errorf("mutation sequence %d must be positive and strictly increasing", rec.Seq)
			}
			prev = rec.Seq
			if rec.Seq <= committed {
				st.Skipped++
				continue
			}
		}
		var applyErr error
		switch {
		case rec.ID == "":
			applyErr = errors.New("mutation id required")
		case change.Kind == MutationDelete:
			if err = ix.Delete(rec.ID); err != nil {
				return st, err
			}
			st.Deleted++
		case change.Kind == MutationUpsert:
			applyErr = ix.indexSourceRecord(rec)
			if applyErr == nil {
				st.Upserted++
			}
		default:
			applyErr = errors.New("unknown mutation kind")
		}
		if applyErr != nil {
			var writeErr *walWriteError
			if !opt.SkipBadRecords || errors.As(applyErr, &writeErr) || errors.Is(applyErr, os.ErrClosed) {
				return st, applyErr
			}
			st.Skipped++
		}
		st.LastSeq = rec.Seq
		pending++
		if pending >= opt.CheckpointEvery && opt.Checkpoint != nil {
			if err = checkpoint(); err != nil {
				return st, err
			}
		}
	}
	if err = cur.Err(); err != nil {
		return st, err
	}
	return st, checkpoint()
}

// ChangeSource adapts a sequenced Source (including SQL) with an explicit
// operation column. The column is consumed here and excluded from the row.
type ChangeSource struct {
	Source    Source
	Operation FieldID
}

func (s ChangeSource) OpenMutations(ctx context.Context) (MutationCursor, error) {
	return s.OpenMutationsAfter(ctx, 0)
}
func (s ChangeSource) OpenMutationsAfter(ctx context.Context, seq uint64) (MutationCursor, error) {
	if s.Source == nil || s.Operation == InvalidFieldID {
		return nil, errors.New("change source and operation field required")
	}
	var cur Cursor
	var err error
	if seek, ok := s.Source.(ResumableSource); ok && seq > 0 {
		cur, err = seek.OpenAfter(ctx, seq)
	} else {
		cur, err = s.Source.Open(ctx)
	}
	if err != nil {
		return nil, err
	}
	return &changeCursor{Cursor: cur, operation: s.Operation}, nil
}

type changeCursor struct {
	Cursor
	operation FieldID
	err       error
}

func (c *changeCursor) Err() error {
	if c.err != nil {
		return c.err
	}
	return c.Cursor.Err()
}
func (c *changeCursor) NextMutation(ctx context.Context, dst *MutationRecord) bool {
	if c.err != nil || !c.Next(ctx, &dst.Record) {
		return false
	}
	values := dst.Record.Values
	pos := -1
	for i, v := range values {
		if v.Field != c.operation {
			continue
		}
		if pos >= 0 {
			c.err = errors.New("duplicate mutation operation")
			return false
		}
		pos = i
		switch strings.ToLower(strings.TrimSpace(v.String)) {
		case "upsert", "insert", "update":
			dst.Kind = MutationUpsert
		case "delete":
			dst.Kind = MutationDelete
		default:
			c.err = errors.New("invalid mutation operation")
			return false
		}
	}
	if pos < 0 {
		c.err = errors.New("missing mutation operation")
		return false
	}
	copy(values[pos:], values[pos+1:])
	values[len(values)-1] = SourceValue{}
	dst.Record.Values = values[:len(values)-1]
	return true
}

// -----------------------------------------------------------------------------
// HTTP extension endpoints for production-scale operations.
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Source helpers for parallel/partition-oriented database ingestion.
// -----------------------------------------------------------------------------

type ParallelSQLPartition struct {
	Name  string
	Query string
	Args  []any
}

type ParallelSQLSourceSet struct {
	DB         *sql.DB
	Partitions []ParallelSQLPartition
	IDColumn   string
	SeqColumn  string
	Columns    []SQLColumn
}

func (p ParallelSQLSourceSet) SourceFor(i int) SQLQuerySource {
	part := p.Partitions[i]
	return SQLQuerySource{DB: p.DB, Query: part.Query, Args: part.Args, IDColumn: p.IDColumn, SeqColumn: p.SeqColumn, Columns: p.Columns}
}

func IndexParallelSQL(ctx context.Context, mgr *MultiIndexManager, baseIndexID string, set ParallelSQLSourceSet, cfg Config, opt BulkOptions, workers int) ([]BulkStats, error) {
	if workers <= 0 {
		workers = 4
	}
	stats := make([]BulkStats, len(set.Partitions))
	errCh := make(chan error, len(set.Partitions))
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for i := range set.Partitions {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			id := cleanIndexID(baseIndexID + "-" + set.Partitions[i].Name)
			if _, err := mgr.Register(IndexDefinition{ID: id, Config: cfg}); err != nil {
				errCh <- err
				return
			}
			st, err := mgr.ReloadFromSource(ctx, id, set.SourceFor(i), opt)
			stats[i] = st
			if err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	if err := <-errCh; err != nil {
		return stats, err
	}
	return stats, nil
}
