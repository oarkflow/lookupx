package lookupx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// Incremental SQL / CDC-style sync contracts: a checkpoint of how far a
// change stream has been applied, and the insert/update/delete mutation
// pipeline (ApplyMutations, ChangeSource) that consumes it.

type IncrementalCheckpoint struct {
	LastSeq       uint64    `json:"last_seq"`
	LastUpdatedAt time.Time `json:"last_updated_at"`
	LastID        string    `json:"last_id,omitempty"`
	// Binding ties the checkpoint to source/schema/index state.
	Binding *CheckpointBinding `json:"binding,omitempty"`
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
	binding := CheckpointBinding{SourceFingerprint: opt.SourceFingerprint, SchemaHash: SchemaHash(ix.cfg.Schema)}
	if opt.Resume && opt.Checkpoint != nil {
		if bound, ok := opt.Checkpoint.(BoundCheckpointStore); ok {
			stored, exists, err := bound.LoadBinding(ctx, opt.Name)
			if err != nil {
				return st, err
			}
			if exists {
				if err := stored.verifyAgainst(binding); err != nil {
					return st, err
				}
				if opt.ExpectedBinding != nil {
					if err := stored.verifyAgainst(*opt.ExpectedBinding); err != nil {
						return st, err
					}
				}
			}
		}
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
		if err := saveBoundCheckpoint(ctx, ix, opt, binding, st.LastSeq); err != nil {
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
