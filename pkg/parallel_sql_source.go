package lookupx

import (
	"context"
	"database/sql"
	"sync"
)

// Source helpers for parallel/partition-oriented database ingestion: splitting
// one SQL table into disjoint query partitions and indexing each concurrently
// into its own index via IndexParallelSQL.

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
