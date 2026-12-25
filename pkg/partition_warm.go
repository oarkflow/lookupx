package lookupx

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// WarmPartitions proactively opens every manifest's serving partition into
// the shared partition cache (servingPartitions) and immediately releases
// it. This pays the cold mmap-decode cost once, in the background, right
// after a build/reload finishes, instead of inline with the first real
// user query that happens to land on a given partition.
//
// Each partition is released back to the cache rather than pinned, so a
// warmed-but-idle partition is still evictable under memory pressure like
// any other cache entry; warming only changes when the decode cost is paid,
// not the low-memory retention policy itself.
func WarmPartitions(ctx context.Context, store PersistentStore, manifests []PersistentManifest, cfg Config) (warmed int, err error) {
	if store == nil {
		return 0, nil
	}
	signature := partitionConfigSignature(cfg)
	for _, man := range manifests {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return warmed, ctxErr
		}
		_, release, openErr := servingPartitions.acquire(ctx, store, man, cfg, signature)
		if openErr != nil {
			err = openErr
			continue
		}
		release()
		warmed++
	}
	return warmed, err
}

// WarmPublishedPartitions warms the partitions referenced by an index's
// currently published catalog (dataDir/<id>/partitions.json), using the
// same store selection and Config as user queries. Call it at startup:
// otherwise the previously published partitions — which keep serving while
// a startup rebuild streams the source — are cold, and the first query on
// each index pays every partition's mmap decode inline.
func WarmPublishedPartitions(ctx context.Context, dataDir, indexID string, cfg Config) (int, error) {
	dataset, err := loadServingCatalog(filepath.Join(dataDir, cleanIndexID(indexID), "partitions.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	if len(dataset.Generations) == 0 {
		return 0, nil
	}
	root := strings.TrimSpace(dataset.Root)
	if root == "" {
		root = dataDir
	}
	var store PersistentStore = FileSegmentStore{Root: root}
	if strings.EqualFold(dataset.Generations[0].Format, string(LayoutMMapParts)) {
		store = FileMMapSegmentStore{Root: root}
	}
	return WarmPartitions(ctx, store, dataset.Generations, cfg)
}

// WarmAllPublishedPartitions warms every managed index's published catalog.
func WarmAllPublishedPartitions(ctx context.Context, mgr *MultiIndexManager, dataDir string) {
	if mgr == nil {
		return
	}
	for _, info := range mgr.List() {
		if ctx.Err() != nil {
			return
		}
		managed, ok := mgr.Managed(info.ID)
		if !ok || managed.Index == nil {
			continue
		}
		started := time.Now()
		warmed, err := WarmPublishedPartitions(ctx, dataDir, info.ID, managed.Index.cfg)
		if err != nil {
			LogKV("index_partitions_warm_failed", "index", info.ID, "warmed", warmed, "error", err, "elapsed", time.Since(started))
		} else if warmed > 0 {
			LogKV("index_partitions_warmed", "index", info.ID, "partitions", warmed, "phase", "startup", "elapsed", time.Since(started))
		}
	}
}
