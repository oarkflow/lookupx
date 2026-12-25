package lookupx

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Memory-budgeted partition sizing and deployment planning for datasets too
// large to index as a single in-memory Index: how many rows each partition
// should hold, how a deployment's partitions map onto grouping keys, and
// what to warn about before relying on partitioned, cold-opened search.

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
	if err := mkdirAllPrivate(dir); err != nil {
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
	if err = renameReplace(tmp, path); err != nil {
		return err
	}
	return syncDir(dir)
}
func LoadPartitionDataset(path string) (PartitionDataset, error) {
	var c PartitionDataset
	b, err := readFileBounded(path, 256<<20)
	if err != nil {
		return c, err
	}
	if err = json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	// Catalog paths are untrusted: generation dirs must be contained in Root.
	if c.Root != "" {
		for _, man := range c.Generations {
			if man.Path == "" {
				continue
			}
			if _, err := containedJoin(c.Root, cleanIndexID(man.IndexID), filepath.Base(man.Path)); err != nil {
				return c, err
			}
			if err := validateGenerationName(filepath.Base(man.Path)); err != nil {
				return c, err
			}
		}
	}
	return c, nil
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
