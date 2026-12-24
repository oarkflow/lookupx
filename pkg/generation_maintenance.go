package pkg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Generation lifecycle for persisted indexes: listing saved generations,
// checking a generation's postings and checksums, validating or repairing a
// damaged one from source, and compacting superseded generations under a
// retention policy.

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
