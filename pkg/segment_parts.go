package lookupx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// FileMMapSegmentStore writes mapped snapshots for partition serving. LoadIndex
// returns a mutable heap copy for callers that need updates; the partition query
// path maps posting and column arrays directly from immutable generation files.
// Legacy gob/gzip snapshots remain readable.
// FileMMapSegmentStore persists generations under Root. With
// Compressed set, segment.dat holds the checksummed compressed codec
// segment (LXCS, ~9% of mapped size on the bench corpus) instead of
// the uncompressed mmap format; loading and partition serving detect
// the magic and decode to heap (losing mmap zero-copy — the explicit
// storage-vs-RAM trade-off).
type FileMMapSegmentStore struct {
	Root       string
	Compressed bool
}

func (s FileMMapSegmentStore) dir(indexID string) string {
	return filepath.Join(s.Root, cleanIndexID(indexID))
}

func (s FileMMapSegmentStore) SaveIndex(ctx context.Context, indexID string, ix *Index) (PersistentManifest, error) {
	if s.Root == "" {
		return PersistentManifest{}, errors.New("store root required")
	}
	if ix == nil {
		return PersistentManifest{}, errors.New("nil index")
	}
	if err := ctx.Err(); err != nil {
		return PersistentManifest{}, err
	}
	base, err := storeIndexDir(s.Root, indexID)
	if err != nil {
		return PersistentManifest{}, err
	}
	if err := mkdirAllPrivate(base); err != nil {
		return PersistentManifest{}, err
	}
	unlock := lockSave(base)
	defer unlock()
	dirLock, err := LockDataDir(base)
	if err != nil {
		return PersistentManifest{}, err
	}
	defer dirLock.Close()
	gen, genDir, err := createGenerationDir(base)
	if err != nil {
		return PersistentManifest{}, err
	}
	genName := filepath.Base(genDir)
	cleanup := func(err error) (PersistentManifest, error) {
		_ = safeRemoveAllContained(base, genDir)
		return PersistentManifest{}, err
	}
	payload := filepath.Join(genDir, "segment.dat")
	f, err := os.CreateTemp(genDir, ".segment-*.tmp")
	if err != nil {
		return cleanup(err)
	}
	tmpPath := f.Name()
	_ = f.Chmod(0o600)
	digest := sha256.New()
	var summary *PartitionSummary
	var stats Stats
	var walSeq uint64
	var schemaHash string
	err = func() error {
		if s.Compressed {
			// Encode outside the index lock (dump copy only inside).
			data, err := ix.EncodeCompressedSegment()
			if err != nil {
				return err
			}
			if _, err := io.MultiWriter(f, digest).Write(data); err != nil {
				return err
			}
		}
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		walSeq = ix.walSeq
		schemaHash = SchemaHash(ix.cfg.Schema)
		if !s.Compressed {
			if err := ix.encodeMappedLocked(io.MultiWriter(f, digest)); err != nil {
				return err
			}
		}
		if err := ix.writePartitionPreviewLocked(filepath.Join(genDir, "browse.gob"), gen); err != nil {
			return err
		}
		summary = ix.partitionSummaryLocked()
		stats = Stats{Docs: int(ix.nextDocID - 1), LiveDocs: ix.countLiveLocked(ix.live), DeletedDocs: ix.deleted.Count()}
		return nil
	}()
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(tmpPath)
		return cleanup(err)
	}
	if err = renameReplace(tmpPath, payload); err != nil {
		_ = os.Remove(tmpPath)
		return cleanup(err)
	}
	checksum := hex.EncodeToString(digest.Sum(nil))
	genMan := IndexGeneration{IndexID: cleanIndexID(indexID), Generation: gen, CreatedAt: time.Now().UTC(), Docs: uint64(stats.Docs), LiveDocs: uint64(stats.LiveDocs), DeletedDocs: uint64(stats.DeletedDocs), Layout: LayoutMMapParts, Path: genDir, Checksum: checksum, Frozen: ix.IsFrozen()}
	gb, _ := json.MarshalIndent(genMan, "", "  ")
	if err := writeSyncedFile(filepath.Join(genDir, "generation.json"), gb, 0o600); err != nil {
		return cleanup(err)
	}
	files := map[string]string{"segment.dat": checksum, "generation.json": ""}
	if sum, err := ChecksumFile(filepath.Join(genDir, "generation.json")); err == nil {
		files["generation.json"] = sum
	}
	if sum, err := ChecksumFile(filepath.Join(genDir, "browse.gob")); err == nil {
		files["browse.gob"] = sum // preview is inside the checksum set
	}
	format := string(LayoutMMapParts)
	if s.Compressed {
		format = string(LayoutMMapParts) + "+lxcs"
	}
	man := PersistentManifest{Checksum: checksum, IndexID: cleanIndexID(indexID), Generation: gen, CreatedAt: genMan.CreatedAt, Docs: uint64(stats.LiveDocs), Path: genDir, Frozen: genMan.Frozen, Format: format, FormatVersion: 1, SchemaHash: schemaHash, WALSeq: walSeq, Files: files}
	man.Summary = summary
	mb, err := json.MarshalIndent(man, "", "  ")
	if err != nil {
		return cleanup(err)
	}
	if err := writeSyncedFile(filepath.Join(genDir, "manifest.json"), mb, 0o600); err != nil {
		return cleanup(err)
	}
	if err := syncDir(genDir); err != nil {
		return cleanup(err)
	}
	if err := syncDir(base); err != nil {
		return cleanup(err)
	}
	if err := ctx.Err(); err != nil {
		return cleanup(err)
	}
	if err := replaceCurrentPointer(base, genName); err != nil {
		return cleanup(err)
	}
	if err := syncDir(base); err != nil {
		return man, err
	}
	ix.MarkSnapshotSeq(walSeq)
	return man, nil
}

func writeSyncedFile(path string, data []byte, mode os.FileMode) error {
	if mode == 0o644 {
		mode = 0o600 // stored documents/manifests are private by default
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".write-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return renameReplace(tmpPath, path)
}

func replaceCurrentPointer(base, generation string) error {
	if err := validateGenerationName(generation); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(base, ".CURRENT-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.WriteString(generation); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return renameReplace(tmpPath, filepath.Join(base, "CURRENT"))
}

func (s FileMMapSegmentStore) LoadIndex(ctx context.Context, indexID string, cfg Config) (*Index, PersistentManifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, PersistentManifest{}, err
	}
	base, err := storeIndexDir(s.Root, indexID)
	if err != nil {
		return nil, PersistentManifest{}, err
	}
	genDir, err := currentGenerationDir(base)
	if err != nil {
		return nil, PersistentManifest{}, err
	}
	man, err := loadManifestFile(genDir)
	if err != nil {
		return nil, man, err
	}
	if man.IndexID != "" && man.IndexID != cleanIndexID(indexID) {
		return nil, man, fmt.Errorf("%w: manifest index %q != requested %q", ErrCorrupt, man.IndexID, cleanIndexID(indexID))
	}
	if err = verifyPayload(man); err != nil {
		return nil, man, err
	}
	data, err := readFileBounded(filepath.Join(genDir, payloadFileName(man.Format)), MaxSegmentFileBytes)
	if err != nil {
		return nil, man, err
	}
	var dump persistentDump
	switch {
	case len(data) >= 4 && string(data[:4]) == compressedSegmentMagic:
		var payload []byte
		payload, err = decodeEnvelope(data, compressedSegmentMagic)
		if err == nil {
			var d *persistentDump
			d, err = decodeDumpCodec(payload)
			if err == nil && d != nil {
				dump = *d
			}
		}
	case len(data) >= len(mappedMagic) && isMappedMagic(string(data[:len(mappedMagic)])):
		err = decodeMapped(data, &dump, false)
	default:
		err = decodePersistent(bytes.NewReader(data), &dump)
	}
	if err != nil {
		return nil, man, err
	}
	if cfg.Schema.Fields != nil {
		dump.Config.Schema = cfg.Schema
	}
	dump.Config.InitialCapacity = 0
	ix, err := New(dump.Config)
	if err != nil {
		return nil, man, err
	}
	if err = restoreValidatedDump(ix, &dump); err != nil {
		_ = ix.Close()
		return nil, man, err
	}
	if man.WALSeq > 0 {
		ix.mu.Lock()
		if man.WALSeq > ix.walSeq {
			ix.walSeq = man.WALSeq
		}
		ix.mu.Unlock()
		ix.MarkSnapshotSeq(man.WALSeq)
	}
	return ix, man, nil
}

func (s FileMMapSegmentStore) ListGenerations(ctx context.Context, indexID string) ([]PersistentManifest, error) {
	base, err := storeIndexDir(s.Root, indexID)
	if err != nil {
		return nil, err
	}
	return listGenerationsIn(base)
}

// payloadDigest returns the expected payload checksum. Legacy manifests
// kept it in generation.json; that fallback remains, but a generation with
// no checksum anywhere is refused unless AllowLegacyUnchecksummed is set.
func payloadDigest(man PersistentManifest) (string, error) {
	if man.Checksum != "" {
		return man.Checksum, nil
	}
	if man.Format == string(LayoutMMapParts) && man.Path != "" {
		b, err := readFileBounded(filepath.Join(man.Path, "generation.json"), 16<<20)
		if err == nil {
			var generation IndexGeneration
			if err := json.Unmarshal(b, &generation); err != nil {
				return "", fmt.Errorf("%w: generation metadata: %v", ErrCorrupt, err)
			}
			if generation.Generation != man.Generation || generation.IndexID != man.IndexID {
				return "", fmt.Errorf("%w: generation metadata mismatch", ErrCorrupt)
			}
			if generation.Checksum != "" {
				return generation.Checksum, nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	if AllowLegacyUnchecksummed.Load() {
		return "", nil
	}
	return "", fmt.Errorf("%w: generation %d of %q has no checksum (set AllowLegacyUnchecksummed only for migration)", ErrLegacyFormat, man.Generation, man.IndexID)
}

// verifyPayload checks the payload checksum and, when present, every
// per-file checksum in man.Files (including browse.gob preview).
func verifyPayload(man PersistentManifest) error {
	expected, err := payloadDigest(man)
	if err != nil {
		return err
	}
	if man.Path == "" {
		return fmt.Errorf("%w: manifest path empty", ErrCorrupt)
	}
	if expected != "" {
		actual, err := ChecksumFile(filepath.Join(man.Path, payloadFileName(man.Format)))
		if err != nil {
			return err
		}
		if actual != expected {
			return fmt.Errorf("%w: index %s generation %d checksum mismatch", ErrCorrupt, man.IndexID, man.Generation)
		}
	}
	for name, want := range man.Files {
		if want == "" || name == "manifest.json" || name == "generation.json" || name == payloadFileName(man.Format) {
			continue // payload already verified via Checksum/payloadDigest
		}
		if filepath.Base(name) != name {
			return fmt.Errorf("%w: manifest file entry %q", ErrPathEscape, name)
		}
		actual, err := ChecksumFile(filepath.Join(man.Path, name))
		if err != nil {
			if name == "browse.gob" && errors.Is(err, os.ErrNotExist) {
				continue // preview is optional; absence falls back to partition open
			}
			return err
		}
		if actual != want {
			return fmt.Errorf("%w: index %s generation %d file %s checksum mismatch", ErrCorrupt, man.IndexID, man.Generation, name)
		}
	}
	return nil
}
