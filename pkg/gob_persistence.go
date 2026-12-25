package lookupx

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Persistent index storage. The implementation stores complete internal lookup
// structures, not just source documents, so DisableSource indexes can be restored.
// It is segment-manifest compatible: each save writes generation N and atomically
// advances CURRENT. For datasets too large for one index, create many
// partition/segment directories and load them through MultiIndexManager.

type PersistentStore interface {
	SaveIndex(ctx context.Context, indexID string, ix *Index) (PersistentManifest, error)
	LoadIndex(ctx context.Context, indexID string, cfg Config) (*Index, PersistentManifest, error)
	ListGenerations(ctx context.Context, indexID string) ([]PersistentManifest, error)
}

type FileSegmentStore struct{ Root string }

type PersistentManifest struct {
	Checksum   string            `json:"checksum,omitempty"`
	IndexID    string            `json:"index_id"`
	Generation uint64            `json:"generation"`
	CreatedAt  time.Time         `json:"created_at"`
	Docs       uint64            `json:"docs"`
	Path       string            `json:"path"`
	Frozen     bool              `json:"frozen"`
	Format     string            `json:"format"`
	Summary    *PartitionSummary `json:"summary,omitempty"`
	// Storage-hardening metadata (absent in legacy manifests).
	FormatVersion int               `json:"format_version,omitempty"`
	SchemaHash    string            `json:"schema_hash,omitempty"`
	WALSeq        uint64            `json:"wal_seq,omitempty"`
	Files         map[string]string `json:"files,omitempty"` // name -> sha256 (payload, preview, ...)
}

func (s FileSegmentStore) dir(indexID string) string {
	// Legacy helper kept for callers that only need the path; Save/Load use
	// storeIndexDir which validates + containment-checks.
	return filepath.Join(s.Root, cleanIndexID(indexID))
}

func (s FileSegmentStore) SaveIndex(ctx context.Context, indexID string, ix *Index) (PersistentManifest, error) {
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
	cleanup := func(err error) (PersistentManifest, error) {
		_ = safeRemoveAllContained(base, genDir) // no orphan generations
		return PersistentManifest{}, err
	}
	dataPath := filepath.Join(genDir, "index.gob") // filename kept; content is codec v1
	f, err := os.CreateTemp(genDir, ".index-*.tmp")
	if err != nil {
		return cleanup(err)
	}
	tmpPath := f.Name()
	_ = f.Chmod(0o600)
	digest := sha256.New()
	ix.mu.RLock()
	docs := ix.countLiveLocked(ix.live)
	walSeq := ix.walSeq
	schemaHash := SchemaHash(ix.cfg.Schema)
	err = ix.writePersistentViewLocked(func(d *persistentDump) error {
		return encodePersistentCodec(io.MultiWriter(f, digest), d)
	})
	ix.mu.RUnlock()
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
	if err = renameReplace(tmpPath, dataPath); err != nil {
		_ = os.Remove(tmpPath)
		return cleanup(err)
	}
	man := PersistentManifest{Checksum: hex.EncodeToString(digest.Sum(nil)), IndexID: cleanIndexID(indexID), Generation: gen, CreatedAt: time.Now().UTC(), Docs: uint64(docs), Path: genDir, Frozen: ix.IsFrozen(), Format: FormatCodecV1, FormatVersion: 1, SchemaHash: schemaHash, WALSeq: walSeq, Files: map[string]string{"index.gob": hex.EncodeToString(digest.Sum(nil))}}
	mb, err := json.MarshalIndent(man, "", "  ")
	if err != nil {
		return cleanup(err)
	}
	if err = writeSyncedFile(filepath.Join(genDir, "manifest.json"), mb, 0o600); err != nil {
		return cleanup(err)
	}
	if err = syncDir(genDir); err != nil {
		return cleanup(err)
	}
	if err = syncDir(base); err != nil {
		return cleanup(err)
	}
	if err := ctx.Err(); err != nil {
		return cleanup(err)
	}
	if err = replaceCurrentPointer(base, filepath.Base(genDir)); err != nil {
		return cleanup(err)
	}
	if err := syncDir(base); err != nil {
		return man, err
	}
	ix.MarkSnapshotSeq(walSeq)
	return man, nil
}

func loadManifestFile(genDir string) (PersistentManifest, error) {
	mb, err := readFileBounded(filepath.Join(genDir, "manifest.json"), 16<<20)
	if err != nil {
		return PersistentManifest{}, err
	}
	var man PersistentManifest
	if err := json.Unmarshal(mb, &man); err != nil {
		return man, fmt.Errorf("%w: manifest decode: %v", ErrCorrupt, err)
	}
	man.Path = genDir // derived; never trust the stored path
	return man, nil
}

func readFileBounded(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds %d bytes", ErrTooLarge, path, maxBytes)
	}
	return data, nil
}

// currentGenerationDir resolves CURRENT with validation + containment.
func currentGenerationDir(base string) (string, error) {
	cur, err := readFileBounded(filepath.Join(base, "CURRENT"), 4096)
	if err != nil {
		return "", err
	}
	genName := strings.TrimSpace(string(cur))
	if err := validateGenerationName(genName); err != nil {
		return "", err
	}
	return containedJoin(base, genName)
}

func (s FileSegmentStore) LoadIndex(ctx context.Context, indexID string, cfg Config) (*Index, PersistentManifest, error) {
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
	if err := verifyPayload(man); err != nil {
		return nil, man, err
	}
	data, err := readFileBounded(filepath.Join(genDir, payloadFileName(man.Format)), MaxSegmentFileBytes)
	if err != nil {
		return nil, man, err
	}
	var dump persistentDump
	if err = decodePersistent(bytes.NewReader(data), &dump); err != nil {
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

func listGenerationsIn(base string) ([]PersistentManifest, error) {
	ents, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []PersistentManifest{}, nil
		}
		return nil, err
	}
	out := []PersistentManifest{}
	for _, e := range ents {
		if !e.IsDir() || validateGenerationName(e.Name()) != nil {
			continue
		}
		man, err := loadManifestFile(filepath.Join(base, e.Name()))
		if err == nil {
			out = append(out, man)
		}
	}
	return out, nil
}

func (s FileSegmentStore) ListGenerations(ctx context.Context, indexID string) ([]PersistentManifest, error) {
	base, err := storeIndexDir(s.Root, indexID)
	if err != nil {
		return nil, err
	}
	return listGenerationsIn(base)
}

func (ix *Index) SavePersistent(ctx context.Context, store PersistentStore, indexID string) (PersistentManifest, error) {
	return store.SaveIndex(ctx, indexID, ix)
}
func OpenPersistent(ctx context.Context, store PersistentStore, indexID string, cfg Config) (*Index, PersistentManifest, error) {
	return store.LoadIndex(ctx, indexID, cfg)
}

func init() {
	// Document values are `any`; register the concrete types documents
	// legitimately carry so gob persistence of multi-value/nested docs works.
	gob.Register([]any{})
	gob.Register(map[string]any{})
	gob.Register(Document{})
	gob.Register([]string{})
	gob.Register([]float64{})
	gob.Register([]int64{})
	gob.Register([]int{})
	gob.Register("")
	gob.Register(float64(0))
	gob.Register(bool(false))
	gob.Register(int64(0))
	gob.Register(int(0))
	gob.Register(uint64(0))
}

type persistentDump struct {
	Config        Config
	NextDocID     DocID
	ExtToDoc      map[string]DocID
	DocToExt      []string
	Docs          []Document
	Deleted       []uint64
	Live          []uint64
	Expires       map[DocID]int64
	HasTTL        bool
	HasDeletes    bool
	Fields        map[string]fieldDump
	NumericDense  map[string][]float64
	NumericExists map[string][]uint64
	Strings       map[string]map[DocID]string
	StringColumns map[string][]string
	IP4           map[string]map[DocID]uint32
	Vectors       map[string]map[DocID][]float64
	Composite     *compositeDump
	Frozen        bool
	// Geo points, multi-value columns and compound indexes (added
	// 2026-12-25; older dumps decode with these nil).
	Geo            map[string]map[DocID][2]float64
	MultiStrings   map[string]map[DocID][]string
	MultiNums      map[string]map[DocID][]float64
	Compounds      map[string][]string
	CompoundFields map[string]fieldDump
}
type fieldDump struct {
	Terms        map[string][]uint64
	TermsSparse  map[string][]DocID
	TermOne      map[string]DocID
	Prefix       map[string][]uint64
	PrefixSparse map[string][]DocID
	PrefixOne    map[string]DocID
	Suffix       map[string][]uint64
	SuffixSparse map[string][]DocID
	SuffixOne    map[string]DocID
	Ngram        map[string][]uint64
	NgramSparse  map[string][]DocID
	NgramOne     map[string]DocID
	Unique       map[string]DocID
	Exists       []uint64
	DocLengths   []uint32
	TotalTokens  uint64
	Positions    map[string]map[DocID][]uint32
	ExtraTF      map[string]map[DocID]uint16
}
type compositeDump struct {
	Terms     map[string]uint32
	RevTerms  []string
	Sources   map[string]uint16
	RevSource []string
	Postings  map[TupleKey][]uint64
	Sparse    map[TupleKey][]DocID
	Singles   map[TupleKey]DocID
}

// fillDumpExtrasLocked copies geo/multi-value/compound state into the dump.
// Callers hold at least ix.mu.RLock.
func (ix *Index) fillDumpExtrasLocked(d *persistentDump) {
	if len(ix.geo) > 0 {
		d.Geo = make(map[string]map[DocID][2]float64, len(ix.geo))
		for name, m := range ix.geo {
			cm := make(map[DocID][2]float64, len(m))
			for id, pt := range m {
				cm[id] = [2]float64{pt.lat, pt.lon}
			}
			d.Geo[name] = cm
		}
	}
	if len(ix.multiStrings) > 0 {
		d.MultiStrings = make(map[string]map[DocID][]string, len(ix.multiStrings))
		for name, m := range ix.multiStrings {
			cm := make(map[DocID][]string, len(m))
			for id, vals := range m {
				cm[id] = append([]string(nil), vals...)
			}
			d.MultiStrings[name] = cm
		}
	}
	if len(ix.multiNums) > 0 {
		d.MultiNums = make(map[string]map[DocID][]float64, len(ix.multiNums))
		for name, m := range ix.multiNums {
			cm := make(map[DocID][]float64, len(m))
			for id, vals := range m {
				cm[id] = append([]float64(nil), vals...)
			}
			d.MultiNums[name] = cm
		}
	}
	if len(ix.compounds) > 0 {
		d.Compounds = make(map[string][]string, len(ix.compounds))
		for k, v := range ix.compounds {
			d.Compounds[k] = append([]string(nil), v...)
		}
		d.CompoundFields = make(map[string]fieldDump, len(ix.compoundIndexes))
		for name, fi := range ix.compoundIndexes {
			terms, ts := copyBitmapMap(fi.terms)
			d.CompoundFields[name] = fieldDump{Terms: terms, TermsSparse: ts, TermOne: copyMapStringDoc(fi.termOne), Exists: fi.exists.Words(ix.nextDocID)}
		}
	}
}

func (ix *Index) persistentDump() (*persistentDump, error) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.persistentDumpLocked()
}
func (ix *Index) persistentDumpLocked() (*persistentDump, error) {
	cfg := ix.cfg
	cfg.APIKeys = nil
	cfg.Clock = nil
	cfg.EnableWAL = false
	cfg.WALPath = ""
	d := &persistentDump{Config: cfg, NextDocID: ix.nextDocID, ExtToDoc: copyMapStringDoc(ix.extToDoc), DocToExt: append([]string(nil), ix.docToExt...), Deleted: ix.deleted.Words(ix.nextDocID), Live: ix.live.Words(ix.nextDocID), Expires: copyMapDocInt64(ix.expires), HasTTL: ix.hasTTL, HasDeletes: ix.hasDeletes, Fields: map[string]fieldDump{}, NumericDense: map[string][]float64{}, NumericExists: map[string][]uint64{}, Strings: map[string]map[DocID]string{}, IP4: map[string]map[DocID]uint32{}, Vectors: map[string]map[DocID][]float64{}}
	if !ix.cfg.DisableSource {
		// Documents are immutable after assignment to a DocID; updates allocate a
		// new DocID/document. Snapshot the slice without duplicating every map so
		// persistence does not temporarily double source-record memory.
		d.Docs = append([]Document(nil), ix.docs...)
	}
	for name, fi := range ix.fields {
		if ix.cfg.Schema.Fields[name].IndexAlias != "" {
			continue
		}
		terms, ts := copyBitmapMap(fi.terms)
		prefix, ps := copyBitmapMap(fi.prefix)
		suffix, ss := copyBitmapMap(fi.suffix)
		ngram, ns := copyBitmapMap(fi.ngram)
		d.Fields[name] = fieldDump{Terms: terms, TermsSparse: ts, TermOne: copyMapStringDoc(fi.termOne), Prefix: prefix, PrefixSparse: ps, PrefixOne: copyMapStringDoc(fi.prefixOne), Suffix: suffix, SuffixSparse: ss, SuffixOne: copyMapStringDoc(fi.suffixOne), Ngram: ngram, NgramSparse: ns, NgramOne: copyMapStringDoc(fi.ngramOne), Unique: copyMapStringDoc(fi.unique), Exists: fi.exists.Words(ix.nextDocID), DocLengths: append([]uint32(nil), fi.docLengths...), TotalTokens: fi.totalTokens, Positions: copyPositions(fi.positions), ExtraTF: copyExtraTF(fi.extraTF)}
	}
	for k, v := range ix.numericDense {
		d.NumericDense[k] = append([]float64(nil), v...)
	}
	for k, v := range ix.numericExists {
		d.NumericExists[k] = v.Words(ix.nextDocID)
	}
	for k, v := range ix.strings {
		opt := ix.cfg.Schema.Fields[k]
		if opt.StoredAlias != "" || opt.IndexAlias != "" {
			continue
		}
		m := map[DocID]string{}
		for i, b := range v {
			if i > 0 && b != "" {
				m[DocID(i)] = b
			}
		}
		d.Strings[k] = m
	}
	for k, v := range ix.ip4 {
		m := map[DocID]uint32{}
		for a, b := range v {
			m[a] = b
		}
		d.IP4[k] = m
	}
	for k, v := range ix.vectors {
		m := map[DocID][]float64{}
		for a, b := range v {
			m[a] = append([]float64(nil), b...)
		}
		d.Vectors[k] = m
	}
	ix.fillDumpExtrasLocked(d)
	ex := extras(ix)
	ex.mu.RLock()
	d.Frozen = ex.frozen
	if ex.composite != nil {
		d.Composite = dumpComposite(ex.composite)
	}
	ex.mu.RUnlock()
	return d, nil
}

// encodePersistent streams a point-in-time view of the index to disk while
// holding a read lock. The view reuses immutable index maps/slices, avoiding
// the multi-gigabyte duplicate snapshot that a deep copy would create. Writers
// pause until encoding finishes so the on-disk generation remains consistent.
func (ix *Index) encodePersistent(w io.Writer) error {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.encodePersistentLocked(w)
}
func (ix *Index) encodePersistentLocked(w io.Writer) error {
	return ix.writePersistentViewLocked(func(d *persistentDump) error {
		compressed, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
		if err != nil {
			return err
		}
		if err = gob.NewEncoder(compressed).Encode(d); err != nil {
			_ = compressed.Close()
			return err
		}
		return compressed.Close()
	})
}

func (ix *Index) writePersistentViewLocked(write func(*persistentDump) error) error {
	cfg := ix.cfg
	cfg.APIKeys = nil
	cfg.Clock, cfg.EnableWAL, cfg.WALPath = nil, false, ""
	d := &persistentDump{
		// DocToExt already contains every external ID in DocID order. Omitting
		// ExtToDoc avoids writing a second copy of the same keys to disk; restore
		// rebuilds the live-ID lookup map for mutable indexes.
		Config: cfg, NextDocID: ix.nextDocID,
		DocToExt: ix.docToExt, Deleted: ix.deleted.words, Live: ix.live.words,
		Expires: ix.expires, HasTTL: ix.hasTTL, HasDeletes: ix.hasDeletes,
		Fields:       make(map[string]fieldDump, len(ix.fields)),
		NumericDense: ix.numericDense, NumericExists: make(map[string][]uint64, len(ix.numericExists)),
		Strings: map[string]map[DocID]string{}, StringColumns: make(map[string][]string, len(ix.strings)),
		IP4: ix.ip4, Vectors: ix.vectors,
	}
	if !ix.cfg.DisableSource {
		d.Docs = ix.docs
	}
	for name, fi := range ix.fields {
		if ix.cfg.Schema.Fields[name].IndexAlias != "" {
			continue
		}
		terms, termsSparse := bitmapMapView(fi.terms)
		prefix, prefixSparse := bitmapMapView(fi.prefix)
		suffix, suffixSparse := bitmapMapView(fi.suffix)
		ngram, ngramSparse := bitmapMapView(fi.ngram)
		d.Fields[name] = fieldDump{Terms: terms, TermsSparse: termsSparse, TermOne: fi.termOne, Prefix: prefix, PrefixSparse: prefixSparse, PrefixOne: fi.prefixOne, Suffix: suffix, SuffixSparse: suffixSparse, SuffixOne: fi.suffixOne, Ngram: ngram, NgramSparse: ngramSparse, NgramOne: fi.ngramOne, Unique: fi.unique, Exists: fi.exists.words, DocLengths: fi.docLengths, TotalTokens: fi.totalTokens, Positions: fi.positions, ExtraTF: fi.extraTF}
	}
	for name, bm := range ix.numericExists {
		d.NumericExists[name] = bm.words
	}
	for name, col := range ix.strings {
		opt := ix.cfg.Schema.Fields[name]
		if opt.StoredAlias == "" && opt.IndexAlias == "" {
			d.StringColumns[name] = col
		}
	}
	ix.fillDumpExtrasLocked(d)
	ex := extras(ix)
	ex.mu.RLock()
	d.Frozen = ex.frozen
	if ex.composite != nil {
		d.Composite = dumpComposite(ex.composite)
	}
	ex.mu.RUnlock()
	return write(d)
}

// decodePersistent accepts codec v1 (LXSC envelope), the legacy gob/gzip
// generation and raw gob, so existing indexes remain readable. Input is
// size-bounded; gzip inflation is capped (decompression-bomb guard).
func decodePersistent(r io.Reader, dst *persistentDump) error {
	data, err := io.ReadAll(io.LimitReader(r, MaxSegmentFileBytes+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > MaxSegmentFileBytes {
		return fmt.Errorf("%w: segment exceeds %d bytes", ErrTooLarge, MaxSegmentFileBytes)
	}
	if len(data) >= 4 && string(data[:4]) == codecMagic {
		dump, err := decodePersistentCodec(data)
		if err != nil {
			return err
		}
		*dst = *dump
		return nil
	}
	br := bufio.NewReader(bytes.NewReader(data))
	magic, err := br.Peek(2)
	if err != nil && err != io.EOF {
		return err
	}
	if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		zr, err := gzip.NewReader(br)
		if err != nil {
			return fmt.Errorf("%w: gzip: %v", ErrCorrupt, err)
		}
		defer zr.Close()
		limited := io.LimitReader(zr, MaxInflatedSegmentBytes+1)
		raw, err := io.ReadAll(limited)
		if err != nil {
			return fmt.Errorf("%w: inflate: %v", ErrCorrupt, err)
		}
		if int64(len(raw)) > MaxInflatedSegmentBytes {
			return fmt.Errorf("%w: inflated segment exceeds %d bytes", ErrTooLarge, MaxInflatedSegmentBytes)
		}
		if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(dst); err != nil {
			return fmt.Errorf("%w: gob decode: %v", ErrCorrupt, err)
		}
		return nil
	}
	if err := gob.NewDecoder(br).Decode(dst); err != nil {
		return fmt.Errorf("%w: gob decode: %v", ErrCorrupt, err)
	}
	return nil
}

func bitmapMapView(src map[string]*Bitmap) (map[string][]uint64, map[string][]DocID) {
	dst := make(map[string][]uint64, len(src))
	sparse := make(map[string][]DocID)
	for key, bm := range src {
		if bm == nil {
			continue
		}
		if bm.isDense() {
			dst[key] = bm.words
		} else if len(bm.sparse) != 0 {
			sparse[key] = bm.sparse
		}
	}
	return dst, sparse
}

func (ix *Index) restorePersistentDump(d *persistentDump) error {
	if d == nil {
		return fmt.Errorf("%w: nil dump", ErrCorrupt)
	}
	// Mapped serving compacts DocToExt into mappedIDs (len 0 here).
	if d.NextDocID == 0 || len(d.DocToExt) > 0 && uint64(len(d.DocToExt)) != uint64(d.NextDocID) {
		return fmt.Errorf("%w: invalid document column (nextDocID=%d docToExt=%d)", ErrCorrupt, d.NextDocID, len(d.DocToExt))
	}
	if d.Fields == nil {
		d.Fields = map[string]fieldDump{}
	}
	if d.NumericDense == nil {
		d.NumericDense = map[string][]float64{}
	}
	if d.NumericExists == nil {
		d.NumericExists = map[string][]uint64{}
	}
	if d.Strings == nil {
		d.Strings = map[string]map[DocID]string{}
	}
	if d.StringColumns == nil {
		d.StringColumns = map[string][]string{}
	}
	if d.IP4 == nil {
		d.IP4 = map[string]map[DocID]uint32{}
	}
	if d.Vectors == nil {
		d.Vectors = map[string]map[DocID][]float64{}
	}
	if d.Expires == nil {
		d.Expires = map[DocID]int64{}
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.nextDocID = d.NextDocID
	ix.extToDoc = d.ExtToDoc
	ix.docToExt = d.DocToExt
	if d.Config.DisableSource {
		ix.docs = nil
	} else {
		ix.docs = d.Docs
	}
	ix.deleted = &Bitmap{words: d.Deleted}
	ix.live = &Bitmap{words: d.Live}
	if ix.deleted.words == nil && ix.deleted.sparse == nil {
		ix.deleted = NewBitmap()
	}
	if ix.live.words == nil && ix.live.sparse == nil {
		ix.live = NewBitmap()
	}
	ix.expires = d.Expires
	ix.hasTTL = d.HasTTL
	ix.hasDeletes = d.HasDeletes
	if ix.extToDoc == nil && !ix.cfg.AppendOnly {
		ix.extToDoc = make(map[string]DocID, ix.externalIDCount())
		for i, externalID := range ix.docToExt {
			if externalID == "" || ix.isDeletedOrExpiredLocked(DocID(i)) {
				continue
			}
			ix.extToDoc[externalID] = DocID(i)
		}
	}
	for name, fd := range d.Fields {
		if fi := ix.fields[name]; fi != nil {
			fi.terms = adoptBitmapMapSparse(fd.Terms, fd.TermsSparse)
			fi.termOne = fd.TermOne
			fi.prefix = adoptBitmapMapSparse(fd.Prefix, fd.PrefixSparse)
			fi.prefixOne = fd.PrefixOne
			fi.suffix = adoptBitmapMapSparse(fd.Suffix, fd.SuffixSparse)
			fi.suffixOne = fd.SuffixOne
			fi.ngram = adoptBitmapMapSparse(fd.Ngram, fd.NgramSparse)
			fi.ngramOne = fd.NgramOne
			fi.unique = fd.Unique
			fi.exists = &Bitmap{words: fd.Exists}
			fi.docLengths = fd.DocLengths
			fi.totalTokens = fd.TotalTokens
			fi.positions = fd.Positions
			fi.extraTF = fd.ExtraTF
			if fi.extraTF == nil {
				fi.extraTF = map[string]map[DocID]uint16{}
			}
			if fi.positions == nil {
				fi.positions = map[string]map[DocID][]uint32{}
			}
			fi.termKeys = nil
			fi.patternCache = nil
			fi.patternCacheOrder = nil
			fi.patternCacheBytes = 0
			fi.fuzzyTerms = map[int][]string{}
			if ix.cfg.Schema.Fields[name].Fuzzy {
				for term := range fi.terms {
					fi.addFuzzyTerm(term)
				}
				for term := range fi.termOne {
					fi.addFuzzyTerm(term)
				}
				for term := range fi.unique {
					fi.addFuzzyTerm(term)
				}
			}
			// The portable dump stores positions, not the optional short-phrase accelerator.
			fi.phrases = nil
			fi.phraseOne = nil

		}
	}
	ix.numSorted = map[string][]numPair{}
	ix.ip4Sorted = map[string][]ipPair{}
	ix.numericDense = d.NumericDense
	for field := range ix.numeric {
		col := make(map[DocID]float64)
		ex := &Bitmap{words: d.NumericExists[field]}
		ex.Each(func(id DocID) bool {
			if int(id) < len(d.NumericDense[field]) {
				col[id] = d.NumericDense[field][id]
			}
			return true
		})
		ix.numeric[field] = col
	}
	ix.numericExists = map[string]*Bitmap{}
	for k, v := range d.NumericExists {
		ix.numericExists[k] = &Bitmap{words: v}
	}
	for i := range ix.fieldList {
		ix.fieldList[i].numericDense = ix.numericDense[ix.fieldList[i].name]
		ix.fieldList[i].numericEx = ix.numericExists[ix.fieldList[i].name]
	}
	ix.strings = map[string][]string{}
	for k, v := range d.Strings {
		m := make([]string, int(ix.nextDocID))
		for a, b := range v {
			if int(a) < len(m) {
				m[a] = b
			}
		}
		ix.strings[k] = m
	}
	for k, v := range d.StringColumns {
		ix.strings[k] = v
	}
	for i := range ix.fieldList {
		sf := &ix.fieldList[i]
		if sf.opt.IndexAlias != "" {
			if col := ix.strings[sf.opt.IndexAlias]; col != nil && (sf.opt.Stored || sf.opt.Facetable || sf.special == specialDomain || sf.special == specialURL) {
				ix.strings[sf.name] = col
			}
		}
		if sf.opt.StoredAlias != "" {
			if col := ix.strings[sf.opt.StoredAlias]; col != nil && (sf.opt.Stored || sf.opt.Facetable || sf.special == specialDomain || sf.special == specialURL) {
				ix.strings[sf.name] = col
			}
		}
		sf.stringsCol = ix.strings[sf.name]
	}
	ix.ip4 = d.IP4
	for field := range ix.ip4 {
		ix.ip4Dirty[field] = true
	}
	for field := range ix.numericDense {
		ix.numDirty[field] = true
	}
	ix.vectors = d.Vectors
	ix.anns = map[string]*VectorANN{}
	for k, v := range d.Vectors {
		opt := ix.cfg.Schema.Fields[k]
		if opt.Dim == 0 {
			for _, b := range v {
				opt.Dim = len(b)
				break
			}
		}
		ann := newVectorANNWithOptions(opt, len(v))
		for a, b := range v {
			if !ix.isDeletedOrExpiredLocked(a) {
				ann.Add(a, b)
			}
		}
		ix.anns[k] = ann
	}
	if d.Geo != nil {
		ix.geo = make(map[string]map[DocID]geoPoint, len(d.Geo))
		for name, m := range d.Geo {
			cm := make(map[DocID]geoPoint, len(m))
			for id, pt := range m {
				cm[id] = geoPoint{lat: pt[0], lon: pt[1]}
			}
			ix.geo[name] = cm
		}
	}
	if d.MultiStrings != nil {
		ix.multiStrings = d.MultiStrings
	}
	if d.MultiNums != nil {
		ix.multiNums = d.MultiNums
	}
	if d.Compounds != nil {
		ix.compounds = d.Compounds
		ix.compoundIndexes = make(map[string]*fieldIndex, len(d.CompoundFields))
		for name, fd := range d.CompoundFields {
			fi := newFieldIndex(0, FieldOptions{Kind: FieldKeyword, Lookup: true})
			fi.terms = adoptBitmapMapSparse(fd.Terms, fd.TermsSparse)
			fi.termOne = fd.TermOne
			if fi.termOne == nil {
				fi.termOne = map[string]DocID{}
			}
			fi.exists = &Bitmap{words: fd.Exists}
			ix.compoundIndexes[name] = fi
		}
	}
	ex := extras(ix)
	ex.mu.Lock()
	ex.frozen = d.Frozen
	if d.Composite != nil {
		ex.composite = loadComposite(d.Composite)
	}
	ex.mu.Unlock()
	return nil
}

func copyPositions(in map[string]map[DocID][]uint32) map[string]map[DocID][]uint32 {
	out := make(map[string]map[DocID][]uint32, len(in))
	for term, docs := range in {
		cloned := make(map[DocID][]uint32, len(docs))
		for id, positions := range docs {
			cloned[id] = append([]uint32(nil), positions...)
		}
		out[term] = cloned
	}
	return out
}

func copyExtraTF(in map[string]map[DocID]uint16) map[string]map[DocID]uint16 {
	out := make(map[string]map[DocID]uint16, len(in))
	for term, docs := range in {
		cloned := make(map[DocID]uint16, len(docs))
		for id, tf := range docs {
			cloned[id] = tf
		}
		out[term] = cloned
	}
	return out
}
func copyBitmapMap(in map[string]*Bitmap) (map[string][]uint64, map[string][]DocID) {
	dense, sparse := bitmapMapView(in)
	for key, words := range dense {
		dense[key] = append([]uint64(nil), words...)
	}
	for key, ids := range sparse {
		sparse[key] = append([]DocID(nil), ids...)
	}
	return dense, sparse
}
func loadBitmapMap(in map[string][]uint64) map[string]*Bitmap {
	out := map[string]*Bitmap{}
	for k, w := range in {
		out[k] = &Bitmap{words: append([]uint64(nil), w...)}
	}
	return out
}
func loadBitmapMapSparse(dense map[string][]uint64, sparse map[string][]DocID) map[string]*Bitmap {
	out := loadBitmapMap(dense)
	for key, ids := range sparse {
		out[key] = &Bitmap{sparse: append([]DocID(nil), ids...)}
	}
	return out
}
func adoptBitmapMapSparse(dense map[string][]uint64, sparse map[string][]DocID) map[string]*Bitmap {
	out := make(map[string]*Bitmap, len(dense)+len(sparse))
	for key, words := range dense {
		out[key] = &Bitmap{words: words}
	}
	for key, ids := range sparse {
		out[key] = &Bitmap{sparse: ids}
	}
	return out
}
func copyMapStringDoc(in map[string]DocID) map[string]DocID {
	out := map[string]DocID{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
func copyMapDocInt64(in map[DocID]int64) map[DocID]int64 {
	out := map[DocID]int64{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
func dumpComposite(c *TupleCompositeIndex) *compositeDump {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p := map[TupleKey][]uint64{}
	sparse := map[TupleKey][]DocID{}
	for k, b := range c.postings {
		if b.isDense() {
			p[k] = append([]uint64(nil), b.words...)
		} else {
			sparse[k] = append([]DocID(nil), b.sparse...)
		}
	}
	return &compositeDump{Terms: copyMapStringU32(c.terms), RevTerms: append([]string(nil), c.revTerms...), Sources: copyMapStringU16(c.sources), RevSource: append([]string(nil), c.revSource...), Postings: p, Sparse: sparse, Singles: copyMapKeyDoc(c.singles)}
}
func loadComposite(d *compositeDump) *TupleCompositeIndex {
	c := NewTupleCompositeIndex()
	c.terms = d.Terms
	c.revTerms = d.RevTerms
	c.sources = d.Sources
	c.revSource = d.RevSource
	c.postings = map[TupleKey]*Bitmap{}
	for k, w := range d.Postings {
		c.postings[k] = &Bitmap{words: w}
	}
	for k, ids := range d.Sparse {
		c.postings[k] = &Bitmap{sparse: ids}
	}
	c.singles = d.Singles
	return c
}
func copyMapStringU32(in map[string]uint32) map[string]uint32 {
	out := map[string]uint32{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
func copyMapStringU16(in map[string]uint16) map[string]uint16 {
	out := map[string]uint16{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
func copyMapKeyDoc(in map[TupleKey]DocID) map[TupleKey]DocID {
	out := map[TupleKey]DocID{}
	for k, v := range in {
		out[k] = v
	}
	return out
}
