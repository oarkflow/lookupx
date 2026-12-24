package pkg

import (
	"bufio"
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// -----------------------------------------------------------------------------
// Production-scale extension state. Kept outside Index to avoid changing public
// construction code while still allowing persistent segments, composite lookup,
// frozen mode and plan/task metadata to be attached to any index instance.
// -----------------------------------------------------------------------------

type indexExtras struct {
	mu                sync.RWMutex
	frozen            bool
	composite         *TupleCompositeIndex // deprecated/domain-specific wrapper
	genericComposites map[string]*CompositeIndex
	planner           *QueryPlanCache
	storeDir          string
}

var extraIndexes sync.Map // map[*Index]*indexExtras

func extras(ix *Index) *indexExtras {
	if ix == nil {
		return nil
	}
	if v, ok := extraIndexes.Load(ix); ok {
		return v.(*indexExtras)
	}
	ex := &indexExtras{planner: NewQueryPlanCache(1024)}
	v, _ := extraIndexes.LoadOrStore(ix, ex)
	return v.(*indexExtras)
}

// Freeze compacts and prepares read-mostly acceleration structures. It is safe to
// call after a full or incremental load. Mutable operations still work, but the
// method records that readers can use frozen fast paths and builds the composite
// record index when possible.
func (ix *Index) Freeze() error {
	if ix == nil {
		return errors.New("nil index")
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	ex := extras(ix)
	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.composite == nil && ix.fields["term"] != nil && ix.fields["group_id"] != nil && ix.fields["date_key"] != nil {
		ex.composite = NewTupleCompositeIndex()
		if err := ex.composite.buildLocked(ix); err != nil {
			return err
		}
	}
	ex.frozen = true
	return nil
}

func (ix *Index) IsFrozen() bool {
	ex := extras(ix)
	if ex == nil {
		return false
	}
	ex.mu.RLock()
	v := ex.frozen
	ex.mu.RUnlock()
	return v
}

// -----------------------------------------------------------------------------
// Composite record lookup: (term, group_id, date_key) -> postings. This is the
// fastest path for Dataset/DatasetB/DatasetC style exact lookups and avoids generic bool
// intersections for the common query shape.
// -----------------------------------------------------------------------------

type TupleKey struct {
	TermID   uint32
	GroupID  uint32
	DateKey  uint32
	SourceID uint16
}

type TupleCompositeIndex struct {
	mu        sync.RWMutex
	terms     map[string]uint32
	revTerms  []string
	sources   map[string]uint16
	revSource []string
	postings  map[TupleKey]*Bitmap
	singles   map[TupleKey]DocID
}

func NewTupleCompositeIndex() *TupleCompositeIndex {
	return &TupleCompositeIndex{terms: make(map[string]uint32), revTerms: []string{""}, sources: map[string]uint16{"": 0}, revSource: []string{""}, postings: make(map[TupleKey]*Bitmap), singles: make(map[TupleKey]DocID)}
}

func (c *TupleCompositeIndex) internTermLocked(term string) uint32 {
	term = strings.ToLower(strings.TrimSpace(term))
	if term == "" {
		return 0
	}
	if id, ok := c.terms[term]; ok {
		return id
	}
	id := uint32(len(c.revTerms))
	c.terms[term] = id
	c.revTerms = append(c.revTerms, term)
	return id
}
func (c *TupleCompositeIndex) termIDLocked(term string) uint32 {
	return c.terms[strings.ToLower(strings.TrimSpace(term))]
}
func (c *TupleCompositeIndex) internSourceLocked(source string) uint16 {
	source = strings.ToLower(strings.TrimSpace(source))
	if id, ok := c.sources[source]; ok {
		return id
	}
	id := uint16(len(c.revSource))
	c.sources[source] = id
	c.revSource = append(c.revSource, source)
	return id
}
func (c *TupleCompositeIndex) sourceIDLocked(source string) uint16 {
	return c.sources[strings.ToLower(strings.TrimSpace(source))]
}

func (c *TupleCompositeIndex) Add(term string, groupID uint32, date_key string, source string, did DocID) {
	if c == nil || did == 0 || term == "" || groupID == 0 || date_key == "" {
		return
	}
	dd, ok := EncodeDateYYYYMMDD(date_key)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	key := TupleKey{TermID: c.internTermLocked(term), GroupID: groupID, DateKey: dd, SourceID: c.internSourceLocked(source)}
	if bm := c.postings[key]; bm != nil {
		bm.Add(did)
		return
	}
	if prev := c.singles[key]; prev != 0 {
		bm := NewBitmapCap(did + 1)
		bm.Add(prev)
		bm.Add(did)
		delete(c.singles, key)
		c.postings[key] = bm
		return
	}
	c.singles[key] = did
}

func (c *TupleCompositeIndex) Bitmap(term string, groupID uint32, date_key string, source string) *Bitmap {
	if c == nil {
		return NewBitmap()
	}
	dd, ok := EncodeDateYYYYMMDD(date_key)
	if !ok {
		return NewBitmap()
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	tid := c.termIDLocked(term)
	if tid == 0 {
		return NewBitmap()
	}
	sid := c.sourceIDLocked(source)
	key := TupleKey{TermID: tid, GroupID: groupID, DateKey: dd, SourceID: sid}
	if did := c.singles[key]; did != 0 {
		b := NewBitmapCap(did + 1)
		b.Add(did)
		return b
	}
	if bm := c.postings[key]; bm != nil {
		return bm.Clone()
	}
	return NewBitmap()
}

func (c *TupleCompositeIndex) Search(ix *Index, term string, groupID uint32, date_key string, source string, limit int, dst []Hit) []Hit {
	dst = dst[:0]
	if ix == nil || c == nil {
		return dst
	}
	bm := c.Bitmap(term, groupID, date_key, source)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	bm.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		dst = append(dst, Hit{ID: ix.externalID(id), DocID: id, Score: 1})
		return limit <= 0 || len(dst) < limit
	})
	return dst
}

func (c *TupleCompositeIndex) BuildFromIndex(ix *Index) error {
	if ix == nil {
		return errors.New("nil index")
	}
	// Build by intersecting generic term/group/date_key postings. This is a best
	// effort fallback for already-loaded indexes. Streaming sources update the
	// composite index directly and are much faster for 100M+ rows.
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return c.buildLocked(ix)
}
func (c *TupleCompositeIndex) buildLocked(ix *Index) error {
	termFI := ix.fields["term"]
	workFI := ix.fields["group_id"]
	date_keyFI := ix.fields["date_key"]
	if termFI == nil || workFI == nil || date_keyFI == nil {
		return nil
	}
	// did -> value is filled with one forward pass per field (each posting
	// already names the doc ids that hold it), rather than reverse-scanning
	// every group_id/date_key term for every document. The old approach was
	// O(docs * distinct group_id/date_key values); this is O(docs + terms).
	n := int(ix.nextDocID)
	work := make([]string, n)
	dateKey := make([]string, n)
	fillDenseLocked := func(fi *fieldIndex, dst []string) {
		for v, did := range fi.termOne {
			if int(did) < len(dst) {
				dst[did] = v
			}
		}
		for v, bm := range fi.terms {
			bm.Each(func(did DocID) bool {
				if int(did) < len(dst) {
					dst[did] = v
				}
				return true
			})
		}
	}
	fillDenseLocked(workFI, work)
	fillDenseLocked(date_keyFI, dateKey)
	addForDoc := func(term string, did DocID) {
		if int(did) >= len(work) {
			return
		}
		w, dk := work[did], dateKey[did]
		wi, _ := strconv.ParseUint(w, 10, 32)
		if wi > 0 && dk != "" {
			c.Add(term, uint32(wi), dk, "", did)
		}
	}
	for term, did := range termFI.termOne {
		addForDoc(term, did)
	}
	for term, bm := range termFI.terms {
		bm.Each(func(did DocID) bool { addForDoc(term, did); return true })
	}
	return nil
}

func (ix *Index) EnableTupleComposite() {
	extras(ix).mu.Lock()
	extras(ix).composite = NewTupleCompositeIndex()
	extras(ix).mu.Unlock()
}
func (ix *Index) TupleComposite() *TupleCompositeIndex {
	ex := extras(ix)
	ex.mu.RLock()
	c := ex.composite
	ex.mu.RUnlock()
	return c
}

func (ix *Index) TupleLookup(term string, groupID uint32, date_key string, limit int, dst []Hit) []Hit {
	ex := extras(ix)
	ex.mu.RLock()
	c := ex.composite
	ex.mu.RUnlock()
	if c == nil {
		return dst[:0]
	}
	return c.Search(ix, term, groupID, date_key, "", limit, dst)
}

// TupleCompositeQuery can be returned by ParseLookupQuery. It falls back to
// generic bool filtering when a composite index has not been built yet.
type TupleCompositeQuery struct {
	Term    string
	GroupID uint32
	DateKey string
	Source  string
}

func (q TupleCompositeQuery) eval(ix *Index) *Bitmap {
	ex := extras(ix)
	ex.mu.RLock()
	c := ex.composite
	ex.mu.RUnlock()
	if c != nil {
		return c.Bitmap(q.Term, q.GroupID, q.DateKey, q.Source)
	}
	return TupleQuery(q.Term, strconv.FormatUint(uint64(q.GroupID), 10), q.DateKey).eval(ix)
}

// ParseLookupQueryFast parses URL query strings and returns a composite query
// when term + group_id + date_key are present.
func ParseLookupQueryFast(raw string) Query {
	raw = strings.TrimPrefix(raw, "?")
	vals := map[string]string{}
	for _, p := range strings.Split(raw, "&") {
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) == 2 {
			vals[kv[0]] = kv[1]
		}
	}
	if vals["term"] != "" && vals["group_id"] != "" && vals["date_key"] != "" {
		wi, _ := strconv.ParseUint(vals["group_id"], 10, 32)
		if wi > 0 {
			return TupleCompositeQuery{Term: vals["term"], GroupID: uint32(wi), DateKey: vals["date_key"], Source: vals["source"]}
		}
	}
	return TupleQuery(vals["term"], vals["group_id"], vals["date_key"])
}

func EncodeDateYYYYMMDD(s string) (uint32, bool) {
	if len(s) != 10 {
		return 0, false
	}
	y, err1 := strconv.Atoi(s[0:4])
	m, err2 := strconv.Atoi(s[5:7])
	d, err3 := strconv.Atoi(s[8:10])
	if err1 != nil || err2 != nil || err3 != nil || s[4] != '-' || s[7] != '-' {
		return 0, false
	}
	// Civil days from Howard Hinnant's algorithm, offset to uint32.
	y -= boolToInt(m <= 2)
	era := divFloor(y, 400)
	yoe := y - era*400
	mp := m + map[bool]int{true: 9, false: -3}[m <= 2]
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	days := era*146097 + doe - 719468
	return uint32(int64(days) + 1<<31), true
}
func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
func divFloor(a, b int) int {
	q := a / b
	r := a % b
	if r != 0 && ((r < 0) != (b < 0)) {
		q--
	}
	return q
}

// -----------------------------------------------------------------------------
// Persistent index storage. The implementation stores complete internal lookup
// structures, not just source documents, so DisableSource indexes can be restored.
// It is segment-manifest compatible: each save writes generation N and atomically
// advances CURRENT. For billion-row deployments, create many partition/segment
// directories and load them through MultiIndexManager.
// -----------------------------------------------------------------------------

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
}

func (s FileSegmentStore) dir(indexID string) string {
	return filepath.Join(s.Root, cleanIndexID(indexID))
}
func (s FileSegmentStore) SaveIndex(ctx context.Context, indexID string, ix *Index) (PersistentManifest, error) {
	if s.Root == "" {
		return PersistentManifest{}, errors.New("store root required")
	}
	if ix == nil {
		return PersistentManifest{}, errors.New("nil index")
	}
	base := s.dir(indexID)
	if err := os.MkdirAll(base, 0755); err != nil {
		return PersistentManifest{}, err
	}
	gen := uint64(time.Now().UnixNano())
	genDir := filepath.Join(base, fmt.Sprintf("generation-%020d", gen))
	if err := os.MkdirAll(genDir, 0755); err != nil {
		return PersistentManifest{}, err
	}
	dataPath := filepath.Join(genDir, "index.gob")
	f, err := os.Create(dataPath + ".tmp")
	if err != nil {
		return PersistentManifest{}, err
	}
	digest := sha256.New()
	ix.mu.RLock()
	docs := ix.countLiveLocked(ix.live)
	err = ix.encodePersistentLocked(io.MultiWriter(f, digest))
	ix.mu.RUnlock()
	if err == nil {
		err = f.Sync()
		if err == nil {
			err = f.Close()
		} else {
			_ = f.Close()
		}
	} else {
		_ = f.Close()
	}
	if err != nil {
		return PersistentManifest{}, err
	}
	if err = os.Rename(dataPath+".tmp", dataPath); err != nil {
		return PersistentManifest{}, err
	}
	man := PersistentManifest{Checksum: hex.EncodeToString(digest.Sum(nil)), IndexID: cleanIndexID(indexID), Generation: gen, CreatedAt: time.Now().UTC(), Docs: uint64(docs), Path: genDir, Frozen: ix.IsFrozen(), Format: "lookupx-gob-segment-v3-gzip-no-ext-map"}
	mb, err := json.MarshalIndent(man, "", "  ")
	if err != nil {
		return PersistentManifest{}, err
	}
	if err = writeSyncedFile(filepath.Join(genDir, "manifest.json"), mb, 0644); err != nil {
		return PersistentManifest{}, err
	}
	if err = syncDir(genDir); err != nil {
		return PersistentManifest{}, err
	}
	if err = syncDir(base); err != nil {
		return PersistentManifest{}, err
	}
	if err := ctx.Err(); err != nil {
		return PersistentManifest{}, err
	}
	if err := verifyPayload(man); err != nil {
		return PersistentManifest{}, err
	}
	if err = replaceCurrentPointer(base, filepath.Base(genDir)); err != nil {
		return PersistentManifest{}, err
	}
	return man, syncDir(base)
}
func (s FileSegmentStore) LoadIndex(ctx context.Context, indexID string, cfg Config) (*Index, PersistentManifest, error) {
	base := s.dir(indexID)
	cur, err := os.ReadFile(filepath.Join(base, "CURRENT"))
	if err != nil {
		return nil, PersistentManifest{}, err
	}
	genDir := filepath.Join(base, strings.TrimSpace(string(cur)))
	mb, err := os.ReadFile(filepath.Join(genDir, "manifest.json"))
	if err != nil {
		return nil, PersistentManifest{}, err
	}
	var man PersistentManifest
	if err = json.Unmarshal(mb, &man); err != nil {
		return nil, man, err
	}
	man.Path = genDir
	if err := verifyPayload(man); err != nil {
		return nil, man, err
	}
	f, err := os.Open(filepath.Join(genDir, "index.gob"))
	if err != nil {
		return nil, man, err
	}
	defer f.Close()
	var dump persistentDump
	if err = decodePersistent(f, &dump); err != nil {
		return nil, man, err
	}
	if cfg.Schema.Fields != nil {
		dump.Config.Schema = cfg.Schema
	}
	ix, err := New(dump.Config)
	if err != nil {
		return nil, man, err
	}
	if err = ix.restorePersistentDump(&dump); err != nil {
		_ = ix.Close()
		return nil, man, err
	}
	return ix, man, nil
}
func (s FileSegmentStore) ListGenerations(ctx context.Context, indexID string) ([]PersistentManifest, error) {
	base := s.dir(indexID)
	ents, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// A never-persisted index has no generation directory yet; that is
			// not a fault, just zero generations (e.g. an in-memory-only index
			// being compacted for its vector ANN graph via /compact).
			return []PersistentManifest{}, nil
		}
		return nil, err
	}
	out := []PersistentManifest{}
	for _, e := range ents {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "generation-") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(base, e.Name(), "manifest.json"))
		if err == nil {
			var m PersistentManifest
			if json.Unmarshal(b, &m) == nil {
				out = append(out, m)
			}
		}
	}
	return out, nil
}

func (ix *Index) SavePersistent(ctx context.Context, store PersistentStore, indexID string) (PersistentManifest, error) {
	return store.SaveIndex(ctx, indexID, ix)
}
func OpenPersistent(ctx context.Context, store PersistentStore, indexID string, cfg Config) (*Index, PersistentManifest, error) {
	return store.LoadIndex(ctx, indexID, cfg)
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
	ex := extras(ix)
	ex.mu.RLock()
	d.Frozen = ex.frozen
	if ex.composite != nil {
		d.Composite = dumpComposite(ex.composite)
	}
	ex.mu.RUnlock()
	return write(d)
}

// decodePersistent accepts both the original raw gob generation and the
// compressed streaming format so existing indexes remain readable.
func decodePersistent(r io.Reader, dst *persistentDump) error {
	br := bufio.NewReader(r)
	magic, err := br.Peek(2)
	if err != nil && err != io.EOF {
		return err
	}
	if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		zr, err := gzip.NewReader(br)
		if err != nil {
			return err
		}
		defer zr.Close()
		return gob.NewDecoder(zr).Decode(dst)
	}
	return gob.NewDecoder(br).Decode(dst)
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

// -----------------------------------------------------------------------------
// Async reload/index task manager. Designed for 100M/1B row reloads where HTTP
// requests must return immediately and progress must be observable/cancellable.
// -----------------------------------------------------------------------------

type TaskStatus string

const (
	TaskQueued    TaskStatus = "queued"
	TaskRunning   TaskStatus = "running"
	TaskSucceeded TaskStatus = "succeeded"
	TaskFailed    TaskStatus = "failed"
	TaskCancelled TaskStatus = "cancelled"
)

type TaskInfo struct {
	ID         string       `json:"id"`
	IndexID    string       `json:"index_id"`
	Status     TaskStatus   `json:"status"`
	StartedAt  time.Time    `json:"started_at,omitempty"`
	FinishedAt time.Time    `json:"finished_at,omitempty"`
	Progress   BulkProgress `json:"progress"`
	Stats      BulkStats    `json:"stats"`
	Error      string       `json:"error,omitempty"`
}
type TaskManager struct {
	mu      sync.RWMutex
	seq     uint64
	tasks   map[string]*TaskInfo
	cancels map[string]context.CancelFunc
}

func NewTaskManager() *TaskManager {
	return &TaskManager{tasks: map[string]*TaskInfo{}, cancels: map[string]context.CancelFunc{}}
}
func (tm *TaskManager) StartReload(parent context.Context, mgr *MultiIndexManager, indexID string) string {
	ctx, cancel := context.WithCancel(parent)
	id := fmt.Sprintf("task-%d", atomic.AddUint64(&tm.seq, 1))
	ti := &TaskInfo{ID: id, IndexID: indexID, Status: TaskQueued}
	tm.mu.Lock()
	tm.tasks[id] = ti
	tm.cancels[id] = cancel
	tm.mu.Unlock()
	go func() {
		tm.update(id, func(t *TaskInfo) { t.Status = TaskRunning; t.StartedAt = time.Now() })
		stats, err := mgr.Reload(ctx, indexID)
		tm.mu.Lock()
		defer tm.mu.Unlock()
		delete(tm.cancels, id)
		t := tm.tasks[id]
		t.Stats = stats
		t.FinishedAt = time.Now()
		if err != nil {
			if ctx.Err() != nil {
				t.Status = TaskCancelled
			} else {
				t.Status = TaskFailed
				t.Error = err.Error()
			}
		} else {
			t.Status = TaskSucceeded
		}
	}()
	return id
}
func (tm *TaskManager) update(id string, fn func(*TaskInfo)) {
	tm.mu.Lock()
	if t := tm.tasks[id]; t != nil {
		fn(t)
	}
	tm.mu.Unlock()
}
func (tm *TaskManager) Get(id string) (TaskInfo, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if t := tm.tasks[id]; t != nil {
		return *t, true
	}
	return TaskInfo{}, false
}
func (tm *TaskManager) List() []TaskInfo {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	out := make([]TaskInfo, 0, len(tm.tasks))
	for _, t := range tm.tasks {
		out = append(out, *t)
	}
	return out
}
func (tm *TaskManager) Cancel(id string) bool {
	tm.mu.Lock()
	c := tm.cancels[id]
	tm.mu.Unlock()
	if c != nil {
		c()
		return true
	}
	return false
}

var managerTasks sync.Map // map[*MultiIndexManager]*TaskManager
func (m *MultiIndexManager) Tasks() *TaskManager {
	if v, ok := managerTasks.Load(m); ok {
		return v.(*TaskManager)
	}
	tm := NewTaskManager()
	v, _ := managerTasks.LoadOrStore(m, tm)
	return v.(*TaskManager)
}

// -----------------------------------------------------------------------------
// Config-driven multi-index service and partition helpers.
// -----------------------------------------------------------------------------

type ServiceConfig struct {
	Server struct {
		Addr    string   `json:"addr"`
		APIKeys []string `json:"api_keys"`
		DataDir string   `json:"data_dir"`
	} `json:"server"`
	Indexes []ServiceIndexConfig `json:"indexes"`
}
type ServiceIndexConfig struct {
	ID              string                `json:"id"`
	Schema          string                `json:"schema"`
	InitialCapacity int                   `json:"initial_capacity"`
	Persistent      bool                  `json:"persistent"`
	Source          SQLTableReloadRequest `json:"source"`
}

func LoadServiceConfig(path string) (ServiceConfig, error) {
	var c ServiceConfig
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(b, &c)
	return c, err
}
func BuildManagerFromConfig(ctx context.Context, c ServiceConfig) (*MultiIndexManager, error) {
	m := NewMultiIndexManager()
	for _, ic := range c.Indexes {
		schema := TupleLookupSchema()
		if ic.Schema != "" && !strings.Contains(strings.ToLower(ic.Schema), "record") {
			schema = TupleLookupSchema()
		}
		_, err := m.Register(IndexDefinition{ID: ic.ID, Config: Config{Schema: schema, DisableSource: true, InitialCapacity: ic.InitialCapacity, Clock: StaticClock{T: time.Unix(0, 0)}}})
		if err != nil {
			return nil, err
		}
	}
	return m, nil
}

type PartitionRouter struct{ Manager *MultiIndexManager }

func (r PartitionRouter) PartitionID(indexID string, groupID uint32, date_key string) string {
	month := date_key
	if len(month) >= 7 {
		month = month[:7]
	}
	return cleanIndexID(fmt.Sprintf("%s-wi%d-%s", indexID, groupID, month))
}
func (r PartitionRouter) SearchTuple(indexID, term string, groupID uint32, date_key string, limit int, dst []Hit) []Hit {
	if r.Manager == nil {
		return dst[:0]
	}
	if ix, ok := r.Manager.Get(r.PartitionID(indexID, groupID, date_key)); ok {
		return ix.TupleLookup(term, groupID, date_key, limit, dst)
	}
	if ix, ok := r.Manager.Get(indexID); ok {
		return ix.TupleLookup(term, groupID, date_key, limit, dst)
	}
	return dst[:0]
}

// Small HTTP extension handler. Call from MultiServer by registering under /v1 if
// the app wants async tasks/persistence endpoints.
func (ix *Index) updateTupleCompositeFromSource(rec *SourceRecord, did DocID) {
	ex := extras(ix)
	ex.mu.RLock()
	c := ex.composite
	ex.mu.RUnlock()
	if c == nil {
		return
	}
	var term, date_key, source string
	var wi uint64
	for i := range rec.Values {
		v := &rec.Values[i]
		if int(v.Field) >= len(ix.fieldList) {
			continue
		}
		name := ix.fieldList[v.Field].name
		switch name {
		case "term":
			term = v.String
		case "group_id":
			if v.Kind == ValueNumber || v.Kind == ValueTimeUnix {
				wi = uint64(v.Number)
			} else {
				wi, _ = strconv.ParseUint(v.String, 10, 32)
			}
		case "date_key":
			date_key = v.String
		case "source", "code_system":
			source = v.String
		}
	}
	if term != "" && wi > 0 && date_key != "" {
		c.Add(term, uint32(wi), date_key, source, did)
	}
}

// QueryPlanCache stores normalized query templates. It is intentionally small and
// generation-safe; callers should clear it after an index generation swap.
type QueryPlanCache struct {
	mu    sync.RWMutex
	max   int
	order []string
	plans map[string]Query
}

func NewQueryPlanCache(max int) *QueryPlanCache {
	if max <= 0 {
		max = 1024
	}
	return &QueryPlanCache{max: max, plans: map[string]Query{}}
}
func (c *QueryPlanCache) Get(key string) (Query, bool) {
	c.mu.RLock()
	q, ok := c.plans[key]
	c.mu.RUnlock()
	return q, ok
}
func (c *QueryPlanCache) Put(key string, q Query) {
	if c == nil || key == "" || q == nil {
		return
	}
	c.mu.Lock()
	if _, ok := c.plans[key]; !ok {
		c.order = append(c.order, key)
		if len(c.order) > c.max {
			old := c.order[0]
			c.order = c.order[1:]
			delete(c.plans, old)
		}
	}
	c.plans[key] = q
	c.mu.Unlock()
}
func (c *QueryPlanCache) Clear() {
	c.mu.Lock()
	c.order = nil
	c.plans = map[string]Query{}
	c.mu.Unlock()
}

func (ix *Index) CompileLookupQuery(raw string) Query {
	ex := extras(ix)
	key := "lookup:" + raw
	if q, ok := ex.planner.Get(key); ok {
		return q
	}
	q := ParseLookupQueryFast(raw)
	ex.planner.Put(key, q)
	return q
}
