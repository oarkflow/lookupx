package lookupx

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type fieldIndex struct {
	// Most lookup values are high-cardinality singletons. Keeping the first
	// posting as a DocID avoids allocating a bitmap per unique term during
	// indexing. A bitmap is promoted only when the second distinct doc appears.
	terms, prefix, suffix, ngram            map[string]*Bitmap
	termOne, prefixOne, suffixOne, ngramOne map[string]DocID
	positions                               map[string]map[DocID][]uint32
	singles                                 map[string]*singlePosition
	phrases                                 map[string]*Bitmap
	phraseOne                               map[string]DocID
	unique                                  map[string]DocID
	fuzzyTerms                              map[int][]string
	termKeys                                []string
	termKeysDirty                           bool
	patternCache                            map[string]*Bitmap
	patternCacheOrder                       []string
	patternCacheBytes                       int
	patternCacheMu                          sync.Mutex
	patternBuildMu                          sync.Mutex
	exists                                  *Bitmap
	gen                                     uint64
	blockCache                              map[string][]float32
	blockCacheMu                            sync.RWMutex
	blockCacheGen                           uint64
	capHint                                 DocID
	docLengths                              []uint32
	totalTokens                             uint64
	extraTF                                 map[string]map[DocID]uint16
}

type globalScoreWorkspace struct {
	sparse  map[DocID]float64
	scores  []float64
	touched []DocID
	ranked  []scoredDoc
}

type scoredDoc struct {
	id    DocID
	score float64
}

func globalRankBetter(a, b scoredDoc) bool {
	if a.score == b.score {
		return a.id < b.id
	}
	return a.score > b.score
}

func globalRankWorse(a, b scoredDoc) bool {
	return globalRankBetter(b, a)
}

// globalTopKPush maintains a min-heap whose root is the worst retained result.
func globalTopKPush(heap []scoredDoc, value scoredDoc) []scoredDoc {
	heap = append(heap, value)
	child := len(heap) - 1
	for child > 0 {
		parent := (child - 1) / 2
		if !globalRankWorse(heap[child], heap[parent]) {
			break
		}
		heap[child], heap[parent] = heap[parent], heap[child]
		child = parent
	}
	return heap
}

func globalTopKReplaceWorst(heap []scoredDoc, value scoredDoc) {
	heap[0] = value
	parent := 0
	for {
		left := parent*2 + 1
		if left >= len(heap) {
			return
		}
		worst := left
		right := left + 1
		if right < len(heap) && globalRankWorse(heap[right], heap[left]) {
			worst = right
		}
		if !globalRankWorse(heap[worst], heap[parent]) {
			return
		}
		heap[parent], heap[worst] = heap[worst], heap[parent]
		parent = worst
	}
}

var globalScorePool = sync.Pool{New: func() any { return &globalScoreWorkspace{} }}

func newFieldIndex(capHint int, opt FieldOptions) *fieldIndex {
	// Allocate large maps only for structures that are actually used. This keeps
	// memory low while avoiding repeated map growth on the ingestion hot path.
	termCap, uniqueCap, prefixCap, suffixCap, ngramCap := 0, 0, 0, 0, 0
	if opt.Unique {
		uniqueCap = capHint
	} else if opt.Lookup || opt.Kind == FieldKeyword || opt.Kind == FieldBool || opt.Kind == FieldText || opt.Indexed {
		// Do not preallocate keyword/text term maps from InitialCapacity. A 1.5M-row
		// catalog build with 6 keyword fields used to allocate hundreds of MB
		// before the first page was indexed. Most lookup fields are low/medium
		// cardinality and Go maps grow acceptably; unique fields still preallocate.
		termCap = 64
	}
	if opt.Prefix {
		prefixCap = 256
	}
	if opt.Suffix {
		suffixCap = 256
	}
	if opt.Ngram {
		ngramCap = 512
	}
	return &fieldIndex{
		terms: make(map[string]*Bitmap, termCap), prefix: make(map[string]*Bitmap, prefixCap), suffix: make(map[string]*Bitmap, suffixCap), ngram: make(map[string]*Bitmap, ngramCap),
		termOne: make(map[string]DocID, termCap), prefixOne: make(map[string]DocID, prefixCap), suffixOne: make(map[string]DocID, suffixCap), ngramOne: make(map[string]DocID, ngramCap),
		positions: map[string]map[DocID][]uint32{}, phrases: map[string]*Bitmap{}, phraseOne: map[string]DocID{},
		unique: make(map[string]DocID, uniqueCap), fuzzyTerms: map[int][]string{}, exists: NewBitmapCap(DocID(capHint + 1)), capHint: DocID(capHint + 1), extraTF: map[string]map[DocID]uint16{},
	}
}

type specialNormalizer uint8

const (
	specialNone specialNormalizer = iota
	specialEmail
	specialPhone
	specialDomain
	specialURL
	specialIP
)

type schemaField struct {
	id           FieldID
	name         string
	opt          FieldOptions
	fi           *fieldIndex
	special      specialNormalizer
	analyzeFn    func(text string, dst []string) []string
	stringsCol   []string
	numericDense []float64
	numericEx    *Bitmap
	noDerived    bool
	noLower      bool
}

// specialFromNormalize maps the explicit FieldOptions.Normalize setting to a
// normalizer. Field names never imply one.
func specialFromNormalize(normalize string) specialNormalizer {
	switch strings.ToLower(normalize) {
	case "email":
		return specialEmail
	case "phone":
		return specialPhone
	case "domain":
		return specialDomain
	case "url":
		return specialURL
	case "ip":
		return specialIP
	default:
		return specialNone
	}
}

type numPair struct {
	id DocID
	v  float64
}

type ipPair struct {
	id DocID
	v  uint32
}

type Index struct {
	mu                     sync.RWMutex
	mutationMu             sync.Mutex
	queryMetrics           queryMetrics
	replayed               uint64
	cfg                    Config
	nextDocID              DocID
	extToDoc               map[string]DocID
	docToExt               []string
	docs                   []Document
	deleted                *Bitmap
	live                   *Bitmap
	expires                map[DocID]int64
	hasTTL                 bool
	hasDeletes             bool
	fields                 map[string]*fieldIndex
	fieldList              []schemaField
	termSearchFields       []string
	globalSearchFields     []string
	fieldIDs               map[string]FieldID
	clock                  Clock
	numeric                map[string]map[DocID]float64
	numericDense           map[string][]float64
	numericExists          map[string]*Bitmap
	numSorted              map[string][]numPair
	numDirty               map[string]bool
	strings                map[string][]string
	mappedStrings          map[string]mappedStringColumn
	mappedIDs              mappedStringColumn
	vectors                map[string]map[DocID][]float64
	anns                   map[string]*VectorANN
	ip4                    map[string]map[DocID]uint32
	ip4Sorted              map[string][]ipPair
	ip4Dirty               map[string]bool
	wal                    *os.File
	walSeq                 uint64
	pending                SourceRecord
	pendingErr             error
	aliasColumns           map[string][]FieldID
	closed                 bool
	closedAtomic           atomic.Bool
	extrasPtr              *indexExtras
	snapshotMu             sync.Mutex
	partitionSignatureOnce sync.Once
	partitionSignatures    partitionSignatures
	mappedRelease          func() error
	searchMu               sync.RWMutex
	autoFlushStop          chan struct{}
	autoFlushDone          chan struct{}
	geo                    map[string]map[DocID]geoPoint
	multiStrings           map[string]map[DocID][]string
	multiNums              map[string]map[DocID][]float64
	compounds              map[string][]string
	compoundIndexes        map[string]*fieldIndex
	tokens                 []string
	textTermCounts         map[string]uint32
	scratch                []string
	valScratch             []string
	valScratch2            []string
	anyScratch             []any
	numScratch             []float64
}

func New(cfg Config) (*Index, error) {
	// Safe durability defaults: a WAL-backed index gets batch durability
	// (strict recovery) unless the caller explicitly chose a mode.
	if cfg.Durability != "" {
		mode, err := ParseDurabilityMode(string(cfg.Durability))
		if err != nil {
			return nil, err
		}
		cfg.Durability = mode
		mode.ApplyToConfig(&cfg)
	} else if cfg.EnableWAL || cfg.WALPath != "" {
		cfg.Durability = DefaultDurability
		// Respect an explicit WALSyncEveryWrite=true (sync); otherwise
		// batch turns strict recovery on.
		if cfg.WALSyncEveryWrite {
			cfg.Durability = DurabilitySync
		}
		cfg.StrictRecovery = true
	}
	capHint := cfg.InitialCapacity
	if capHint < 0 {
		capHint = 0
	}
	ix := &Index{cfg: cfg, nextDocID: 1, deleted: NewBitmapCap(DocID(capHint + 1)), live: NewBitmapCap(DocID(capHint + 1)), expires: make(map[DocID]int64), fields: map[string]*fieldIndex{}, fieldIDs: map[string]FieldID{}, numeric: map[string]map[DocID]float64{}, numericDense: map[string][]float64{}, numericExists: map[string]*Bitmap{}, numSorted: map[string][]numPair{}, numDirty: map[string]bool{}, strings: map[string][]string{}, geo: map[string]map[DocID]geoPoint{}, multiStrings: map[string]map[DocID][]string{}, multiNums: map[string]map[DocID][]float64{}, compounds: map[string][]string{}, compoundIndexes: map[string]*fieldIndex{}, vectors: map[string]map[DocID][]float64{}, anns: map[string]*VectorANN{}, ip4: map[string]map[DocID]uint32{}, ip4Sorted: map[string][]ipPair{}, ip4Dirty: map[string]bool{}, docToExt: make([]string, 1, capHint+1)}
	if !cfg.DisableSource {
		ix.docs = make([]Document, 1, capHint+1)
	}
	if !cfg.AppendOnly {
		ix.extToDoc = make(map[string]DocID, capHint)
	}
	if cfg.Clock != nil {
		ix.clock = cfg.Clock
	} else {
		ix.clock = SystemClock{}
	}
	fid := FieldID(0)
	fieldNames := make([]string, 0, len(cfg.Schema.Fields))
	for name := range cfg.Schema.Fields {
		fieldNames = append(fieldNames, name)
	}
	sort.Strings(fieldNames)
	for _, name := range fieldNames {
		opt := cfg.Schema.Fields[name]
		if opt.MinPrefix < 0 || opt.MaxPrefix < 0 || opt.MaxPrefix > 0 && opt.MaxPrefix < opt.MinPrefix || opt.MinGram < 0 || opt.MaxGram < 0 || opt.MaxGram > 0 && opt.MaxGram < opt.MinGram {
			return nil, fmt.Errorf("field %q has invalid prefix or n-gram bounds", name)
		}
		for _, aname := range []string{opt.Analyzer, opt.SearchAnalyzer} {
			if aname == "" {
				continue
			}
			analyzerMu.RLock()
			a := analyzers[aname]
			analyzerMu.RUnlock()
			if a == nil {
				return nil, fmt.Errorf("%w: field %q analyzer %q", ErrUnknownAnalyzer, name, aname)
			}
		}
		if opt.Normalize != "" && specialFromNormalize(opt.Normalize) == specialNone {
			return nil, fmt.Errorf("field %q has unknown normalize %q", name, opt.Normalize)
		}
		if opt.Unique && opt.Kind != FieldKeyword && opt.Kind != FieldBool {
			return nil, fmt.Errorf("unique field %q must be keyword or boolean", name)
		}
		if opt.Kind == FieldText || opt.Kind == FieldKeyword || opt.Kind == FieldBool {
			aliasTarget, hasAliasTarget := cfg.Schema.Fields[opt.IndexAlias]
			deduplicateAlias := opt.IndexAlias != "" && opt.IndexAlias != name && hasAliasTarget &&
				(aliasTarget.Kind == FieldText || aliasTarget.Kind == FieldKeyword || aliasTarget.Kind == FieldBool)
			if !deduplicateAlias {
				ix.globalSearchFields = append(ix.globalSearchFields, name)
			}
			if opt.TermSearch && !(deduplicateAlias && aliasTarget.TermSearch) {
				ix.termSearchFields = append(ix.termSearchFields, name)
			}
		}
		fi := newFieldIndex(capHint, opt)
		sp := specialFromNormalize(opt.Normalize)
		ix.fields[name] = fi
		ix.fieldIDs[name] = fid
		var analyzeFn func(text string, dst []string) []string
		if opt.Kind == FieldText || opt.Indexed {
			aname := opt.Analyzer
			if aname == "" {
				aname = "standard"
			}
			analyzerMu.RLock()
			a := analyzers[aname]
			analyzerMu.RUnlock()
			if a != nil {
				analyzeFn = a.Analyze
			}
		}
		sf := schemaField{
			id: fid, name: name, opt: opt, fi: fi, special: sp,
			analyzeFn: analyzeFn,
			noDerived: !opt.Prefix && !opt.Suffix && !opt.Ngram,
		}
		ix.fieldList = append(ix.fieldList, sf)
		fid++
		if opt.TTLField {
			ix.hasTTL = true
		}
		if opt.Sortable || opt.Facetable || opt.Kind == FieldInt || opt.Kind == FieldFloat || opt.Kind == FieldTime {
			// Dense column is the primary numeric storage. The map is kept only for
			// backwards-compatible numeric facets on explicit facetable fields.
			if opt.Facetable {
				ix.numeric[name] = make(map[DocID]float64, capHint)
			}
			ix.numericDense[name] = make([]float64, capHint+1)
			ix.numericExists[name] = NewBitmapCap(DocID(capHint + 1))
		}
		if opt.Facetable || opt.Stored || sp == specialDomain || sp == specialURL {
			if opt.IndexAlias == "" && opt.StoredAlias == "" {
				ix.strings[name] = make([]string, 1, capHint+1)
			}
		}
		if opt.Kind == FieldVector || opt.Dim > 0 {
			ix.vectors[name] = make(map[DocID][]float64, capHint)
			ix.anns[name] = newVectorANNWithOptions(opt, capHint)
		}
	}
	// Explicit text aliases share postings. Field values and result columns stay
	// independent, while identical text fields avoid building duplicate term maps.
	for i := range ix.fieldList {
		sf := &ix.fieldList[i]
		if sf.opt.IndexAlias == "" {
			continue
		}
		target, ok := ix.fields[sf.opt.IndexAlias]
		if !ok || sf.opt.IndexAlias == sf.name {
			return nil, fmt.Errorf("field %q has invalid index_alias %q", sf.name, sf.opt.IndexAlias)
		}
		targetOpts := cfg.Schema.Fields[sf.opt.IndexAlias]
		if sf.opt.Kind != FieldText || targetOpts.Kind != FieldText || targetOpts.IndexAlias != "" || sf.opt.Analyzer != targetOpts.Analyzer || sf.opt.Lowercase != targetOpts.Lowercase || sf.opt.Fuzzy != targetOpts.Fuzzy || sf.opt.Phrase != targetOpts.Phrase || sf.opt.Prefix != targetOpts.Prefix || sf.opt.MinPrefix != targetOpts.MinPrefix || sf.opt.MaxPrefix != targetOpts.MaxPrefix || sf.opt.Suffix != targetOpts.Suffix || sf.opt.Ngram != targetOpts.Ngram || sf.opt.MinGram != targetOpts.MinGram || sf.opt.MaxGram != targetOpts.MaxGram {
			return nil, fmt.Errorf("field %q index_alias %q requires matching text-index options", sf.name, sf.opt.IndexAlias)
		}
		sf.fi = target
		ix.fields[sf.name] = target
		if targetColumn, ok := ix.strings[sf.opt.IndexAlias]; ok && (sf.opt.Stored || sf.opt.Facetable || sf.special == specialDomain || sf.special == specialURL) {
			ix.strings[sf.name] = targetColumn
		}
	}
	// Stored aliases share the dense DocID column for identical projected values.
	for i := range ix.fieldList {
		sf := &ix.fieldList[i]
		if sf.opt.StoredAlias == "" {
			continue
		}
		target := sf.opt.StoredAlias
		column, ok := ix.strings[target]
		if !ok || target == sf.name || !(sf.opt.Stored || sf.opt.Facetable || sf.special == specialDomain || sf.special == specialURL) {
			return nil, fmt.Errorf("field %q has invalid stored_alias %q", sf.name, target)
		}
		ix.strings[sf.name] = column
	}
	for i, sf := range ix.fieldList {
		if col, ok := ix.strings[sf.name]; ok {
			root := sf.opt.IndexAlias
			if root == "" {
				root = sf.opt.StoredAlias
			}
			if root != "" {
				if ix.aliasColumns == nil {
					ix.aliasColumns = make(map[string][]FieldID)
				}
				ix.aliasColumns[root] = append(ix.aliasColumns[root], sf.id)
			}
			ix.fieldList[i].stringsCol = col
		}
		if dense, ok := ix.numericDense[sf.name]; ok {
			ix.fieldList[i].numericDense = dense
			ix.fieldList[i].numericEx = ix.numericExists[sf.name]
		}
	}
	for _, fields := range cfg.Compounds {
		ix.registerCompoundLocked(fields)
	}
	if cfg.EnableWAL && cfg.WALPath != "" {
		if err := os.MkdirAll(dir(cfg.WALPath), 0700); err != nil {
			return nil, err
		}
		f, err := os.OpenFile(cfg.WALPath, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		ix.wal = f
	}
	if cfg.AutoFlushEvery > 0 && ix.wal != nil {
		ix.autoFlushStop = make(chan struct{})
		ix.autoFlushDone = make(chan struct{})
		go func(stop, done chan struct{}) {
			defer close(done)
			t := time.NewTicker(cfg.AutoFlushEvery)
			defer t.Stop()
			for {
				select {
				case <-stop:
					return
				case <-t.C:
					_ = ix.Flush()
				}
			}
		}(ix.autoFlushStop, ix.autoFlushDone)
	}
	return ix, nil
}

func Open(cfg Config) (*Index, error) {
	ix, err := New(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.SnapshotPath != "" {
		if err := ix.LoadSnapshot(cfg.SnapshotPath); err != nil {
			_ = ix.Close()
			return nil, err
		}
	}
	if cfg.EnableWAL && cfg.WALPath != "" {
		if err := ix.ReplayWAL(cfg.WALPath); err != nil {
			_ = ix.Close()
			return nil, err
		}
	}
	return ix, nil
}

// EnableCompound registers a compound-key field set indexed on every
// subsequent Upsert (existing documents are backfilled from source when
// retained). Compound queries also work without registration via term
// intersection, but registration makes them a single posting lookup.
func (ix *Index) EnableCompound(fields ...string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	ix.registerCompoundLocked(fields)
	// Backfill from retained source documents.
	if !ix.cfg.DisableSource {
		key := compoundField(fields)
		fi := ix.compoundIndexes[key]
		for did := DocID(1); did < ix.nextDocID; did++ {
			if ix.isDeletedOrExpiredLocked(did) || int(did) >= len(ix.docs) || ix.docs[did] == nil {
				continue
			}
			if val, ok := ix.compoundValueForDoc(fields, ix.docs[did]); ok {
				addTerm(fi, val, did, false)
			}
		}
	}
}

func (ix *Index) registerCompoundLocked(fields []string) {
	if len(fields) == 0 {
		return
	}
	key := compoundField(fields)
	if ix.compounds == nil {
		ix.compounds = map[string][]string{}
		ix.compoundIndexes = map[string]*fieldIndex{}
	}
	if _, ok := ix.compounds[key]; ok {
		return
	}
	ix.compounds[key] = append([]string(nil), fields...)
	ix.compoundIndexes[key] = newFieldIndex(0, FieldOptions{Kind: FieldKeyword, Lookup: true})
}

func (ix *Index) compoundValueForDoc(fields []string, doc Document) (string, bool) {
	vals := make([]string, len(fields))
	for i, f := range fields {
		v, ok := doc[f]
		if !ok || v == nil {
			return "", false
		}
		opt := ix.cfg.Schema.Fields[f]
		vals[i] = normalizeStringByKind(specialFromNormalize(opt.Normalize), valueString(v), opt.Lowercase)
		if vals[i] == "" {
			return "", false
		}
	}
	return compoundValue(vals), true
}

func (ix *Index) Close() error {
	if ix.autoFlushStop != nil {
		close(ix.autoFlushStop)
		<-ix.autoFlushDone
		ix.autoFlushStop = nil
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	// The global extras registry otherwise roots every closed partition and all
	// of its postings forever, including partitions opened by a single query.
	ix.closed = true
	ix.closedAtomic.Store(true)
	extraIndexes.Delete(ix)
	var err error
	if ix.wal != nil {
		err = ix.wal.Close()
		ix.wal = nil
	}
	if ix.mappedRelease != nil {
		if releaseErr := ix.mappedRelease(); err == nil {
			err = releaseErr
		}
		ix.mappedRelease = nil
	}
	return err
}

func (ix *Index) Upsert(id string, doc Document) error {
	ix.searchMu.Lock()
	defer ix.searchMu.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.upsertLocked(id, doc, true)
}

// validateDocValuesLocked rejects non-finite numerics, unparseable
// numeric/date values and invalid geo points before any mutation.
// Empty strings are treated as missing, not invalid.
func (ix *Index) validateDocValuesLocked(doc Document) error {
	// Merged into validateDocumentLocked (single-pass preflight).
	return nil
}

// sliceValuesInto is sliceValues without allocating for scalar values:
// dst is reused scratch (callers hold ix.mu).
func (ix *Index) sliceValuesInto(v any) []any {
	switch x := v.(type) {
	case []any:
		return x
	case []string:
		ix.anyScratch = ix.anyScratch[:0]
		for _, e := range x {
			ix.anyScratch = append(ix.anyScratch, e)
		}
		return ix.anyScratch
	case []float64:
		ix.anyScratch = ix.anyScratch[:0]
		for _, e := range x {
			ix.anyScratch = append(ix.anyScratch, e)
		}
		return ix.anyScratch
	case []int:
		ix.anyScratch = ix.anyScratch[:0]
		for _, e := range x {
			ix.anyScratch = append(ix.anyScratch, e)
		}
		return ix.anyScratch
	default:
		ix.anyScratch = append(ix.anyScratch[:0], v)
		return ix.anyScratch
	}
}

func sliceValues(v any) []any {
	switch x := v.(type) {
	case []any:
		return x
	case []string:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = e
		}
		return out
	case []float64:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = e
		}
		return out
	case []int:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = e
		}
		return out
	default:
		return []any{v}
	}
}

// BatchUpsert is atomic: every document is validated (including unique
// constraints against the index and within the batch) before any is applied.
func (ix *Index) BatchUpsert(docs map[string]Document) error {
	ids := make([]string, 0, len(docs))
	for id := range docs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	list := make([]Document, len(ids))
	for i, id := range ids {
		list[i] = docs[id]
	}
	return ix.BatchUpsertSlice(ids, list)
}

// BatchUpsertSlice is the lowest-overhead generic batch API. It avoids map iteration
// overhead and acquires the write lock once for the entire batch.
func (ix *Index) BatchUpsertSlice(ids []string, docs []Document) error {
	if len(ids) != len(docs) {
		return errors.New("ids/docs length mismatch")
	}
	ix.searchMu.Lock()
	defer ix.searchMu.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if err := ix.validateBatchLocked(ids, docs); err != nil {
		return err
	}
	for i := range ids {
		if err := ix.upsertLocked(ids[i], docs[i], true); err != nil {
			return err
		}
	}
	return nil
}

func (ix *Index) validateBatchLocked(ids []string, docs []Document) error {
	seenIDs := map[string]bool{}
	uniqueSeen := map[string]string{} // field=value -> doc id
	for i := range ids {
		if ids[i] == "" {
			return errors.New("id required")
		}
		if seenIDs[ids[i]] {
			return fmt.Errorf("%w: duplicate id %q in batch", ErrInvalidDocument, ids[i])
		}
		seenIDs[ids[i]] = true
		if err := ix.validateDocumentLocked(docs[i]); err != nil {
			return err
		}
		if err := ix.validateDocValuesLocked(docs[i]); err != nil {
			return err
		}
		for _, sf := range ix.fieldList {
			if !sf.opt.Unique {
				continue
			}
			v, ok := docs[i][sf.name]
			if !ok || v == nil {
				continue
			}
			for _, raw := range valuesInto(v, nil) {
				val := normalizeStringByKind(sf.special, raw, sf.opt.Lowercase)
				key := sf.name + "\x00" + val
				if prev, dup := uniqueSeen[key]; dup && prev != ids[i] {
					return fmt.Errorf("unique constraint violation on %s=%s", sf.name, val)
				}
				uniqueSeen[key] = ids[i]
				if did, exists := sf.fi.unique[val]; exists && !ix.isDeletedOrExpiredLocked(did) &&
					(ix.cfg.AppendOnly || ix.externalID(did) != ids[i]) && !seenIDs[ix.externalID(did)] {
					return fmt.Errorf("unique constraint violation on %s=%s", sf.name, val)
				}
			}
		}
	}
	return nil
}

func (ix *Index) upsert(id string, doc Document, log bool) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.upsertLocked(id, doc, log)
}

func (ix *Index) upsertLocked(id string, doc Document, log bool) error {
	if ix.closed {
		return os.ErrClosed
	}
	if id == "" {
		return errors.New("id required")
	}
	if err := ix.validateDocumentLocked(doc); err != nil {
		return err
	}
	if err := ix.validateDocValuesLocked(doc); err != nil {
		return err
	}
	for _, sf := range ix.fieldList {
		if !sf.opt.Unique {
			continue
		}
		if v, ok := doc[sf.name]; ok {
			ix.valScratch = valuesInto(v, ix.valScratch)
			for _, raw := range ix.valScratch {
				val := normalizeStringByKind(sf.special, raw, sf.opt.Lowercase)
				if did, exists := sf.fi.unique[val]; exists && !ix.isDeletedOrExpiredLocked(did) && (ix.cfg.AppendOnly || ix.externalID(did) != id) {
					return fmt.Errorf("unique constraint violation on %s=%s", sf.name, val)
				}
			}
		}
	}
	if !ix.cfg.DisableSource || ix.wal != nil {
		doc = cloneDoc(doc)
	} else {
		for _, sf := range ix.fieldList {
			if sf.opt.TimeFormat != "" {
				doc = cloneDoc(doc)
				break
			}
		}
	}

	for _, sf := range ix.fieldList {
		if sf.opt.Kind != FieldTime || sf.opt.TimeFormat == "" || doc[sf.name] == nil {
			continue
		}
		if raw, ok := doc[sf.name].(string); ok {
			if parsed, err := parseTemporalValue(raw, sf.opt.TimeFormat); err == nil {
				doc[sf.name] = formatTemporalValue(parsed, sf.opt.TimeFormat)
			}
		}
	}
	if log && ix.wal != nil {
		if err := ix.appendWALLocked(walRecord{Op: "upsert", ID: id, Doc: doc}); err != nil {
			return err
		}
	}
	did := ix.reserveDocLocked(id)
	if !ix.cfg.DisableSource {
		ix.docs[did] = doc
	}
	ix.indexDocLocked(did, doc)
	return nil
}
func (ix *Index) Delete(id string) error {
	ix.searchMu.Lock()
	defer ix.searchMu.Unlock()
	return ix.delete(id, true)
}

// BatchDelete deletes all ids under one lock; readers never see a
// partially applied batch.
func (ix *Index) BatchDelete(ids []string) error {
	ix.searchMu.Lock()
	defer ix.searchMu.Unlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for _, id := range ids {
		if err := ix.deleteLocked(id, true); err != nil {
			return err
		}
	}
	return nil
}
func (ix *Index) delete(id string, log bool) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.deleteLocked(id, log)
}
func (ix *Index) deleteLocked(id string, log bool) error {
	if err := ix.guardMutationLocked(); err != nil {
		return err
	}
	if ix.cfg.AppendOnly {
		return errors.New("delete by external id is disabled in append-only indexes")
	}
	did, ok := ix.extToDoc[id]
	if !ok {
		return nil
	}
	if log {
		if err := ix.appendWALLocked(walRecord{Op: "delete", ID: id}); err != nil {
			return err
		}
	}
	ix.deleted.Add(did)
	ix.live.Remove(did)
	ix.hasDeletes = true
	delete(ix.extToDoc, id)

	return nil
}

func (ix *Index) Get(id string) (Document, bool) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if ix.closed || ix.cfg.AppendOnly {
		return nil, false
	}
	did, ok := ix.extToDoc[id]
	if !ok || ix.isDeletedOrExpiredLocked(did) {
		return nil, false
	}
	return ix.documentLocked(did), true
}

// documentLocked returns the source document when retained, otherwise it
// reconstructs a result document from configured stored columns. Callers hold
// at least the index read lock.
func (ix *Index) documentLocked(id DocID) Document { return ix.projectLocked(id, nil) }

func (ix *Index) projectLocked(id DocID, fields []string) Document {
	var source Document
	if int(id) < len(ix.docs) {
		source = ix.docs[id]
	}
	if source != nil && len(fields) == 0 {
		if ix.mappedRelease != nil {
			return detachMappedValue(source).(Document)
		}
		return cloneDoc(source)
	}
	n := len(fields)
	if n == 0 {
		n = len(ix.fieldList)
	}
	doc := make(Document, n)
	add := func(sf *schemaField) {
		name := sf.name
		if source != nil {
			if v, ok := source[name]; ok {
				if ix.mappedRelease != nil {
					v = detachMappedValue(v)
				}
				doc[name] = v
			}
			return
		}
		if s, ok := ix.stringValue(name, id); ok {
			if ix.mappedRelease != nil {
				s = strings.Clone(s)
			}
			doc[name] = s
			return
		}
		doc[name] = nil
		if sf.opt.Stored {
			if v, ok := ix.numericValueLocked(name, id); ok {
				switch sf.opt.Kind {
				case FieldTime:
					doc[name] = formatTemporalValue(int64(v), sf.opt.TimeFormat)
				case FieldInt:
					doc[name] = int64(v)
				case FieldFloat:
					doc[name] = v
				}
			}
		}
	}
	if len(fields) > 0 {
		for _, field := range fields {
			if sf, ok := ix.fieldByNameLocked(field); ok {
				add(sf)
			} else if v, ok := source[field]; ok {
				if ix.mappedRelease != nil {
					v = detachMappedValue(v)
				}
				doc[field] = v
			}
		}
	} else {
		for i := range ix.fieldList {
			add(&ix.fieldList[i])
		}
	}
	return doc
}

func stringColumnValue(col []string, id DocID) (string, bool) {
	if id == 0 || uint64(id) >= uint64(len(col)) || col[id] == "" {
		return "", false
	}
	return col[id], true
}

// setStringColumnLocked stores a value in a dense DocID-aligned column. Dense
// columns avoid the hash-bucket and key overhead of one map entry per stored
// field per document. Callers hold ix.mu for writing.
func (ix *Index) setStringColumnLocked(field string, id DocID, value string) {
	col, ok := ix.strings[field]
	if !ok || id == 0 {
		return
	}
	need := int(id) + 1
	if need > cap(col) {
		newCap := cap(col) * 2
		if newCap < need {
			newCap = need
		}
		next := make([]string, len(col), newCap)
		copy(next, col)
		col = next
	}
	if need > len(col) {
		col = col[:need]
	}
	col[id] = value
	root := field
	opt := ix.cfg.Schema.Fields[field]
	if opt.StoredAlias != "" {
		root = opt.StoredAlias
	} else if opt.IndexAlias != "" {
		root = opt.IndexAlias
	}
	ix.strings[root] = col
	ix.fieldList[ix.fieldIDs[root]].stringsCol = col
	for _, fid := range ix.aliasColumns[root] {
		ix.fieldList[fid].stringsCol = col
		ix.strings[ix.fieldList[fid].name] = col
	}
}
func (ix *Index) Count(q Query) int {
	if q == nil {
		q = MatchAll{}
	}
	// Avoid materializing complements for common count-only queries.
	switch x := q.(type) {
	case Term:
		if ix.isTextField(x.Field) {
			bm := x.eval(ix)
			ix.mu.RLock()
			defer ix.mu.RUnlock()
			return ix.countLiveLocked(bm)
		}
		return ix.CountTerm(x.Field, x.Value)
	case MatchAll:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		return ix.countLiveLocked(ix.live)
	case Exists:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		if fi := ix.fields[x.Field]; fi != nil {
			return ix.countLiveLocked(fi.exists)
		}
		return 0
	case Missing:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		if fi := ix.fields[x.Field]; fi != nil {
			return ix.countLiveLocked(ix.live) - ix.countLiveLocked(fi.exists)
		}
		return ix.countLiveLocked(ix.live)
	}
	bm := q.eval(ix)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.countLiveLocked(bm)
}
func (ix *Index) countLiveLocked(bm *Bitmap) int {
	if bm == nil {
		return 0
	}
	if !ix.hasTTL {
		if !ix.hasDeletes {
			return bm.Count()
		}
		return ix.live.IntersectionCount(bm)
	}
	n := 0
	bm.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			n++
		}
		return true
	})
	return n
}

func (ix *Index) Search(req SearchRequest) Result {
	res, _ := ix.SearchInto(req, nil)
	return res
}
func (ix *Index) searchAdvanced(req SearchRequest, dst []Hit, start int64) Result {
	// Partition corpus/cursor path keeps the legacy global scorer (its
	// statistics are supplied by the partition layer).
	if global, ok := globalTermFromQuery(req.Query); ok && (req.corpus != nil || req.after != nil) &&
		len(req.Sort) == 0 && len(req.Facets) == 0 && req.CollapseField == "" {
		return ix.searchGlobalLegacy(req, global, dst, start)
	}
	bm := req.Query.eval(ix)
	plan := ix.buildScorePlan(req.Query, 1)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	n := float64(ix.countLiveLocked(ix.live))
	rp := ix.resolvePlan(plan, n)
	ranked := plan.hasScore()
	facets := ix.facetsWithOptionsLocked(bm, req.Facets, req.FacetOptions)
	aggs := ix.aggregateLocked(bm, req.Aggregations)
	after, _ := decodeSearchAfter(req.SearchAfter)
	if req.Offset < 0 {
		req.Offset = 0
	}
	keep := req.Offset + req.Limit
	if keep < req.Offset {
		keep = 1 << 30
	}

	var ordered []scoredDoc
	total := 0
	collapsedTotal := 0
	scoreSort := false
	for _, sf := range req.Sort {
		if sf.Field == "_score" {
			scoreSort = true
		}
	}
	switch {
	case req.CollapseField != "":
		// Score/sort all matches, keep best per collapse value.
		all := ix.scoreAllLocked(rp, bm, ranked)
		total = len(all)
		if len(req.Sort) > 0 {
			ix.sortScoredLocked(all, req.Sort, rp)
		} else if ranked {
			sort.Slice(all, func(i, j int) bool { return globalRankBetter(all[i], all[j]) })
		}
		seen := map[string]bool{}
		for _, sd := range all {
			key := ""
			if vals := ix.docStringValuesLocked(req.CollapseField, sd.id); len(vals) > 0 {
				key = vals[0]
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			ordered = append(ordered, sd)
		}
		collapsedTotal = len(ordered)
	case len(req.Sort) > 0 && !scoreSort:
		ids := make([]DocID, 0, bm.Count())
		bm.Each(func(id DocID) bool {
			if !ix.isDeletedOrExpiredLocked(id) {
				ids = append(ids, id)
			}
			return true
		})
		total = len(ids)
		ids = ix.sortTopKLocked(ids, req.Sort, keep, nil)
		for _, id := range ids {
			score := 1.0
			if ranked {
				score = rp.score(ix, id)
			}
			ordered = append(ordered, scoredDoc{id: id, score: score})
		}
	case ranked:
		ordered, total = ix.scoreTopK(rp, bm, keep, after)
		if len(req.Sort) > 0 {
			// _score sort (possibly with tie-break fields): re-sort window.
			ix.sortScoredLocked(ordered, req.Sort, rp)
		}
	default:
		ids := make([]DocID, 0, bm.Count())
		bm.Each(func(id DocID) bool {
			if !ix.isDeletedOrExpiredLocked(id) {
				ids = append(ids, id)
			}
			return true
		})
		total = len(ids)
		if len(req.Sort) > 0 {
			ids = ix.sortTopKLocked(ids, req.Sort, keep, nil)
		} else if len(ids) > keep {
			ids = ids[:keep]
		}
		for _, id := range ids {
			ordered = append(ordered, scoredDoc{id: id, score: 1})
		}
	}

	// Rescore window.
	if req.RescoreQuery != nil && len(ordered) > 0 {
		window := req.RescoreWindow
		if window <= 0 || window > len(ordered) {
			window = len(ordered)
		}
		rescorePlan := ix.resolvePlan(ix.buildScorePlan(req.RescoreQuery, 1), n)
		for i := 0; i < window; i++ {
			ordered[i].score += rescorePlan.score(ix, ordered[i].id)
		}
		sort.Slice(ordered[:window], func(i, j int) bool { return globalRankBetter(ordered[i], ordered[j]) })
	}

	from := req.Offset
	if after != nil {
		from = 0
	}
	if from > len(ordered) {
		from = len(ordered)
	}
	to := from + req.Limit
	if to < from || to > len(ordered) {
		to = len(ordered)
	}
	hits := dst[:0]
	for _, sd := range ordered[from:to] {
		hits = append(hits, Hit{ID: ix.externalID(sd.id), DocID: sd.id, Score: sd.score})
		h := &hits[len(hits)-1]
		if req.WithDocs {
			h.Doc = ix.projectLocked(sd.id, req.Projection)
		}
		if req.Explain {
			h.Explanation = rp.explain(ix, sd.id)
		}
	}
	if req.Highlight != nil {
		ix.applyHighlightsLocked(hits, req.Highlight, rp.highlightTerms())
	}
	res := Result{Total: total, Hits: hits, Facets: facets, Aggregations: aggs,
		CollapsedTotal: collapsedTotal, Took: ix.elapsed(start)}
	if len(hits) > 0 && (ranked || after != nil) {
		last := hits[len(hits)-1]
		res.NextSearchAfter = (&searchAfterCursor{Score: last.Score, DocID: last.DocID}).encode()
	}
	return res
}

// scoreAllLocked scores every live candidate (collapse / full-sort paths).
func (ix *Index) scoreAllLocked(rp *resolvedPlan, bm *Bitmap, ranked bool) []scoredDoc {
	out := make([]scoredDoc, 0, bm.Count())
	bm.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		score := 1.0
		if ranked {
			score = rp.score(ix, id)
		}
		out = append(out, scoredDoc{id: id, score: score})
		return true
	})
	return out
}

// searchGlobalLegacy is the partition-corpus GlobalTerm path with boost,
// configurable BM25 parameters and hoisted term-frequency lookups.
func (ix *Index) searchGlobalLegacy(req SearchRequest, global GlobalTerm, dst []Hit, start int64) Result {
	bm := req.Query.eval(ix)
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	ws := globalScorePool.Get().(*globalScoreWorkspace)
	count := bm.Count()
	sparse := int(ix.nextDocID) > 4096 && count < int(ix.nextDocID)/16
	if sparse {
		if ws.sparse == nil {
			ws.sparse = make(map[DocID]float64, count)
		}
		ws.scores = ws.scores[:0]
	} else if cap(ws.scores) < int(ix.nextDocID) {
		ws.scores = make([]float64, ix.nextDocID)
	} else {
		ws.scores = ws.scores[:ix.nextDocID]
	}
	ws.touched = ws.touched[:0]
	ix.globalBM25ScoresLocked(global, ws, bm, req.corpus)
	hasPrefixField := false
	for _, field := range ix.globalTermFields(global) {
		if ix.cfg.Schema.Fields[field].Prefix {
			hasPrefixField = true
			break
		}
	}
	if req.Offset < 0 {
		req.Offset = 0
	}
	keep := req.Offset + req.Limit
	if keep < req.Offset {
		keep = count
	}
	if keep > count {
		keep = count
	}
	ranked := ws.ranked[:0]
	total := 0
	bm.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			total++
			var score float64
			if sparse {
				score = ws.sparse[id]
			} else {
				score = ws.scores[id]
			}
			if score == 0 && (global.Fuzzy || hasPrefixField) {
				score = 0.1
			}
			if req.after != nil && !req.after.before(score, req.ordinal, id) {
				return true
			}
			candidate := scoredDoc{id: id, score: score}
			if len(ranked) < keep {
				ranked = globalTopKPush(ranked, candidate)
			} else if keep > 0 && globalRankBetter(candidate, ranked[0]) {
				globalTopKReplaceWorst(ranked, candidate)
			}
		}
		return true
	})
	sort.Slice(ranked, func(i, j int) bool { return globalRankBetter(ranked[i], ranked[j]) })
	from := req.Offset
	if from > len(ranked) {
		from = len(ranked)
	}
	to := from + req.Limit
	if to < from || to > len(ranked) {
		to = len(ranked)
	}
	hits := dst[:0]
	for _, rankedDoc := range ranked[from:to] {
		id := rankedDoc.id
		h := Hit{ID: ix.externalID(id), DocID: id, Score: rankedDoc.score}
		if req.WithDocs {
			h.Doc = ix.projectLocked(id, req.Projection)
		}
		hits = append(hits, h)
	}
	for _, id := range ws.touched {
		ws.scores[id] = 0
	}
	if cap(ranked) <= 8192 {
		ws.ranked = ranked[:0]
	}
	if sparse {
		clear(ws.sparse)
		if count > 65536 {
			ws.sparse = nil
		}
	}
	if cap(ws.scores) <= 1<<20 {
		globalScorePool.Put(ws)
	}
	return Result{Total: total, Hits: hits, Took: ix.elapsed(start)}
}

func globalTermFromQuery(q Query) (GlobalTerm, bool) {
	switch x := q.(type) {
	case GlobalTerm:
		return x, true
	case latestPerGroupQuery:
		return globalTermFromQuery(x.Candidate)
	case partitionLatestQuery:
		return globalTermFromQuery(x.rule.Candidate)
	case Bool:
		for _, list := range [][]Query{x.Must, x.Filter, x.Should} {
			for _, child := range list {
				if g, ok := globalTermFromQuery(child); ok {
					return g, true
				}
			}
		}
	case And:
		for _, child := range x {
			if g, ok := globalTermFromQuery(child); ok {
				return g, true
			}
		}
	}
	return GlobalTerm{}, false
}

func (ix *Index) globalBM25ScoresLocked(q GlobalTerm, ws *globalScoreWorkspace, candidates *Bitmap, corpus *scoreCorpus) {
	scoreHit := func(id DocID, score float64) {
		if len(ws.scores) == 0 {
			ws.sparse[id] += score
			return
		}
		if ws.scores[id] == 0 {
			ws.touched = append(ws.touched, id)
		}
		ws.scores[id] += score
	}
	add := func(id DocID, score float64) {
		if candidates.Has(id) {
			scoreHit(id, score)
		}
	}
	candidateCount := candidates.Count()
	n := float64(ix.countLiveLocked(ix.live))
	if corpus != nil {
		n = corpus.n
	}
	fields := ix.globalTermFields(q)
	for _, word := range q.Words {
		for _, field := range fields {
			opt, ok := ix.cfg.Schema.Fields[field]
			if !ok {
				continue
			}
			if opt.Kind != FieldText && opt.Kind != FieldKeyword && opt.Kind != FieldBool {
				continue
			}
			fi := ix.fields[field]
			if fi == nil {
				continue
			}
			for _, term := range analyzedTermsForField(opt, word) {
				k1, bp := ix.bm25Params(field)
				boost := ix.fieldBoost(field)
				if q.Boost > 0 {
					boost *= q.Boost
				}
				extra, pos := fi.extraTF[term], fi.positions[term]
				avgdl := 1.0
				if docs := fi.exists.Count(); docs > 0 && fi.totalTokens > 0 {
					avgdl = float64(fi.totalTokens) / float64(docs)
				}
				idfFor := func(t string, df float64) float64 {
					if corpus != nil {
						df = float64(corpus.df[scoreTerm{field, t}])
					}
					return math.Log(1 + (n-df+0.5)/(df+0.5))
				}
				if corpus != nil {
					if c := corpus.lengths[field]; c.docs > 0 && c.tokens > 0 {
						avgdl = float64(c.tokens) / float64(c.docs)
					}
				}
				if did := fi.termOne[term]; did != 0 {
					idf := idfFor(term, 1)
					add(did, boost*idf*tfNormWith(fi, extra, pos, did, avgdl, k1, bp))
				}
				if b := fi.terms[term]; b != nil {
					idf := idfFor(term, float64(ix.countLiveLocked(b)))
					if candidateCount < b.Count()/4 {
						candidates.Each(func(id DocID) bool {
							if b.Has(id) {
								scoreHit(id, boost*idf*tfNormWith(fi, extra, pos, id, avgdl, k1, bp))
							}
							return true
						})
					} else {
						b.Each(func(id DocID) bool {
							if candidates.Has(id) {
								scoreHit(id, boost*idf*tfNormWith(fi, extra, pos, id, avgdl, k1, bp))
							}
							return true
						})
					}
				}
				if did, exists := fi.unique[term]; exists {
					add(did, boost*idfFor(term, 1)*tfNormWith(fi, extra, pos, did, avgdl, k1, bp))
				}
				if q.Fuzzy && opt.Fuzzy && term != "" {
					fi.eachFuzzy(term, 1, 128, func(candidate string) {
						if candidate == term {
							return
						}
						if did := fi.unique[candidate]; did != 0 {
							add(did, .8*idfFor(candidate, 1))
						}
						if did := fi.termOne[candidate]; did != 0 {
							idf := idfFor(candidate, 1)
							add(did, .8*boost*idf*tfNormWith(fi, fi.extraTF[candidate], fi.positions[candidate], did, avgdl, k1, bp))
						}
						if posting := fi.terms[candidate]; posting != nil {
							idf := idfFor(candidate, float64(ix.countLiveLocked(posting)))
							posting.Each(func(id DocID) bool {
								add(id, .8*boost*idf*tfNormWith(fi, fi.extraTF[candidate], fi.positions[candidate], id, avgdl, k1, bp))
								return true
							})
						}
					})
				}
			}
		}
	}
}

func (ix *Index) bm25TFNormLocked(fi *fieldIndex, term string, id DocID, avgdl float64) float64 {
	return tfNormWith(fi, fi.extraTF[term], fi.positions[term], id, avgdl, 1.2, 0.75)
}

func tfNormWith(fi *fieldIndex, extra map[DocID]uint16, pos map[DocID][]uint32, id DocID, avgdl, k1, b float64) float64 {
	tf, dl := 1.0, 1.0
	if extra != nil && extra[id] > 1 {
		tf = float64(extra[id])
	} else if pos != nil {
		if positions := pos[id]; len(positions) > 0 {
			tf = float64(len(positions))
		}
	}
	if int(id) < len(fi.docLengths) && fi.docLengths[id] > 0 {
		dl = float64(fi.docLengths[id])
	}
	return tf * (k1 + 1) / (tf + k1*(1-b+b*dl/avgdl))
}

func (ix *Index) recordTextStatsLocked(fi *fieldIndex, id DocID, tokens []string) {
	if int(id) >= len(fi.docLengths) {
		if int(id) == len(fi.docLengths) {
			fi.docLengths = append(fi.docLengths, 0)
		} else {
			fi.docLengths = append(fi.docLengths, make([]uint32, int(id)-len(fi.docLengths)+1)...)
		}
	}
	fi.docLengths[id] += uint32(len(tokens))
	fi.totalTokens += uint64(len(tokens))
	if len(tokens) <= 32 {
		for i, term := range tokens {
			count := uint16(1)
			for j := 0; j < i; j++ {
				if tokens[j] == term {
					count++
				}
			}
			if count <= 1 {
				continue
			}
			byDoc := fi.extraTF[term]
			if byDoc == nil {
				byDoc = map[DocID]uint16{}
				fi.extraTF[term] = byDoc
			}
			byDoc[id] = count
		}
		return
	}
	if ix.textTermCounts == nil {
		ix.textTermCounts = make(map[string]uint32, len(tokens))
	}
	for _, term := range tokens {
		ix.textTermCounts[term]++
	}
	for term, count := range ix.textTermCounts {
		if count <= 1 {
			continue
		}
		byDoc := fi.extraTF[term]
		if byDoc == nil {
			byDoc = map[DocID]uint16{}
			fi.extraTF[term] = byDoc
		}
		const maxTF = uint32(^uint16(0))
		if count > maxTF {
			count = maxTF
		}
		byDoc[id] = uint16(count)
	}
	if len(ix.textTermCounts) > 4096 {
		ix.textTermCounts = nil
	} else {
		clear(ix.textTermCounts)
	}
}

func (ix *Index) numericValueLocked(field string, id DocID) (float64, bool) {
	ex := ix.numericExists[field]
	vals := ix.numericDense[field]
	if ex == nil || !ex.Has(id) || int(id) >= len(vals) {
		return 0, false
	}
	return vals[id], true
}

// sortCompareLocked compares two docs by sort fields; scores may be nil
// unless a _score field is present. Missing placement is independent of Desc.
func (ix *Index) sortCompareLocked(a, b DocID, fields []SortField, scores map[DocID]float64) int {
	for _, sf := range fields {
		if sf.Field == "_score" {
			av, bv := scores[a], scores[b]
			if av == bv {
				continue
			}
			if sf.Desc {
				if av > bv {
					return -1
				}
				return 1
			}
			if av < bv {
				return -1
			}
			return 1
		}
		opt := ix.cfg.Schema.Fields[sf.Field]
		if opt.Kind == FieldGeo {
			pa, aok := ix.geoPointLocked(sf.Field, a)
			pb, bok := ix.geoPointLocked(sf.Field, b)
			if !aok || !bok {
				if aok == bok {
					continue
				}
				if missingLess(aok, sf.Missing) {
					return -1
				}
				return 1
			}
			da := haversineKm(sf.Lat, sf.Lon, pa.lat, pa.lon)
			db := haversineKm(sf.Lat, sf.Lon, pb.lat, pb.lon)
			if da == db {
				continue
			}
			if sf.Desc {
				if da > db {
					return -1
				}
				return 1
			}
			if da < db {
				return -1
			}
			return 1
		}
		if opt.Kind == FieldInt || opt.Kind == FieldFloat || opt.Kind == FieldTime {
			av, aok := ix.sortNumericValueLocked(sf, a)
			bv, bok := ix.sortNumericValueLocked(sf, b)
			if !aok || !bok {
				if aok == bok {
					continue
				}
				if missingLess(aok, sf.Missing) {
					return -1
				}
				return 1
			}
			if av == bv {
				continue
			}
			if sf.Desc {
				if av > bv {
					return -1
				}
				return 1
			}
			if av < bv {
				return -1
			}
			return 1
		}
		av, aok := ix.sortStringValueLocked(sf, a)
		bv, bok := ix.sortStringValueLocked(sf, b)
		if !aok || !bok {
			if aok == bok {
				continue
			}
			if missingLess(aok, sf.Missing) {
				return -1
			}
			return 1
		}
		if av == bv {
			continue
		}
		if sf.Desc {
			if av > bv {
				return -1
			}
			return 1
		}
		if av < bv {
			return -1
		}
		return 1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func (ix *Index) sortNumericValueLocked(sf SortField, id DocID) (float64, bool) {
	vals := ix.docNumericValuesLocked(sf.Field, id)
	if len(vals) == 0 {
		return 0, false
	}
	best := vals[0]
	for _, v := range vals[1:] {
		if sf.Mode == "max" {
			if v > best {
				best = v
			}
		} else if v < best {
			best = v
		}
	}
	return best, true
}

func (ix *Index) sortStringValueLocked(sf SortField, id DocID) (string, bool) {
	vals := ix.docStringValuesLocked(sf.Field, id)
	if len(vals) == 0 {
		return "", false
	}
	best := vals[0]
	for _, v := range vals[1:] {
		if sf.Mode == "max" {
			if v > best {
				best = v
			}
		} else if v < best {
			best = v
		}
	}
	return best, true
}

func (ix *Index) sortIDsLocked(ids []DocID, fields []SortField) {
	sort.SliceStable(ids, func(i, j int) bool {
		return ix.sortCompareLocked(ids[i], ids[j], fields, nil) < 0
	})
}

// sortTopKLocked returns the first keep ids in sort order using a bounded
// heap when keep << len(ids) instead of sorting every match.
func (ix *Index) sortTopKLocked(ids []DocID, fields []SortField, keep int, scores map[DocID]float64) []DocID {
	if keep <= 0 {
		return nil
	}
	if keep >= len(ids) {
		sort.SliceStable(ids, func(i, j int) bool {
			return ix.sortCompareLocked(ids[i], ids[j], fields, scores) < 0
		})
		return ids
	}
	// Max-heap by sort order: root is the worst retained id.
	heap := make([]DocID, 0, keep)
	worse := func(a, b DocID) bool { return ix.sortCompareLocked(a, b, fields, scores) > 0 }
	push := func(id DocID) {
		heap = append(heap, id)
		for c := len(heap) - 1; c > 0; {
			parent := (c - 1) / 2
			if !worse(heap[c], heap[parent]) {
				break
			}
			heap[c], heap[parent] = heap[parent], heap[c]
			c = parent
		}
	}
	replaceWorst := func(id DocID) {
		heap[0] = id
		for parent := 0; ; {
			left := parent*2 + 1
			if left >= len(heap) {
				return
			}
			worst := left
			if right := left + 1; right < len(heap) && worse(heap[right], heap[left]) {
				worst = right
			}
			if !worse(heap[worst], heap[parent]) {
				return
			}
			heap[parent], heap[worst] = heap[worst], heap[parent]
			parent = worst
		}
	}
	for _, id := range ids {
		if len(heap) < keep {
			push(id)
		} else if ix.sortCompareLocked(id, heap[0], fields, scores) < 0 {
			replaceWorst(id)
		}
	}
	sort.SliceStable(heap, func(i, j int) bool {
		return ix.sortCompareLocked(heap[i], heap[j], fields, scores) < 0
	})
	return heap
}

func (ix *Index) sortScoredLocked(all []scoredDoc, fields []SortField, rp *resolvedPlan) {
	scores := make(map[DocID]float64, len(all))
	for _, sd := range all {
		scores[sd.id] = sd.score
	}
	sort.SliceStable(all, func(i, j int) bool {
		return ix.sortCompareLocked(all[i].id, all[j].id, fields, scores) < 0
	})
}

func missingLess(present bool, policy string) bool {
	if policy == "first" {
		return !present
	}
	return present
}

func (ix *Index) facetsLocked(bm *Bitmap, names []string) map[string][]FacetBucket {
	return ix.facetsWithOptionsLocked(bm, names, nil)
}

func (ix *Index) Stats() Stats {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	s := Stats{Docs: int(ix.nextDocID - 1), DeletedDocs: ix.deleted.Count(), Fields: len(ix.fields), NumericCols: len(ix.numeric), StringCols: len(ix.strings)}
	s.LiveDocs = ix.countLiveLocked(ix.live)
	s.Closed = ix.closed
	s.ReadOnly = ix.mappedRelease != nil
	s.Segments = 1
	s.Shards = 1
	for name, v := range ix.vectors {
		liveVectors := 0
		for did := range v {
			if !ix.isDeletedOrExpiredLocked(did) {
				liveVectors++
			}
		}
		s.Vectors += liveVectors
		if ann := ix.anns[name]; ann != nil {
			n := ann.NodeCount()
			s.VectorNodes += n
			if n > liveVectors {
				s.VectorTombstones += n - liveVectors
			}
		}
	}
	seen := make(map[*fieldIndex]struct{}, len(ix.fields))
	for _, fi := range ix.fields {
		if _, ok := seen[fi]; ok {
			continue
		}
		seen[fi] = struct{}{}
		s.Terms += len(fi.terms) + len(fi.termOne) + len(fi.unique)
		s.Prefixes += len(fi.prefix) + len(fi.prefixOne)
		s.Suffixes += len(fi.suffix) + len(fi.suffixOne)
		s.Ngrams += len(fi.ngram) + len(fi.ngramOne)
	}
	if ix.cfg.WALPath != "" {
		if st, err := os.Stat(ix.cfg.WALPath); err == nil {
			s.WALBytes = st.Size()
		}
	}
	return s
}

func (ix *Index) Analyze(field, text string) []AnalyzeToken {
	ix.mu.RLock()
	opt := ix.cfg.Schema.Fields[field]
	ix.mu.RUnlock()
	toks := analyzeTokens(opt, text, false)
	out := make([]AnalyzeToken, 0, len(toks))
	for _, t := range toks {
		out = append(out, AnalyzeToken{Term: t.Term, Position: t.Position, Start: t.Start, End: t.End})
	}
	return out
}

func (ix *Index) indexDocLocked(id DocID, doc Document) {
	doc = flattenDoc(doc)
	for _, sf := range ix.fieldList {
		// The target field owns indexing for an explicit identical-text alias.
		// Indexing both names would double term frequency and document length.
		if sf.opt.IndexAlias != "" {
			continue
		}
		field, opt, fi := sf.name, sf.opt, sf.fi
		v, ok := doc[field]
		if !ok || v == nil {
			continue
		}

		// Geo fields store a point only.
		if opt.Kind == FieldGeo {
			if pt, ok := parseGeoValue(v); ok {
				fi.exists.AddUnsafe(id)
				ix.setGeoLocked(field, id, pt)
				if sf.stringsCol != nil {
					ix.setStringColumnLocked(field, id, valueString(v))
				}
			}
			continue
		}

		// Numeric/time fields are stored in columnar form directly. Exists
		// is marked only for present, valid, finite values.
		if opt.Kind == FieldInt || opt.Kind == FieldFloat || opt.Kind == FieldTime {
			nums := ix.numScratch[:0]
			for _, e := range ix.sliceValuesInto(v) {
				if str, isStr := e.(string); isStr && str == "" {
					continue
				}
				n, ok := toFloatScalar(e)
				if opt.Kind == FieldTime && opt.TimeFormat != "" {
					if raw, isString := e.(string); isString {
						parsed, err := parseTemporalValue(raw, opt.TimeFormat)
						n, ok = float64(parsed), err == nil
					}
				}
				if ok && !math.IsNaN(n) && !math.IsInf(n, 0) {
					nums = append(nums, n)
				}
			}
			ix.numScratch = nums
			if len(nums) > 0 {
				fi.exists.AddUnsafe(id)
				ix.setNumericLocked(field, id, nums[0])
				if len(nums) > 1 {
					if ix.multiNums == nil {
						ix.multiNums = map[string]map[DocID][]float64{}
					}
					if ix.multiNums[field] == nil {
						ix.multiNums[field] = map[DocID][]float64{}
					}
					ix.multiNums[field][id] = append([]float64(nil), nums...)
				}
				if opt.Kind == FieldTime && sf.stringsCol != nil {
					if raw, ok := v.(string); ok && raw != "" {
						if opt.TimeFormat != "" {
							if parsed, err := parseTemporalValue(raw, opt.TimeFormat); err == nil {
								raw = formatTemporalValue(parsed, opt.TimeFormat)
							}
						}
						ix.setStringColumnLocked(field, id, raw)
					}
				}
			}
			if opt.TTLField {
				if ts := toUnix(v); ts > 0 {
					ix.expires[id] = ts
				}
			}
			continue
		}

		// Vector fields are stored as vectors only. Do not stringify the slice.
		if opt.Kind == FieldVector || opt.Dim > 0 {
			if vec, ok := toVector(v); ok && len(vec) > 0 {
				fi.exists.AddUnsafe(id)
				ix.addVectorLocked(field, id, vec)
			}
			continue
		}

		ix.valScratch = valuesInto(v, ix.valScratch)
		ix.valScratch2 = append(ix.valScratch2[:0], ix.valScratch...)
		vals := ix.valScratch2
		nonEmpty := vals[:0]
		for _, raw := range vals {
			if strings.TrimSpace(raw) != "" {
				nonEmpty = append(nonEmpty, raw)
			}
		}
		vals = nonEmpty
		if len(vals) == 0 {
			continue
		}
		fi.exists.AddUnsafe(id)
		if len(vals) > 1 {
			if ix.multiStrings == nil {
				ix.multiStrings = map[string]map[DocID][]string{}
			}
			if ix.multiStrings[field] == nil {
				ix.multiStrings[field] = map[DocID][]string{}
			}
			ix.multiStrings[field][id] = append([]string(nil), vals...)
		}
		posBase := 0
		for vi, raw := range vals {
			val := normalizeStringByKind(sf.special, raw, opt.Lowercase)
			if val == "" {
				continue
			}
			if vi == 0 {
				if sf.stringsCol != nil {
					ix.setStringColumnLocked(sf.name, id, raw)
				}
				// CIDR support is data-driven: any keyword value that is an
				// IPv4 address is indexed for CIDR queries. No field-name magic.
				if ip, ok := parseIPv4(val); ok {
					if ix.ip4[field] == nil {
						ix.ip4[field] = make(map[DocID]uint32, ix.cfg.InitialCapacity)
					}
					ix.ip4[field][id] = ip
					ix.ip4Dirty[field] = true
				}
				if sf.special == specialDomain {
					ix.scratch = suffixes(val, ix.scratch)
					for _, sfx := range ix.scratch {
						addPosting(fi.suffix, fi.suffixOne, sfx, id, fi.capHint)
					}
				}
			}
			if opt.StoredOnly {
				continue
			}
			if opt.Lookup || opt.Kind == FieldKeyword || opt.Kind == FieldBool {
				if opt.Unique {
					fi.putUnique(val, id, sf.opt.Fuzzy)
				} else if opt.Kind == FieldKeyword || opt.Kind == FieldBool {
					addTerm(fi, val, id, opt.Fuzzy)
				}
			}
			if opt.Kind == FieldText || opt.Indexed && opt.Kind != FieldKeyword {
				toks := analyzeTokens(opt, val, false)
				terms := make([]string, len(toks))
				seen := map[string]bool{}
				for i, t := range toks {
					terms[i] = t.Term
					if opt.Phrase && t.Position != toks[0].Position+i {
						// Gaps and same-position synonyms require positional matching.
						fi.phrases, fi.phraseOne = nil, nil
					}
					addTerm(fi, t.Term, id, opt.Fuzzy)
					if opt.Phrase {
						addPos(fi, t.Term, id, uint32(posBase+t.Position))
					}
					if !sf.noDerived && !seen[t.Term] {
						seen[t.Term] = true
						ix.indexDerivedLocked(fi, opt, t.Term, id)
					}
				}
				ix.recordTextStatsLocked(fi, id, terms)
				if opt.Phrase {
					addPhrases(fi, terms, id)
				}
				if len(toks) > 0 {
					// Position gap between values: phrases never match
					// across array elements.
					posBase += toks[len(toks)-1].Position + 100
				}
			} else if !sf.noDerived {
				ix.indexDerivedLocked(fi, opt, val, id)
			}
		}
		if opt.TTLField {
			if ts := toUnix(doc[field]); ts > 0 {
				ix.expires[id] = ts
			}
		}
	}
	// Compound keys and generic/tuple composites are updated on the Upsert
	// path, not only from source ingestion.
	for key, fields := range ix.compounds {
		if val, ok := ix.compoundValueForDoc(fields, doc); ok {
			addTerm(ix.compoundIndexes[key], val, id, false)
		}
	}
	ix.updateGenericCompositesFromDoc(id, doc)
	ix.updateTupleCompositeFromDoc(id, doc)
}

func (ix *Index) indexDerivedLocked(fi *fieldIndex, opt FieldOptions, val string, id DocID) {
	if opt.Prefix {
		ix.scratch = prefixesBounded(val, opt.MinPrefix, opt.MaxPrefix, ix.scratch)
		for _, p := range ix.scratch {
			addPosting(fi.prefix, fi.prefixOne, p, id, fi.capHint)
		}
	}
	if opt.Suffix {
		ix.scratch = suffixes(val, ix.scratch)
		for _, s := range ix.scratch {
			addPosting(fi.suffix, fi.suffixOne, s, id, fi.capHint)
		}
	}
	if opt.Ngram {
		ix.scratch = grams(val, opt.MinGram, opt.MaxGram, ix.scratch)
		for _, g := range ix.scratch {
			addPosting(fi.ngram, fi.ngramOne, g, id, fi.capHint)
		}
	}
}

func postingCount(m map[string]*Bitmap, one map[string]DocID, term string) int {
	if did := one[term]; did != 0 {
		return 1
	}
	if b := m[term]; b != nil {
		return b.Count()
	}
	return 0
}

func postingBitmap(m map[string]*Bitmap, one map[string]DocID, term string, max DocID) *Bitmap {
	if did := one[term]; did != 0 {
		b := NewBitmap()
		b.Add(did)
		return b
	}
	if b := m[term]; b != nil {
		return b
	}
	return nil
}

func postingClone(m map[string]*Bitmap, one map[string]DocID, term string, max DocID) *Bitmap {
	if did := one[term]; did != 0 {
		b := NewBitmap()
		b.Add(did)
		return b
	}
	if b := m[term]; b != nil {
		return b.Clone()
	}
	return NewBitmap()
}

func (fi *fieldIndex) clearPatterns() {
	if len(fi.patternCache) > 0 {
		fi.patternCacheMu.Lock()
		fi.patternCache = nil
		fi.patternCacheOrder = nil
		fi.patternCacheBytes = 0
		fi.patternCacheMu.Unlock()
	}
}

func addTerm(fi *fieldIndex, term string, id DocID, fuzzy bool) {
	if term == "" {
		return
	}
	fi.gen++
	fi.clearPatterns()
	if b := fi.terms[term]; b != nil {
		b.Add(id)
		return
	}
	if fi.termOne[term] != 0 {
		addPosting(fi.terms, fi.termOne, term, id, fi.capHint)
		return
	}
	fi.termKeysDirty = true
	if fuzzy {
		fi.addFuzzyTerm(term)
	}
	fi.termOne[term] = id
}

func addPosting(m map[string]*Bitmap, one map[string]DocID, term string, id DocID, _ DocID) {
	if term == "" {
		return
	}
	if b := m[term]; b != nil {
		b.Add(id)
		return
	}
	if prev := one[term]; prev != 0 {
		if prev == id {
			return
		}
		// Do not pre-size every promoted posting to the whole index capacity.
		// High-cardinality sparse terms dominate catalog style indexes; a
		// dense cap-sized bitmap per repeated term can consume many GB. Let the
		// bitmap grow only as far as the actual document ids it receives.
		b := NewBitmap()
		b.Add(prev)
		b.Add(id)
		m[term] = b
		delete(one, term)
		return
	}
	one[term] = id
}

func addPhrases(fi *fieldIndex, toks []string, id DocID) {
	if fi.phrases == nil {
		return
	}
	// The n-gram accelerator is only worth its memory/indexing cost on
	// short fields (titles, names). Long fields use positional phrase
	// validation, which is correct without ~3 postings per token.
	if len(toks) > 16 {
		// An incomplete phrase dictionary would hide matches in long values.
		fi.phrases, fi.phraseOne = nil, nil
		return
	}
	// Index short exact phrases because they dominate search-as-you-type and common phrase queries.
	// Longer/sloppy phrases still use positional validation.
	// Build overlapping keys incrementally. Existing postings can be
	// looked up directly from the byte buffer without a string allocation.
	var buf [128]byte
	for i := 0; i+1 < len(toks); i++ {
		key := append(buf[:0], toks[i]...)
		for j := i + 1; j < len(toks) && j < i+4; j++ {
			key = append(key, 0x1f)
			key = append(key, toks[j]...)
			if b := fi.phrases[string(key)]; b != nil {
				b.AddUnsafe(id)
			} else {
				addPosting(fi.phrases, fi.phraseOne, string(key), id, fi.capHint)
			}
		}
	}
}
func (ix *Index) liveBitmapLocked() *Bitmap {
	return ix.live.Clone()
}
func (ix *Index) isDeletedOrExpiredLocked(id DocID) bool {
	if ix.deleted.Has(id) {
		return true
	}
	if ix.hasTTL {
		if exp, ok := ix.expires[id]; ok && exp > 0 && ix.clock.Unix() > exp {
			return true
		}
	}
	return false
}
func (ix *Index) termBitmap(field, value string) *Bitmap {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	opt := ix.cfg.Schema.Fields[field]
	fi := ix.fields[field]
	if fi == nil {
		return NewBitmap()
	}
	val := normalizeStringByKind(specialFromNormalize(opt.Normalize), value, opt.Lowercase)
	if did, ok := fi.unique[val]; ok && !ix.deleted.Has(did) {
		r := NewBitmap()
		r.Add(did)
		return r
	}
	if did := fi.termOne[val]; did != 0 && !ix.deleted.Has(did) {
		r := NewBitmap()
		r.Add(did)
		return r
	}
	if b := fi.terms[val]; b != nil {
		return b.Clone()
	}
	return NewBitmap()
}
func (ix *Index) prefixBitmap(field, value string) *Bitmap {
	return ix.prefixBitmapWithin(field, value, nil)
}

// prefixBitmapWithin intersects a prefix result with an optional selective
// bitmap, using cached full-prefix postings for text fields when available.
func (ix *Index) prefixBitmapWithin(field, value string, candidates *Bitmap) *Bitmap {
	ix.mu.RLock()
	opt := ix.cfg.Schema.Fields[field]
	fi := ix.fields[field]
	if fi == nil {
		ix.mu.RUnlock()
		return NewBitmap()
	}
	val := foldString(normalize(value, opt.Lowercase), opt.Lowercase)
	if ix.isTextField(field) {
		if toks := analyzeQueryTokens(opt, value); len(toks) > 0 {
			val = toks[len(toks)-1].Term
		}
	}
	if did := fi.prefixOne[val]; did != 0 && !ix.deleted.Has(did) {
		r := NewBitmap()
		if candidates == nil || candidates.Has(did) {
			r.Add(did)
		}
		ix.mu.RUnlock()
		return r
	}
	if b := fi.prefix[val]; b != nil {
		if candidates != nil {
			b = candidates.Clone().AndInPlace(b)
		} else {
			b = b.Clone()
		}
		ix.mu.RUnlock()
		return b
	}
	ix.mu.RUnlock()
	if val == "" {
		return NewBitmap()
	}
	// No derived prefix postings (or prefix shorter than MinPrefix):
	// dictionary range scan instead of silently returning empty.
	matched := ix.textTermPatternBitmap(field, val, strings.HasPrefix, true)
	if candidates != nil {
		matched = candidates.Clone().AndInPlace(matched)
	}
	return matched
}
func (ix *Index) suffixBitmap(field, value string) *Bitmap {
	ix.mu.RLock()
	opt := ix.cfg.Schema.Fields[field]
	fi := ix.fields[field]
	if fi == nil {
		ix.mu.RUnlock()
		return NewBitmap()
	}
	val := foldString(normalize(value, opt.Lowercase), opt.Lowercase)
	if did := fi.suffixOne[val]; did != 0 && !ix.deleted.Has(did) {
		r := NewBitmap()
		r.Add(did)
		ix.mu.RUnlock()
		return r
	}
	if b := fi.suffix[val]; b != nil {
		b = b.Clone()
		ix.mu.RUnlock()
		return b
	}
	ix.mu.RUnlock()
	if val == "" {
		return NewBitmap()
	}
	return ix.textTermPatternBitmap(field, val, strings.HasSuffix, false)
}
func (ix *Index) ngramBitmap(field, value string) *Bitmap {
	ix.mu.RLock()
	opt := ix.cfg.Schema.Fields[field]
	fi := ix.fields[field]
	if fi == nil {
		ix.mu.RUnlock()
		return NewBitmap()
	}
	value = foldString(normalize(value, opt.Lowercase), opt.Lowercase)
	if value == "" {
		ix.mu.RUnlock()
		return NewBitmap()
	}
	if !opt.Ngram {
		ix.mu.RUnlock()
		// Dictionary substring scan: exact by construction.
		return ix.containsBitmap(field, value)
	}
	minGram := opt.MinGram
	if minGram <= 0 {
		minGram = 2
	}
	if len([]rune(value)) < minGram {
		ix.mu.RUnlock()
		return ix.containsBitmap(field, value)
	}
	gs := grams(value, opt.MinGram, opt.MaxGram, nil)
	var r *Bitmap
	for _, g := range gs {
		var b *Bitmap
		if did := fi.ngramOne[g]; did != 0 && !ix.deleted.Has(did) {
			b = NewBitmap()
			b.Add(did)
		} else if bb := fi.ngram[g]; bb != nil {
			b = bb
		} else {
			ix.mu.RUnlock()
			return NewBitmap()
		}
		if r == nil {
			r = b.Clone()
		} else {
			r = r.AndInPlace(b)
		}
	}
	ix.mu.RUnlock()
	if r == nil {
		return NewBitmap()
	}
	// N-gram intersection can false-positive; verify the substring.
	if len([]rune(value)) > minGram {
		r = ix.verifyContains(field, value, r)
	}
	return r
}

// containsBitmap caches matching postings, never pages. Ingestion invalidates
// the field's bounded pattern cache. Callers own the returned bitmap.
func (ix *Index) containsBitmap(field, value string) *Bitmap {
	var out *Bitmap
	key := "contains:" + value
	ix.withTermKeys(field, func(fi *fieldIndex, keys []string) {
		if out = fi.cachedPattern(key); out != nil {
			return
		}
		out = NewBitmap()
		for _, term := range keys {
			if strings.Contains(term, value) {
				out = ix.addTermPostingsLocked(fi, term, out)
			}
		}
		if len(key) <= 256 {
			fi.storePattern(key, out)
		}
	})
	if out == nil {
		return NewBitmap()
	}
	return out
}

// textTermPatternBitmap implements prefix, infix, and suffix patterns for text
// fields that do not materialize derived postings. The sorted token dictionary
// is built lazily once per generation; prefix patterns use a binary range, and
// infix/suffix patterns scan only the dictionary strings, never all documents.
func (ix *Index) textTermPatternBitmap(field, value string, match func(string, string) bool, prefixRange bool) *Bitmap {
	ix.mu.RLock()
	fi := ix.fields[field]
	if fi == nil {
		ix.mu.RUnlock()
		return NewBitmap()
	}
	cacheKey := ""
	if prefixRange {
		cacheKey = "prefix:" + value
		if cached := fi.cachedPattern(cacheKey); cached != nil {
			ix.mu.RUnlock()
			return cached
		}
		ix.mu.RUnlock()
		fi.patternBuildMu.Lock()
		defer fi.patternBuildMu.Unlock()
		ix.mu.RLock()
		fi = ix.fields[field]
		if fi == nil {
			ix.mu.RUnlock()
			return NewBitmap()
		}
		if cached := fi.cachedPattern(cacheKey); cached != nil {
			ix.mu.RUnlock()
			return cached
		}
	}
	if fi.termKeys == nil || fi.termKeysDirty {
		ix.mu.RUnlock()
		ix.mu.Lock()
		fi = ix.fields[field]
		if fi != nil {
			ix.ensureTermKeysLocked(fi)
		}
		ix.mu.Unlock()
		ix.mu.RLock()
		fi = ix.fields[field]
	}
	matched := NewBitmap()
	if fi != nil {
		start := 0
		if prefixRange {
			start = sort.SearchStrings(fi.termKeys, value)
		}
		for i := start; i < len(fi.termKeys); i++ {
			term := fi.termKeys[i]
			if prefixRange && !strings.HasPrefix(term, value) {
				break
			}
			if !match(term, value) {
				continue
			}
			matched = ix.addTermPostingsLocked(fi, term, matched)
		}
	}
	if fi != nil && cacheKey != "" && len(cacheKey) <= 256 {
		fi.storePattern(cacheKey, matched)
	}
	ix.mu.RUnlock()
	return matched
}

func (fi *fieldIndex) cachedPattern(key string) *Bitmap {
	fi.patternCacheMu.Lock()
	b := fi.patternCache[key]
	fi.patternCacheMu.Unlock()
	if b != nil {
		return b.Clone()
	}
	return nil
}

func patternBytes(b *Bitmap) int {
	return 8 * (len(b.words) + len(b.sparse))
}

func (fi *fieldIndex) storePattern(key string, bitmap *Bitmap) {
	const maxCachedPatterns = 8
	const maxPatternCacheBytes = 1 << 20
	// Cached postings are immutable. Choose their representation using
	// the actual last ID, without the growth margin of mutable postings.
	cacheSize := patternBytes(bitmap)
	if n := len(bitmap.sparse); n > 0 {
		cacheSize = min(cacheSize, 8*(int(bitmap.sparse[n-1]>>6)+1))
	}
	if cacheSize > maxPatternCacheBytes {
		return
	}
	var clone *Bitmap
	if cacheSize < patternBytes(bitmap) {
		clone = &Bitmap{words: make([]uint64, cacheSize/8)}
		for _, id := range bitmap.sparse {
			clone.AddUnsafe(id)
		}
	} else {
		clone = bitmap.Clone()
	}
	fi.patternCacheMu.Lock()
	if old := fi.patternCache[key]; old != nil {
		fi.patternCacheBytes -= patternBytes(old)
		delete(fi.patternCache, key)
		for i, existing := range fi.patternCacheOrder {
			if existing == key {
				fi.patternCacheOrder = append(fi.patternCacheOrder[:i], fi.patternCacheOrder[i+1:]...)
				break
			}
		}
	}
	if fi.patternCache == nil {
		fi.patternCache = make(map[string]*Bitmap, maxCachedPatterns)
	}
	for len(fi.patternCacheOrder) >= maxCachedPatterns || fi.patternCacheBytes+cacheSize > maxPatternCacheBytes {
		oldest := fi.patternCacheOrder[0]
		oldBitmap := fi.patternCache[oldest]
		delete(fi.patternCache, oldest)
		if oldBitmap != nil {
			fi.patternCacheBytes -= patternBytes(oldBitmap)
		}
		fi.patternCacheOrder = fi.patternCacheOrder[1:]
	}
	fi.patternCache[key] = clone
	fi.patternCacheOrder = append(fi.patternCacheOrder, key)
	fi.patternCacheBytes += cacheSize
	fi.patternCacheMu.Unlock()
}
func (ix *Index) existsBitmap(field string) *Bitmap {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	fi := ix.fields[field]
	if fi == nil {
		return NewBitmap()
	}
	return fi.exists.Clone()
}

// withSortedNumericRead runs fn with a stable, sorted-by-value snapshot of a
// numeric column. It takes only the read lock when the per-field cache is
// already fresh (the common case once an index is warm), and upgrades to the
// write lock only to rebuild a dirty cache. This keeps concurrent range
// queries from serializing against the whole index merely to consult a cache
// that almost never needs rebuilding between queries.
func (ix *Index) withSortedNumericRead(field string, fn func(pairs []numPair)) bool {
	ix.mu.RLock()
	if ix.numericExists[field] == nil {
		ix.mu.RUnlock()
		return false
	}
	if !ix.numDirty[field] && ix.numSorted[field] != nil {
		fn(ix.numSorted[field])
		ix.mu.RUnlock()
		return true
	}
	ix.mu.RUnlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.numericExists[field] == nil {
		return false
	}
	fn(ix.sortedNumericLocked(field))
	return true
}

func (ix *Index) rangeBitmap(field string, gte, gt, lte, lt any) *Bitmap {
	min, hasMin, minInc := boundFloat(gte, gt, true)
	max, hasMax, maxInc := boundFloat(lte, lt, false)
	var r *Bitmap
	ix.withSortedNumericRead(field, func(pairs []numPair) {
		lo, hi := 0, len(pairs)
		if hasMin {
			lo = sort.Search(len(pairs), func(i int) bool {
				if minInc {
					return pairs[i].v >= min
				}
				return pairs[i].v > min
			})
		}
		if hasMax {
			hi = sort.Search(len(pairs), func(i int) bool {
				if maxInc {
					return pairs[i].v > max
				}
				return pairs[i].v >= max
			})
		}
		if hi < lo {
			hi = lo
		}
		r = NewBitmapCap(ix.nextDocID)
		for _, p := range pairs[lo:hi] {
			if !ix.deleted.Has(p.id) {
				r.Add(p.id)
			}
		}
	})
	if r == nil {
		r = NewBitmap()
	}
	return r
}

// rangeBitmapWithin applies a numeric range only to an already narrowed
// candidate set. This avoids building a global sorted range bitmap for common
// compound lookups that first constrain text or exact fields.
func (ix *Index) rangeBitmapWithin(field string, gte, gt, lte, lt any, candidates *Bitmap) *Bitmap {
	r := NewBitmap()
	if candidates == nil {
		return r
	}
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	values := ix.numericDense[field]
	exists := ix.numericExists[field]
	if exists == nil {
		return r
	}
	min, hasMin, minInc := boundFloat(gte, gt, true)
	max, hasMax, maxInc := boundFloat(lte, lt, false)
	candidates.Each(func(id DocID) bool {
		if ix.deleted.Has(id) || !exists.Has(id) || int(id) >= len(values) {
			return true
		}
		v := values[id]
		if hasMin && (v < min || (!minInc && v == min)) {
			return true
		}
		if hasMax && (v > max || (!maxInc && v == max)) {
			return true
		}
		r.Add(id)
		return true
	})
	return r
}

// withSortedIPv4Read mirrors withSortedNumericRead for the IPv4 CIDR fast
// path: a read lock suffices whenever the sorted cache is already fresh.
func (ix *Index) withSortedIPv4Read(field string, fn func(pairs []ipPair)) {
	ix.mu.RLock()
	if !ix.ip4Dirty[field] && ix.ip4Sorted[field] != nil {
		fn(ix.ip4Sorted[field])
		ix.mu.RUnlock()
		return
	}
	ix.mu.RUnlock()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	fn(ix.sortedIPv4Locked(field))
}

func (ix *Index) sortedIPv4Locked(field string) []ipPair {
	if !ix.ip4Dirty[field] && ix.ip4Sorted[field] != nil {
		return ix.ip4Sorted[field]
	}
	vals := ix.ip4[field]
	pairs := ix.ip4Sorted[field]
	if cap(pairs) < len(vals) {
		pairs = make([]ipPair, 0, len(vals))
	} else {
		pairs = pairs[:0]
	}
	for id, v := range vals {
		pairs = append(pairs, ipPair{id: id, v: v})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].v == pairs[j].v {
			return pairs[i].id < pairs[j].id
		}
		return pairs[i].v < pairs[j].v
	})
	ix.ip4Sorted[field] = pairs
	ix.ip4Dirty[field] = false
	return pairs
}

func (ix *Index) sortedNumericLocked(field string) []numPair {
	if !ix.numDirty[field] && ix.numSorted[field] != nil {
		return ix.numSorted[field]
	}
	ex := ix.numericExists[field]
	vals := ix.numericDense[field]
	count := 0
	if ex != nil {
		count = ex.Count()
	}
	pairs := ix.numSorted[field]
	if cap(pairs) < count {
		pairs = make([]numPair, 0, count)
	} else {
		pairs = pairs[:0]
	}
	if ex != nil {
		ex.Each(func(id DocID) bool {
			if int(id) < len(vals) {
				pairs = append(pairs, numPair{id: id, v: vals[id]})
			}
			return true
		})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].v == pairs[j].v {
			return pairs[i].id < pairs[j].id
		}
		return pairs[i].v < pairs[j].v
	})
	ix.numSorted[field] = pairs
	ix.numDirty[field] = false
	return pairs
}
func boundFloat(inclusive, exclusive any, _ bool) (float64, bool, bool) {
	if exclusive != nil {
		if f, ok := toFloatScalar(exclusive); ok {
			return f, true, false
		}
	}
	if inclusive != nil {
		if f, ok := toFloatScalar(inclusive); ok {
			return f, true, true
		}
	}
	return 0, false, true
}
func (ix *Index) fuzzyBitmap(field, value string, dist, limit int) *Bitmap {
	return ix.fuzzyBitmapOpts(field, value, fuzzyOptions{dist: dist, limit: limit, transpositions: true})
}

func (ix *Index) fuzzyBitmapOpts(field, value string, opts fuzzyOptions) *Bitmap {
	opt := ix.cfg.Schema.Fields[field]
	v := foldString(normalize(value, opt.Lowercase), opt.Lowercase)
	if ix.isTextField(field) {
		if toks := analyzeQueryTokens(opt, value); len(toks) > 0 {
			v = toks[0].Term
		}
	}
	if v == "" {
		return NewBitmap()
	}
	r := NewBitmap()
	ix.mu.RLock()
	fi := ix.fields[field]
	if fi == nil {
		ix.mu.RUnlock()
		return r
	}
	hasFuzzyIndex := len(fi.fuzzyTerms) > 0
	if hasFuzzyIndex {
		fi.eachFuzzyOpts(v, opts, func(term string, _ int) {
			r = ix.addTermPostingsLocked(fi, term, r)
		})
	}
	ix.mu.RUnlock()
	if !hasFuzzyIndex {
		// No fuzzy term index configured: dictionary scan fallback.
		d := opts.effectiveDist(v)
		limit := opts.limit
		if limit <= 0 {
			limit = 256
		}
		terms := ix.dictTermsMatching(field, func(t string) bool {
			return fuzzyTermMatch(t, v, opts, d)
		}, limit)
		ix.mu.RLock()
		fi = ix.fields[field]
		if fi != nil {
			for _, term := range terms {
				r = ix.addTermPostingsLocked(fi, term, r)
			}
		}
		ix.mu.RUnlock()
	}
	return r
}

func normalizeStringByKind(kind specialNormalizer, raw string, lower bool) string {
	s := normalize(raw, lower)
	switch kind {
	case specialEmail:
		return normalizeEmail(s)
	case specialPhone:
		return normalizePhone(s)
	case specialDomain:
		return normalizeDomain(s)
	case specialURL:
		return normalizeURL(s)
	default:
		return s
	}
}

// normalizeSpecialString is retained for callers that only have a field
// name; it applies no name-based magic, only trim/lowercase/folding.
// Explicit normalizers are applied via normalizeStringByKind with
// FieldOptions.Normalize.
func normalizeSpecialString(field, s string, lower bool) string {
	return foldString(normalize(s, lower), lower)
}

func toVector(v any) ([]float64, bool) {
	switch x := v.(type) {
	case []float64:
		out := append([]float64(nil), x...)
		return out, true
	case []float32:
		out := make([]float64, len(x))
		for i, n := range x {
			out[i] = float64(n)
		}
		return out, true
	case []any:
		out := make([]float64, 0, len(x))
		for _, e := range x {
			f, ok := toFloatScalar(e)
			if !ok {
				return nil, false
			}
			out = append(out, f)
		}
		return out, true
	case []int:
		out := make([]float64, len(x))
		for i, n := range x {
			out[i] = float64(n)
		}
		return out, true
	}
	return nil, false
}

func valuesInto(v any, dst []string) []string {
	dst = dst[:0]
	return appendValues(dst, v)
}

func appendValues(dst []string, v any) []string {
	switch x := v.(type) {
	case string:
		return append(dst, x)
	case []string:
		return append(dst, x...)
	case []any:
		for _, e := range x {
			dst = appendValues(dst, e)
		}
		return dst
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			dst = appendValues(dst, x[k])
		}
		return dst
	case Document:
		return appendValues(dst, map[string]any(x))
	case int:
		return append(dst, strconv.Itoa(x))
	case int64:
		return append(dst, strconv.FormatInt(x, 10))
	case float64:
		return append(dst, strconv.FormatFloat(x, 'f', -1, 64))
	case bool:
		return append(dst, strconv.FormatBool(x))
	case time.Time:
		return append(dst, x.Format(time.RFC3339))
	case nil:
		return dst
	default:
		return append(dst, fmt.Sprint(v))
	}
}

func toUnix(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case json.Number:
		i, _ := x.Int64()
		return i
	case string:
		if i, err := strconv.ParseInt(x, 10, 64); err == nil {
			return i
		}
		if t, err := time.Parse(time.RFC3339, x); err == nil {
			return t.Unix()
		}
	}
	return 0
}
func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case []any:
		if len(x) == 0 {
			return 0, false
		}
		return toFloatScalar(x[0])
	case []string:
		if len(x) == 0 {
			return 0, false
		}
		return toFloatScalar(x[0])
	default:
		return toFloatScalar(v)
	}
}
func toFloatScalar(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case time.Time:
		return float64(x.Unix()), true
	case string:
		if f, err := strconv.ParseFloat(x, 64); err == nil {
			return f, true
		}
		if t, err := time.Parse(time.RFC3339, x); err == nil {
			return float64(t.Unix()), true
		}
		for _, layout := range autoTimeLayouts {
			if t, err := time.Parse(layout, x); err == nil {
				return float64(t.Unix()), true
			}
		}
	}
	return 0, false
}
func cloneDoc(d Document) Document {
	if d == nil {
		return nil
	}
	c := make(Document, len(d))
	for k, v := range d {
		c[k] = deepCloneValue(v)
	}
	return c
}

func deepCloneValue(v any) any {
	switch x := v.(type) {
	case Document:
		return cloneDoc(x)
	case map[string]any:
		c := make(map[string]any, len(x))
		for k, e := range x {
			c[k] = deepCloneValue(e)
		}
		return c
	case []any:
		c := make([]any, len(x))
		for i, e := range x {
			c[i] = deepCloneValue(e)
		}
		return c
	case []string:
		return append([]string(nil), x...)
	case []float64:
		return append([]float64(nil), x...)
	case []int:
		return append([]int(nil), x...)
	case []int64:
		return append([]int64(nil), x...)
	default:
		return v
	}
}

// flattenDoc expands nested objects into dot-path entries (a.b) and
// returns the document to index. The input is not mutated when it has no
// nested objects.
func flattenDoc(doc Document) Document {
	nested := false
	for _, v := range doc {
		switch v.(type) {
		case map[string]any, Document:
			nested = true
		}
	}
	if !nested {
		return doc
	}
	out := make(Document, len(doc)*2)
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, e := range x {
				walk(prefix+"."+k, e)
			}
		case Document:
			for k, e := range x {
				walk(prefix+"."+k, e)
			}
		default:
			if _, exists := out[prefix]; !exists {
				out[prefix] = v
			}
		}
	}
	for k, v := range doc {
		out[k] = v
		switch v.(type) {
		case map[string]any, Document:
			walk(k, v)
		}
	}
	return out
}
func dir(p string) string {
	i := strings.LastIndexByte(p, '/')
	if i < 0 {
		return "."
	}
	return p[:i]
}

type walRecord struct {
	Seq    uint64        `json:"seq,omitempty"`
	Op     string        `json:"op"`
	ID     string        `json:"id"`
	Doc    Document      `json:"doc,omitempty"`
	Values []SourceValue `json:"values,omitempty"`
	CRC    uint32        `json:"crc,omitempty"`
}

func (ix *Index) appendWALLocked(r walRecord) error {
	if ix.wal == nil {
		return nil
	}
	r.Seq = ix.walSeq + 1
	r.CRC = walCRC(r)
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	offset, err := ix.wal.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if _, err = ix.wal.Write(b); err == nil && ix.cfg.WALSyncEveryWrite {
		err = ix.wal.Sync()
	}
	if err != nil {
		// A failed or short append must not poison the next record.
		if rollback := ix.wal.Truncate(offset); rollback != nil {
			return errors.Join(err, rollback)
		}
		return errors.Join(err, ix.wal.Sync())
	}
	ix.walSeq = r.Seq
	return nil
}

func walCRC(r walRecord) uint32 {
	r.CRC = 0
	b, _ := json.Marshal(r)
	return crc32.ChecksumIEEE(b)
}
func (ix *Index) Flush() error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.closed {
		return os.ErrClosed
	}
	if ix.wal != nil {
		return ix.wal.Sync()
	}
	return nil
}
func (ix *Index) ReplayWAL(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	snapshotSeq := ix.walSeq
	var previous uint64
	rd := bufio.NewReader(f)
	lineNo := 0
	var offset int64
	for {
		line, err := rd.ReadBytes('\n')
		lineStart := offset
		offset += int64(len(line))
		if len(line) > 0 {
			lineNo++
			// A torn final record (crash mid-append, no trailing newline)
			// was never acknowledged: tolerate it even in strict mode.
			// Malformed complete records still fail strict recovery.
			tornTail := err == io.EOF && line[len(line)-1] != '\n'
			var r walRecord
			dec := json.NewDecoder(bytes.NewReader(line))
			dec.UseNumber()
			if e := dec.Decode(&r); e != nil || !json.Valid(line) {
				if ix.cfg.StrictRecovery && !tornTail {
					return fmt.Errorf("wal replay %s:%d: malformed record", path, lineNo)
				}
			} else if r.CRC != 0 && walCRC(r) != r.CRC {
				if ix.cfg.StrictRecovery && !tornTail {
					return fmt.Errorf("wal replay %s:%d: checksum mismatch", path, lineNo)
				}
			} else {
				if r.Seq > 0 && previous >= r.Seq && r.Seq > snapshotSeq && ix.cfg.StrictRecovery {
					return fmt.Errorf("wal replay %s:%d: sequence out of order", path, lineNo)
				}
				previous = r.Seq
				if r.Seq == 0 || r.Seq > ix.walSeq {
					var applyErr error
					switch r.Op {
					case "upsert":
						applyErr = ix.upsertLocked(r.ID, r.Doc, false)
					case "row":
						applyErr = ix.applyRecordLocked(&SourceRecord{ID: r.ID, Values: r.Values}, false)
					case "delete":
						applyErr = ix.deleteLocked(r.ID, false)
					default:
						applyErr = errors.New("unknown operation")
					}
					if applyErr != nil && ix.cfg.StrictRecovery {
						return fmt.Errorf("wal replay %s:%d: %s: %w", path, lineNo, r.Op, applyErr)
					}
					if applyErr == nil {
						ix.replayed++
					}
					ix.walSeq = max(ix.walSeq, r.Seq)
				}
			}
		}
		if err == io.EOF {
			// Truncate a torn final record so it cannot become a
			// malformed complete record on the next replay.
			if len(line) > 0 && line[len(line)-1] != '\n' {
				if ix.wal != nil && ix.wal.Name() == path {
					if e := ix.wal.Truncate(lineStart); e != nil {
						return e
					}
					if _, e := ix.wal.Seek(0, io.SeekEnd); e != nil {
						return e
					}
				} else if e := os.Truncate(path, lineStart); e != nil {
					return e
				}
			}
			break
		}
		if err != nil {
			return err
		}
	}
	return nil
}

type snapshot struct {
	WALSeq  uint64              `json:"wal_seq,omitempty"`
	Version int                 `json:"version,omitempty"`
	Config  Config              `json:"config"`
	Docs    map[string]Document `json:"docs,omitempty"`
	Dump    *persistentDump     `json:"dump,omitempty"`
}

// SaveSnapshot writes a checksummed, compressed snapshot envelope.
// LoadSnapshot reads it back; pre-envelope JSON snapshots require
// Config.AllowLegacySnapshot (migration only).
func (ix *Index) SaveSnapshot(path string) error {
	return ix.SaveSnapshotEnveloped(context.Background(), path)
}

func (ix *Index) LoadSnapshot(path string) error {
	return ix.LoadSnapshotEnveloped(context.Background(), path, ix.cfg.AllowLegacySnapshot)
}

func (ix *Index) saveSnapshotJSON(path string) error {
	ix.snapshotMu.Lock()
	defer ix.snapshotMu.Unlock()
	ix.mu.RLock()
	dump, err := ix.persistentDumpLocked()
	snap := snapshot{Version: 3, WALSeq: ix.walSeq, Dump: dump}
	ix.mu.RUnlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir(path), 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir(path), ".snapshot-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	err = json.NewEncoder(f).Encode(snap)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(dir(path))
}
func (ix *Index) loadSnapshotJSON(path string) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()
	var snap snapshot
	dec := json.NewDecoder(f)
	dec.UseNumber()
	if err := dec.Decode(&snap); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected trailing snapshot data")
	}
	if snap.Version == 3 && (snap.Dump == nil || snap.Dump.NextDocID == 0 || int(snap.Dump.NextDocID) != len(snap.Dump.DocToExt)) {
		return errors.New("invalid snapshot document column")
	}
	if snap.Version > 3 {
		return fmt.Errorf("unsupported snapshot version %d", snap.Version)
	}
	if snap.Dump != nil {
		if err := ix.restorePersistentDump(snap.Dump); err != nil {
			return err
		}
		ix.mu.Lock()
		ix.walSeq = snap.WALSeq
		ix.mu.Unlock()
		if len(snap.Docs) > 0 {
			ix.mu.Lock()
			if len(ix.docs) < ix.externalIDCount() {
				ix.docs = make([]Document, ix.externalIDCount())
			}
			for id, doc := range snap.Docs {
				if did, ok := ix.extToDoc[id]; ok && int(did) < len(ix.docs) {
					ix.docs[did] = cloneDoc(doc)
				}
			}
			ix.mu.Unlock()
		}
		return nil
	}
	for id, doc := range snap.Docs {
		if err := ix.upsert(id, doc, false); err != nil {
			return err
		}
	}
	return nil
}

func (ix *Index) estimateCardinality(q Query) int {
	switch v := q.(type) {
	case GlobalTerm:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		fields := ix.globalTermFields(v)
		if v.Fuzzy {
			for _, field := range fields {
				if ix.cfg.Schema.Fields[field].Fuzzy {
					return 1 << 30
				}
			}
		}
		// Each word must match at least one field. The smallest per-word
		// sum is a conservative estimate, allowing selective search terms to
		// run before broad tenant/date filters instead of scanning their rows.
		best := int(ix.nextDocID)
		for _, word := range v.Words {
			total := 0
			for _, field := range fields {
				fi := ix.fields[field]
				if fi == nil {
					continue
				}
				value := normalizeSpecialString(field, word, ix.cfg.Schema.Fields[field].Lowercase)
				if fi.termOne[value] != 0 || fi.unique[value] != 0 {
					total++
				}
				if bm := fi.terms[value]; bm != nil {
					total += bm.Count()
				}
			}
			if total < best {
				best = total
			}
		}
		return best

	case Term:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		fi := ix.fields[v.Field]
		if fi == nil {
			return 0
		}
		value := normalizeSpecialString(v.Field, v.Value, ix.cfg.Schema.Fields[v.Field].Lowercase)
		if fi.termOne[value] != 0 || fi.unique[value] != 0 {
			return 1
		}
		if b := fi.terms[value]; b != nil {
			return b.Count()
		}
		return 0
	case Prefix:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		fi := ix.fields[v.Field]
		if fi == nil {
			return 0
		}
		if b := fi.prefix[normalize(v.Value, ix.cfg.Schema.Fields[v.Field].Lowercase)]; b != nil {
			return b.Count()
		}
		return 0
	case Suffix:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		fi := ix.fields[v.Field]
		if fi == nil {
			return 0
		}
		if b := fi.suffix[normalize(v.Value, ix.cfg.Schema.Fields[v.Field].Lowercase)]; b != nil {
			return b.Count()
		}
		return 0
	case Exists:
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		if fi := ix.fields[v.Field]; fi != nil {
			return fi.exists.Count()
		}
		return 0
	default:
		return 1 << 30
	}
}

func (ix *Index) EachTerm(field, value string, fn func(id string, docID DocID) bool) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	opt := ix.cfg.Schema.Fields[field]
	fi := ix.fields[field]
	if fi == nil {
		return
	}
	val := normalizeSpecialString(field, value, opt.Lowercase)
	if did, ok := fi.unique[val]; ok {
		if !ix.isDeletedOrExpiredLocked(did) {
			fn(ix.externalID(did), did)
		}
		return
	}
	if did := fi.termOne[val]; did != 0 {
		if !ix.isDeletedOrExpiredLocked(did) {
			fn(ix.externalID(did), did)
		}
		return
	}
	b := fi.terms[val]
	if b == nil {
		return
	}
	b.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			return fn(ix.externalID(id), id)
		}
		return true
	})
}

func (ix *Index) CollectTerm(field, value string, dst []string) []string {
	dst = dst[:0]
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	opt := ix.cfg.Schema.Fields[field]
	fi := ix.fields[field]
	if fi == nil {
		return dst
	}
	val := normalizeSpecialString(field, value, opt.Lowercase)
	if did, ok := fi.unique[val]; ok {
		if !ix.isDeletedOrExpiredLocked(did) {
			dst = append(dst, ix.externalID(did))
		}
		return dst
	}
	if did := fi.termOne[val]; did != 0 {
		if !ix.isDeletedOrExpiredLocked(did) {
			dst = append(dst, ix.externalID(did))
		}
		return dst
	}
	b := fi.terms[val]
	if b == nil {
		return dst
	}
	b.Each(func(id DocID) bool {
		if !ix.isDeletedOrExpiredLocked(id) {
			dst = append(dst, ix.externalID(id))
		}
		return true
	})
	return dst
}
