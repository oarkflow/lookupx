package lookupx

import (
	"errors"
	"strconv"
	"strings"
	"sync"
)

// Composite record lookup: (term, group_id, date_key) -> postings, resolved
// directly from an interned tuple key instead of intersecting separate
// per-field bitmaps. Intended for exact lookups shaped like Dataset/DatasetB/
// DatasetC's grouped-by-date query pattern.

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

// parseLookupQueryComposite parses URL query strings and returns a composite query
// when term + group_id + date_key are present.
func parseLookupQueryComposite(raw string) Query {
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

// updateTupleCompositeFromDoc keeps the tuple composite current on the
// Document Upsert path.
func (ix *Index) updateTupleCompositeFromDoc(did DocID, doc Document) {
	ex := extras(ix)
	ex.mu.RLock()
	c := ex.composite
	ex.mu.RUnlock()
	if c == nil {
		return
	}
	term := valueString(doc["term"])
	dateKey := valueString(doc["date_key"])
	source := valueString(doc["source"])
	if source == "" {
		source = valueString(doc["code_system"])
	}
	var wi uint64
	switch v := doc["group_id"].(type) {
	case float64:
		wi = uint64(v)
	case int:
		wi = uint64(v)
	case int64:
		wi = uint64(v)
	case string:
		wi, _ = strconv.ParseUint(v, 10, 32)
	}
	if term != "" && wi > 0 && dateKey != "" {
		c.Add(term, uint32(wi), dateKey, source, did)
	}
}
