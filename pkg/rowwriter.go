package lookupx

import (
	"errors"
	"fmt"
	"math"
)

type FieldID uint16

const InvalidFieldID FieldID = ^FieldID(0)

func (ix *Index) FieldID(name string) FieldID {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if id, ok := ix.fieldIDs[name]; ok {
		return id
	}
	return InvalidFieldID
}

// SchemaFields returns the compiled schema's field options, keyed by field
// name. Callers must not mutate the returned map.
func (ix *Index) SchemaFields() map[string]FieldOptions {
	return ix.cfg.Schema.Fields
}

func (ix *Index) fieldByID(id FieldID) *schemaField {
	if int(id) >= len(ix.fieldList) {
		return nil
	}
	return &ix.fieldList[id]
}

func (ix *Index) elapsed(start int64) int64 {
	if start == 0 {
		return 0
	}
	return ix.clock.UnixNano() - start
}

type RowWriter struct {
	ix       *Index
	did      DocID
	err      error
	staged   bool
	callback bool
	batch    *BatchWriter
}

func (ix *Index) UpsertRow(id string, fn func(*RowWriter)) error {
	if id == "" {
		return errors.New("id required")
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	w := ix.stageLocked(id)
	w.callback = true
	fn(&w)
	return ix.commitStagedLocked()
}

func (ix *Index) stageLocked(id string) RowWriter {
	ix.pending.Reset()
	ix.pending.ID = id
	ix.pendingErr = nil
	if id == "" {
		ix.pendingErr = errors.New("id required")
	}
	return RowWriter{ix: ix, staged: true}
}

func (ix *Index) commitStagedLocked() error {
	err := ix.pendingErr
	if err == nil {
		err = ix.applyRecordLocked(&ix.pending, true)
	}
	ix.pending.Reset()
	return err
}

func (ix *Index) reserveDocLocked(id string) DocID {
	if !ix.cfg.AppendOnly {
		if old, ok := ix.extToDoc[id]; ok {
			ix.deleted.Add(old)
			ix.live.Remove(old)
			ix.hasDeletes = true
		}
	}
	did := ix.nextDocID
	ix.nextDocID++
	if !ix.cfg.AppendOnly {
		ix.extToDoc[id] = did
	}
	ix.live.Add(did)
	ix.docToExt = append(ix.docToExt, id)
	if !ix.cfg.DisableSource {
		ix.docs = append(ix.docs, nil)
	}
	return did
}

func (w *RowWriter) Keyword(fid FieldID, value string)           { w.keyword(fid, value, false) }
func (w *RowWriter) KeywordNormalized(fid FieldID, value string) { w.keyword(fid, value, true) }
func (w *RowWriter) Text(fid FieldID, value string)              { w.text(fid, value, false) }
func (w *RowWriter) TextNormalized(fid FieldID, value string)    { w.text(fid, value, true) }
func (w *RowWriter) Int(fid FieldID, value int64)                { w.number(fid, float64(value)) }
func (w *RowWriter) Float(fid FieldID, value float64)            { w.number(fid, value) }

func (w *RowWriter) keyword(fid FieldID, value string, normalized bool) {
	if w.staged {
		w.ix.pending.AddKeyword(fid, value, normalized)
		return
	}
	if w.err != nil || value == "" {
		return
	}
	sf := w.ix.fieldByID(fid)
	if sf == nil {
		return
	}
	if sf.opt.IndexAlias != "" {
		return
	}
	v := value
	if !normalized || sf.opt.Lowercase {
		v = normalizeStringByKind(sf.special, value, sf.opt.Lowercase)
	}
	if v == "" {
		return
	}
	sf.fi.exists.AddUnsafe(w.did)
	if sf.stringsCol != nil {
		w.ix.setStringColumnLocked(sf.name, w.did, value)
	}
	if sf.opt.StoredOnly {
		return
	}
	if sf.special == specialIP {
		if ip, ok := parseIPv4(v); ok {
			if w.ix.ip4[sf.name] == nil {
				w.ix.ip4[sf.name] = make(map[DocID]uint32, w.ix.cfg.InitialCapacity)
			}
			w.ix.ip4[sf.name][w.did] = ip
			w.ix.ip4Dirty[sf.name] = true
		}
	}
	if sf.opt.Unique {
		sf.fi.putUnique(v, w.did, sf.opt.Fuzzy)
	} else {
		addTerm(sf.fi, v, w.did, sf.opt.Fuzzy)
	}
	if !sf.noDerived {
		w.ix.indexDerivedLocked(sf.fi, sf.opt, v, w.did)
	}
}

func (w *RowWriter) text(fid FieldID, value string, normalized bool) {
	if w.staged {
		w.ix.pending.AddText(fid, value, normalized)
		return
	}
	if w.err != nil || value == "" {
		return
	}
	sf := w.ix.fieldByID(fid)
	if sf == nil {
		return
	}
	if sf.opt.IndexAlias != "" {
		return
	}
	v := value
	if !normalized || sf.opt.Lowercase {
		v = normalizeStringByKind(sf.special, value, sf.opt.Lowercase)
	}
	if v == "" {
		return
	}
	sf.fi.exists.AddUnsafe(w.did)
	if sf.stringsCol != nil {
		w.ix.setStringColumnLocked(sf.name, w.did, value)
	}
	if sf.opt.StoredOnly {
		return
	}
	// Position-sensitive analyzers (composable specs, synonyms, shingles)
	// must keep same-position expansions; the terms-only fast path would
	// assign sequential positions and break phrase semantics.
	if _, isSpec := analyzers[sf.opt.Analyzer].(AnalyzerSpec); isSpec || !hasNoSynonyms() || len(sf.opt.Synonyms) > 0 {
		toks := analyzeTokens(sf.opt, v, false)
		w.ix.tokens = w.ix.tokens[:0]
		for i, tok := range toks {
			if sf.opt.Phrase && tok.Position != toks[0].Position+i {
				sf.fi.phrases, sf.fi.phraseOne = nil, nil
			}
			w.ix.tokens = append(w.ix.tokens, tok.Term)
			addTerm(sf.fi, tok.Term, w.did, sf.opt.Fuzzy)
			if sf.opt.Phrase {
				addPos(sf.fi, tok.Term, w.did, uint32(tok.Position))
			}
			if !sf.noDerived {
				w.ix.indexDerivedLocked(sf.fi, sf.opt, tok.Term, w.did)
			}
		}
	} else {
		if sf.analyzeFn != nil {
			w.ix.tokens = sf.analyzeFn(v, w.ix.tokens)
		} else {
			w.ix.tokens = analyzeWith(sf.opt, v, w.ix.tokens)
		}
		for pos, t := range w.ix.tokens {
			addTerm(sf.fi, t, w.did, sf.opt.Fuzzy)
			if sf.opt.Phrase {
				addPos(sf.fi, t, w.did, uint32(pos))
			}
			if !sf.noDerived {
				w.ix.indexDerivedLocked(sf.fi, sf.opt, t, w.did)
			}
		}
	}
	w.ix.recordTextStatsLocked(sf.fi, w.did, w.ix.tokens)
	if sf.opt.Phrase {
		addPhrases(sf.fi, w.ix.tokens, w.did)
	}
}

func (w *RowWriter) number(fid FieldID, value float64) {
	if w.staged {
		w.ix.pending.AddNumber(fid, value)
		return
	}
	if w.err != nil {
		return
	}
	sf := w.ix.fieldByID(fid)
	if sf == nil {
		return
	}
	sf.fi.exists.AddUnsafe(w.did)
	w.ix.setNumericLocked(sf.name, w.did, value)
	if sf.opt.Kind == FieldTime && sf.stringsCol != nil {
		w.ix.setStringColumnLocked(sf.name, w.did, formatTemporalValue(int64(value), sf.opt.TimeFormat))
	}
	if sf.opt.TTLField {
		w.ix.expires[w.did] = int64(value)
	}
}

// timeValue indexes a Unix time while retaining the source representation in
// the stored column so result documents can display it when source documents
// are disabled.
func (w *RowWriter) timeValue(fid FieldID, value float64, source any) {
	sf := w.ix.fieldByID(fid)
	if sf != nil && sf.opt.TimeFormat != "" && source != nil {
		if raw, ok := source.(string); ok {
			if parsed, err := parseTemporalValue(raw, sf.opt.TimeFormat); err == nil {
				value = float64(parsed)
			}
		}
	}
	w.number(fid, value)
	if w.err != nil {
		return
	}
	sf = w.ix.fieldByID(fid)
	if sf == nil || sf.stringsCol == nil || source == nil {
		return
	}
	if raw, ok := source.(string); ok && raw != "" {
		if sf.opt.TimeFormat != "" {
			if parsed, err := parseTemporalValue(raw, sf.opt.TimeFormat); err == nil {
				raw = formatTemporalValue(parsed, sf.opt.TimeFormat)
			}
		}
		w.ix.setStringColumnLocked(sf.name, w.did, raw)
	}
}

func (ix *Index) setNumericLocked(field string, did DocID, value float64) {
	if col := ix.numeric[field]; col != nil {
		col[did] = value
	}
	vals := ix.numericDense[field]
	if int(did) >= len(vals) {
		n := int(did) + 1
		if n < len(vals)*2 {
			n = len(vals) * 2
		}
		if n == 0 {
			n = 1
		}
		nv := make([]float64, n)
		copy(nv, vals)
		vals = nv
		ix.numericDense[field] = vals
	}
	vals[did] = value
	if ex := ix.numericExists[field]; ex != nil {
		ex.Add(did)
	}
	ix.numDirty[field] = true
}

func (ix *Index) BatchUpsertRows(ids []string, build func(i int, w *RowWriter)) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	for i, id := range ids {
		if id == "" {
			return errors.New("id required")
		}
		w := ix.stageLocked(id)
		w.callback = true
		build(i, &w)
		if err := ix.commitStagedLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (ix *Index) SearchTermByFieldID(fid FieldID, normalizedValue string, limit int, dst []Hit) []Hit {
	dst = dst[:0]
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	sf := ix.fieldByID(fid)
	if sf == nil {
		return dst
	}
	fi := sf.fi
	if did, ok := fi.unique[normalizedValue]; ok && !ix.isDeletedOrExpiredLocked(did) {
		return append(dst, Hit{ID: ix.externalID(did), DocID: did, Score: 1})
	}
	if did := fi.termOne[normalizedValue]; did != 0 && !ix.isDeletedOrExpiredLocked(did) {
		return append(dst, Hit{ID: ix.externalID(did), DocID: did, Score: 1})
	}
	if b := fi.terms[normalizedValue]; b != nil {
		b.Each(func(id DocID) bool {
			if ix.isDeletedOrExpiredLocked(id) {
				return true
			}
			dst = append(dst, Hit{ID: ix.externalID(id), DocID: id, Score: 1})
			return limit <= 0 || len(dst) < limit
		})
	}
	return dst
}

func (ix *Index) CountTermByFieldID(fid FieldID, normalizedValue string) int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	sf := ix.fieldByID(fid)
	if sf == nil {
		return 0
	}
	fi := sf.fi
	if did, ok := fi.unique[normalizedValue]; ok && !ix.isDeletedOrExpiredLocked(did) {
		return 1
	}
	if did := fi.termOne[normalizedValue]; did != 0 && !ix.isDeletedOrExpiredLocked(did) {
		return 1
	}
	return ix.countLiveLocked(fi.terms[normalizedValue])
}

// BeginRow starts a zero-allocation typed row upsert. The caller must call Commit.
func (ix *Index) BeginRow(id string) RowWriter {
	ix.mu.Lock()
	return ix.stageLocked(id)
}

func (w *RowWriter) Commit() error {
	if w.callback {
		return errors.New("callback rows commit automatically")
	}
	if w.ix == nil {
		return w.err
	}
	if w.batch != nil {
		w.err = w.batch.finish()
		w.ix = nil
		return w.err
	}
	w.err = w.ix.commitStagedLocked()
	w.ix.mu.Unlock()
	w.ix = nil
	return w.err
}

type BatchWriter struct {
	ix     *Index
	err    error
	active bool
}

func (ix *Index) BeginBatch() BatchWriter { ix.mu.Lock(); return BatchWriter{ix: ix} }
func (bw *BatchWriter) finish() error {
	if bw.active {
		bw.err = bw.ix.commitStagedLocked()
		bw.active = false
	}
	return bw.err
}
func (bw *BatchWriter) Begin(id string) RowWriter {
	if bw.ix == nil || bw.finish() != nil {
		return RowWriter{err: bw.err}
	}
	bw.active = true
	w := bw.ix.stageLocked(id)
	w.batch = bw
	return w
}
func (bw *BatchWriter) Commit() error {
	if bw.ix != nil {
		bw.finish()
		bw.ix.mu.Unlock()
		bw.ix = nil
	}
	return bw.err
}

type KeywordField struct {
	sf  *schemaField
	col []string
}
type NumericField struct {
	name   string
	sf     *schemaField
	vals   []float64
	exists *Bitmap
}

func (ix *Index) KeywordField(name string) KeywordField {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if id, ok := ix.fieldIDs[name]; ok {
		sf := &ix.fieldList[id]
		return KeywordField{sf: sf, col: ix.strings[name]}
	}
	return KeywordField{}
}
func (ix *Index) NumericField(name string) NumericField {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if id, ok := ix.fieldIDs[name]; ok {
		sf := &ix.fieldList[id]
		return NumericField{name: name, sf: sf, vals: ix.numericDense[name], exists: ix.numericExists[name]}
	}
	return NumericField{}
}

func (w *RowWriter) KeywordH(h KeywordField, value string)           { w.keywordH(h, value, false) }
func (w *RowWriter) KeywordHNormalized(h KeywordField, value string) { w.keywordH(h, value, true) }
func (w *RowWriter) TextHNormalized(h KeywordField, value string)    { w.textH(h, value, true) }
func (w *RowWriter) FloatH(h NumericField, value float64)            { w.numberH(h, value) }
func (w *RowWriter) IntH(h NumericField, value int64)                { w.numberH(h, float64(value)) }

func (w *RowWriter) validHandle(sf *schemaField) bool {
	if w.ix == nil {
		return false
	}
	if sf == nil || w.ix.fieldByID(sf.id) != sf {
		w.ix.pendingErr = errors.New("invalid field handle")
		return false
	}
	return true
}
func (w *RowWriter) keywordH(h KeywordField, value string, normalized bool) {
	if w.validHandle(h.sf) {
		w.keyword(h.sf.id, value, normalized)
	}
}
func (w *RowWriter) textH(h KeywordField, value string, normalized bool) {
	if w.validHandle(h.sf) {
		w.text(h.sf.id, value, normalized)
	}
}
func (w *RowWriter) numberH(h NumericField, value float64) {
	if w.validHandle(h.sf) {
		w.number(h.sf.id, value)
	}
}

func (ix *Index) UpsertKeywordNumericRow(id string, skuH, tenantH KeywordField, priceH NumericField, sku, tenant string, price float64) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if err := ix.validateLookupHandles(skuH, tenantH, priceH); err != nil {
		return err
	}
	return ix.lookupRowLocked(id, skuH.sf, tenantH.sf, priceH.sf, sku, tenant, price)
}

func (ix *Index) validateLookupHandles(key, group KeywordField, price NumericField) error {
	if err := ix.guardMutationLocked(); err != nil {
		return err
	}
	if key.sf == nil || group.sf == nil || price.sf == nil || key.sf == group.sf ||
		ix.fieldByID(key.sf.id) != key.sf || ix.fieldByID(group.sf.id) != group.sf || ix.fieldByID(price.sf.id) != price.sf ||
		key.sf.opt.Kind != FieldKeyword || group.sf.opt.Kind != FieldKeyword || (price.sf.opt.Kind != FieldFloat && price.sf.opt.Kind != FieldInt) {
		return errors.New("invalid keyword/numeric field handles")
	}
	return nil
}

// A fixed-shape row needs no staging when all fallible checks can run up front.
// Use the general writer whenever a source copy, WAL or composite is needed.
func (ix *Index) lookupRowLocked(id string, key, group, priceField *schemaField, sku, tenant string, price float64) error {
	_, extra := extraIndexes.Load(ix)
	if ix.wal != nil || !ix.cfg.DisableSource || extra || group.opt.Unique || !key.opt.Unique || key.opt.StoredOnly || !key.noDerived || key.special != specialNone {
		w := ix.stageLocked(id)
		w.KeywordNormalized(key.id, sku)
		w.KeywordNormalized(group.id, tenant)
		w.Float(priceField.id, price)
		return ix.commitStagedLocked()
	}
	if id == "" || math.IsNaN(price) || math.IsInf(price, 0) {
		return errors.New("invalid id or price")
	}
	value := normalize(sku, key.opt.Lowercase)
	if old := key.fi.unique[value]; old != 0 && !ix.isDeletedOrExpiredLocked(old) && (ix.cfg.AppendOnly || ix.externalID(old) != id) {
		return fmt.Errorf("unique constraint violation on %s", key.name)
	}
	did := ix.reserveDocLocked(id)
	if value != "" {
		key.fi.exists.AddUnsafe(did)
		key.fi.putUnique(value, did, key.opt.Fuzzy)
		if key.stringsCol != nil {
			ix.setStringColumnLocked(key.name, did, sku)
		}
	}
	w := RowWriter{ix: ix, did: did}
	w.KeywordNormalized(group.id, tenant)
	w.Float(priceField.id, price)
	return nil
}

type VectorField struct {
	name string
	sf   *schemaField
}

func (ix *Index) VectorField(name string) VectorField {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if id, ok := ix.fieldIDs[name]; ok {
		return VectorField{name: name, sf: &ix.fieldList[id]}
	}
	return VectorField{}
}

func (w *RowWriter) VectorH(h VectorField, value []float64) {
	if w.validHandle(h.sf) {
		w.ix.pending.Values = append(w.ix.pending.Values, SourceValue{Field: h.sf.id, Kind: ValueVector, Vector: value})
	}
}

func (ix *Index) addVectorLocked(field string, did DocID, vec []float64) {
	if ix.vectors[field] == nil {
		ix.vectors[field] = make(map[DocID][]float64, ix.cfg.InitialCapacity)
	}
	ix.vectors[field][did] = append([]float64(nil), vec...)
	ann := ix.anns[field]
	if ann == nil {
		dim := len(vec)
		if id, ok := ix.fieldIDs[field]; ok {
			if d := ix.fieldList[id].opt.Dim; d > 0 {
				dim = d
			}
		}
		ann = newVectorANNWithOptions(FieldOptions{Dim: dim}, ix.cfg.InitialCapacity)
		ix.anns[field] = ann
	}
	ann.Add(did, vec)
}

// BatchUpsertKeywordNumericRows indexes a common lookup row shape in one tight loop.
// It avoids RowWriter construction and method dispatch per field while keeping the
// same correctness checks as the typed writer path.
func (ix *Index) BatchUpsertKeywordNumericRows(ids, skus []string, skuH, tenantH KeywordField, priceH NumericField, tenant string, prices []float64) error {
	if len(ids) != len(skus) || (prices != nil && len(prices) != len(ids)) {
		return errors.New("ids/skus/prices length mismatch")
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if err := ix.validateLookupHandles(skuH, tenantH, priceH); err != nil {
		return err
	}

	for i, id := range ids {
		price := float64(i)
		if prices != nil {
			price = prices[i]
		}
		if err := ix.lookupRowLocked(id, skuH.sf, tenantH.sf, priceH.sf, skus[i], tenant, price); err != nil {
			return err
		}
	}
	return nil
}
