package lookupx

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Phrase struct {
	Field, Value string
	Slop         int
}
type Proximity struct {
	Field   string
	Terms   []string
	Slop    int
	Ordered bool
}
type CIDR struct{ Field, Value string }
type DomainWildcard struct{ Field, Pattern string }
type VectorQuery struct {
	Field      string
	Vector     []float64
	K          int
	Metric     string
	Filter     Query
	EFSearch   int  // per-query recall/latency override; 0 uses field default
	Oversample int  // candidates retained before filtering; 0 uses an adaptive default
	Exact      bool // exhaustive search for deterministic 100% recall
}
type Compound struct {
	Fields []string
	Values []string
}

type ExplainQuery struct{ Q Query }

func (q Phrase) eval(ix *Index) *Bitmap { return ix.phraseBitmap(q.Field, q.Value, q.Slop) }
func (q Proximity) eval(ix *Index) *Bitmap {
	return ix.proximityBitmap(q.Field, q.Terms, q.Slop, q.Ordered)
}
func (q CIDR) eval(ix *Index) *Bitmap           { return ix.cidrBitmap(q.Field, q.Value) }
func (q DomainWildcard) eval(ix *Index) *Bitmap { return ix.domainWildcardBitmap(q.Field, q.Pattern) }
func (q Compound) eval(ix *Index) *Bitmap {
	ix.mu.RLock()
	cfi := ix.compoundIndexes[compoundField(q.Fields)]
	if cfi != nil {
		vals := make([]string, len(q.Values))
		for i, v := range q.Values {
			opt := FieldOptions{Lowercase: true}
			if i < len(q.Fields) {
				opt = ix.cfg.Schema.Fields[q.Fields[i]]
			}
			vals[i] = normalizeStringByKind(specialFromNormalize(opt.Normalize), v, opt.Lowercase)
		}
		key := compoundValue(vals)
		r := NewBitmap()
		if did := cfi.termOne[key]; did != 0 && !ix.isDeletedOrExpiredLocked(did) {
			r.Add(did)
		}
		if b := cfi.terms[key]; b != nil {
			b.Each(func(id DocID) bool {
				if !ix.isDeletedOrExpiredLocked(id) {
					r.Add(id)
				}
				return true
			})
		}
		ix.mu.RUnlock()
		return r
	}
	ix.mu.RUnlock()
	// Not registered via Config.Compounds/EnableCompound: exact intersection
	// of the component terms (never silently empty).
	if len(q.Fields) == 0 || len(q.Fields) != len(q.Values) {
		return NewBitmap()
	}
	var r *Bitmap
	for i, f := range q.Fields {
		bm := Term{Field: f, Value: q.Values[i]}.eval(ix)
		if r == nil {
			r = bm
		} else {
			r = r.AndInPlace(bm)
		}
	}
	if r == nil {
		return NewBitmap()
	}
	return r
}
func (q VectorQuery) eval(ix *Index) *Bitmap {
	return ix.vectorBitmap(q.Field, q.Vector, q.K, q.Metric, q.Filter)
}
func (q ExplainQuery) eval(ix *Index) *Bitmap { return q.Q.eval(ix) }

type Analyzer interface {
	Analyze(text string, dst []string) []string
}
type AnalyzerFunc func(text string, dst []string) []string

func (f AnalyzerFunc) Analyze(text string, dst []string) []string { return f(text, dst) }

var analyzerMu sync.RWMutex
var analyzers = map[string]Analyzer{}
var synonyms = map[string][]string{}
var noSynonyms = int32(1) // atomically checked on hot path; flipped to 0 on first synonym

func hasNoSynonyms() bool { return atomic.LoadInt32(&noSynonyms) != 0 }

func RegisterAnalyzer(name string, a Analyzer) {
	analyzerMu.Lock()
	analyzers[name] = a
	analyzerMu.Unlock()
}

// RegisterSynonym registers same-position query-time synonym expansions.
// Expansion is bidirectional: querying any member matches documents
// containing any other member, whenever the synonym was registered.
func RegisterSynonym(term string, expansions ...string) {
	analyzerMu.Lock()
	defer analyzerMu.Unlock()
	add := func(from, to string) {
		from, to = strings.ToLower(from), strings.ToLower(to)
		for _, e := range synonyms[from] {
			if e == to {
				return
			}
		}
		synonyms[from] = append(synonyms[from], to)
	}
	for _, e := range expansions {
		add(term, e)
		add(e, term)
	}
	atomic.StoreInt32(&noSynonyms, 0)
}

// UnregisterSynonyms clears the global synonym registry.
func UnregisterSynonyms() {
	analyzerMu.Lock()
	synonyms = map[string][]string{}
	analyzerMu.Unlock()
	atomic.StoreInt32(&noSynonyms, 1)
}

func init() {
	RegisterAnalyzer("standard", AnalyzerFunc(func(text string, dst []string) []string { return tokenize(text, true, dst) }))
	RegisterAnalyzer("stop", AnalyzerFunc(func(text string, dst []string) []string {
		dst = tokenize(text, true, dst)
		out := dst[:0]
		for _, t := range dst {
			if !stopword(t) {
				out = append(out, t)
			}
		}
		return out
	}))
	RegisterAnalyzer("stem", AnalyzerFunc(func(text string, dst []string) []string {
		dst = tokenize(text, true, dst)
		for i, t := range dst {
			dst[i] = porterStem(t)
		}
		return dst
	}))
	RegisterAnalyzer("nepali", AnalyzerFunc(func(text string, dst []string) []string { return tokenize(normalizeDevanagari(text), true, dst) }))
	RegisterAnalyzer("cjk", AnalyzerFunc(func(text string, dst []string) []string { return cjkTokens(text, dst) }))
}

func isBuiltinAnalyzer(name string) bool {
	switch name {
	case "", "standard", "stop", "stem", "nepali", "cjk":
		return true
	}
	return false
}

// analyzeTokens runs the field analyzer and returns tokens with positions
// (stopword gaps preserved) and byte offsets. When search is true the
// SearchAnalyzer (if set) and same-position synonym expansion apply.
func analyzeTokens(opt FieldOptions, text string, search bool) []AnalyzedToken {
	name := opt.Analyzer
	if search && opt.SearchAnalyzer != "" {
		name = opt.SearchAnalyzer
	}
	var toks []AnalyzedToken
	switch name {
	case "", "standard":
		toks = tokenizeOffsets(text, opt.Lowercase, nil)
	case "stop":
		all := tokenizeOffsets(text, opt.Lowercase, nil)
		toks = all[:0]
		for _, t := range all {
			if !stopword(t.Term) {
				toks = append(toks, t)
			}
		}
	case "stem":
		toks = tokenizeOffsets(text, opt.Lowercase, nil)
		for i := range toks {
			toks[i].Term = porterStem(toks[i].Term)
		}
	case "nepali":
		toks = tokenizeOffsets(normalizeDevanagari(text), opt.Lowercase, nil)
	case "cjk":
		toks = cjkTokenStream(text, opt.Lowercase)
	default:
		analyzerMu.RLock()
		a := analyzers[name]
		analyzerMu.RUnlock()
		if a == nil {
			// Unknown analyzer: New() rejects it; fall back to standard here
			// only for direct analyzeWith callers with unvalidated options.
			toks = tokenizeOffsets(text, opt.Lowercase, nil)
			break
		}
		if ta, ok := a.(interface{ AnalyzeTokens(string) []AnalyzedToken }); ok {
			// Composable AnalyzerSpec: positions/offsets preserved.
			toks = ta.AnalyzeTokens(text)
			break
		}
		terms := a.Analyze(text, nil)
		toks = make([]AnalyzedToken, len(terms))
		for i, t := range terms {
			toks[i] = AnalyzedToken{Term: t, Position: i}
		}
	}
	if search {
		toks = expandSynonyms(opt, toks)
	}
	return toks
}

// expandSynonyms adds same-position synonym tokens (per-field config plus the
// global registry). Expansions are themselves analyzed without synonyms.
func expandSynonyms(opt FieldOptions, toks []AnalyzedToken) []AnalyzedToken {
	if len(opt.Synonyms) == 0 && hasNoSynonyms() {
		return toks
	}
	analyzerMu.RLock()
	global := synonyms
	analyzerMu.RUnlock()
	out := make([]AnalyzedToken, 0, len(toks))
	for _, t := range toks {
		out = append(out, t)
		seen := map[string]bool{t.Term: true}
		var expansions []string
		if opt.Synonyms != nil {
			expansions = append(expansions, opt.Synonyms[t.Term]...)
			// bidirectional per-field lookup
			for k, vs := range opt.Synonyms {
				for _, v := range vs {
					if v == t.Term {
						expansions = append(expansions, k)
					}
				}
			}
		}
		expansions = append(expansions, global[t.Term]...)
		for _, e := range expansions {
			for _, et := range analyzeTokens(opt, e, false) {
				if !seen[et.Term] {
					seen[et.Term] = true
					out = append(out, AnalyzedToken{Term: et.Term, Position: t.Position, Start: t.Start, End: t.End})
				}
			}
		}
	}
	return out
}

// analyzeQueryTokens is analyzeTokens at query time (synonyms expanded).
func analyzeQueryTokens(opt FieldOptions, text string) []AnalyzedToken {
	return analyzeTokens(opt, text, true)
}

// analyzeWith returns index-time terms (no synonym expansion; synonyms are
// applied at query time so registration order does not matter).
func analyzeWith(opt FieldOptions, text string, dst []string) []string {
	dst = dst[:0]
	for _, t := range analyzeTokens(opt, text, false) {
		dst = append(dst, t.Term)
	}
	return dst
}

var stopwords = map[string]bool{
	"a": true, "an": true, "the": true, "and": true, "or": true, "but": true,
	"of": true, "to": true, "in": true, "on": true, "for": true, "with": true,
	"is": true, "are": true, "was": true, "were": true, "be": true, "been": true,
	"being": true, "am": true, "at": true, "by": true, "as": true, "it": true,
	"its": true, "this": true, "that": true, "these": true, "those": true,
	"i": true, "you": true, "he": true, "she": true, "we": true, "they": true,
	"me": true, "him": true, "her": true, "us": true, "them": true,
	"my": true, "your": true, "his": true, "our": true, "their": true,
	"if": true, "then": true, "than": true, "so": true, "such": true,
	"into": true, "over": true, "under": true, "about": true, "after": true,
	"before": true, "between": true, "through": true, "during": true,
	"each": true, "other": true, "some": true, "any": true, "no": true,
	"not": true, "only": true, "own": true, "same": true, "too": true,
	"very": true, "can": true, "will": true, "just": true, "should": true,
	"now": true, "do": true, "does": true, "did": true, "have": true,
	"has": true, "had": true, "from": true, "up": true, "down": true,
	"out": true, "off": true, "again": true, "once": true, "here": true,
	"there": true, "when": true, "where": true, "why": true, "how": true,
	"all": true, "both": true, "few": true, "more": true, "most": true,
	"nor": true, "s": true, "t": true,
}

func stopword(s string) bool { return stopwords[s] }

// simpleStem is retained for compatibility; it is the Porter stemmer.
func simpleStem(s string) string { return porterStem(s) }
func normalizeDevanagari(s string) string {
	return strings.NewReplacer("०", "0", "१", "1", "२", "2", "३", "3", "४", "4", "५", "5", "६", "6", "७", "7", "८", "8", "९", "9", "।", " ").Replace(s)
}
func cjkTokens(s string, dst []string) []string {
	dst = dst[:0]
	for _, t := range cjkTokenStream(s, true) {
		dst = append(dst, t.Term)
	}
	return dst
}

// cjkTokenStream emits unigrams+bigrams for CJK runs only; Latin/other words
// are tokenized normally. Bigrams share the position of their first char.
func cjkTokenStream(s string, lower bool) []AnalyzedToken {
	var out []AnalyzedToken
	pos := 0
	runes := []rune(s)
	// byte offset per rune index
	offsets := make([]int, len(runes)+1)
	{
		i := 0
		for idx := range s {
			offsets[i] = idx
			i++
		}
		offsets[len(runes)] = len(s)
	}
	for i := 0; i < len(runes); {
		if isCJKRune(runes[i]) {
			j := i
			for j < len(runes) && isCJKRune(runes[j]) {
				j++
			}
			for k := i; k < j; k++ {
				out = append(out, AnalyzedToken{Term: string(runes[k]), Position: pos, Start: offsets[k], End: offsets[k+1]})
				if k+1 < j {
					out = append(out, AnalyzedToken{Term: string(runes[k : k+2]), Position: pos, Start: offsets[k], End: offsets[k+2]})
				}
				pos++
			}
			i = j
			continue
		}
		// non-CJK segment up to next CJK rune
		j := i
		for j < len(runes) && !isCJKRune(runes[j]) {
			j++
		}
		seg := string(runes[i:j])
		for _, t := range tokenizeOffsets(seg, lower, nil) {
			t.Position += pos
			t.Start += offsets[i]
			t.End += offsets[i]
			out = append(out, t)
		}
		if n := len(tokenizeOffsets(seg, lower, nil)); n > 0 {
			pos += n
		}
		i = j
	}
	return out
}
func isSpace(r rune) bool { return r == ' ' || r == '\t' || r == '\n' || r == '\r' }

func compoundField(fields []string) string { return "__compound:" + strings.Join(fields, "+") }
func compoundValue(values []string) string { return strings.Join(values, "\x1f") }
func CompoundKey(fields []string, doc Document) string {
	vals := make([]string, 0, len(fields))
	for _, f := range fields {
		vals = append(vals, normalize(fmt.Sprint(doc[f]), true))
	}
	return compoundValue(vals)
}

func normalizeEmail(v string) string { return strings.ToLower(strings.TrimSpace(v)) }
func normalizePhone(v string) string {
	var b strings.Builder
	for _, r := range v {
		if r >= '0' && r <= '9' || r == '+' {
			b.WriteRune(r)
		}
	}
	return b.String()
}
func normalizeDomain(v string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	v = strings.TrimPrefix(v, "*.")
	return strings.TrimSuffix(v, ".")
}
func normalizeURL(v string) string {
	u, err := url.Parse(strings.TrimSpace(v))
	if err != nil {
		return strings.ToLower(v)
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	return u.String()
}

func ipToUint64(s string) (uint64, bool) {
	ip := net.ParseIP(strings.TrimSpace(s))
	if ip == nil {
		return 0, false
	}
	if v4 := ip.To4(); v4 != nil {
		return uint64(binary.BigEndian.Uint32(v4)), true
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(ip.String()))
	return h.Sum64(), true
}

func cosine(a, b []float64) float64 {
	var dot, na, nb float64
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}
func l2(a, b []float64) float64 {
	var s float64
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		d := a[i] - b[i]
		s += d * d
	}
	return -math.Sqrt(s)
}
func dot(a, b []float64) float64 {
	var s float64
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		s += a[i] * b[i]
	}
	return s
}

// BM25 returns the full BM25 contribution of term in field for doc id:
// idf * tf-norm * field boost, with the configured k1/b.
func (ix *Index) BM25(field, term string, id DocID) float64 {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	fi := ix.fields[field]
	if fi == nil {
		return 0
	}
	opt := ix.cfg.Schema.Fields[field]
	t := foldString(normalize(term, opt.Lowercase), opt.Lowercase)
	var df float64
	if b := fi.terms[t]; b != nil {
		if !b.Has(id) {
			return 0
		}
		df = float64(ix.countLiveLocked(b))
	} else if did := fi.termOne[t]; did != 0 {
		if did != id {
			return 0
		}
		df = 1
	} else if did, ok := fi.unique[t]; ok {
		if did != id {
			return 0
		}
		df = 1
	} else {
		return 0
	}
	n := float64(ix.countLiveLocked(ix.live))
	if df == 0 || n == 0 {
		return 0
	}
	avgdl := 1.0
	if docs := fi.exists.Count(); docs > 0 && fi.totalTokens > 0 {
		avgdl = float64(fi.totalTokens) / float64(docs)
	}
	k1, b := ix.bm25Params(field)
	idf := math.Log(1 + (n-df+0.5)/(df+0.5))
	return ix.fieldBoost(field) * idf * tfNormWith(fi, fi.extraTF[t], fi.positions[t], id, avgdl, k1, b)
}

// Highlight returns HTML-escaped fragments with <mark> around matched
// terms. The term argument may contain several space-separated terms.
func (ix *Index) Highlight(id, field, term string, size int) []Highlight {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	did, ok := ix.extToDoc[id]
	if !ok || ix.isDeletedOrExpiredLocked(did) {
		return nil
	}
	opt := ix.cfg.Schema.Fields[field]
	var terms []string
	for _, t := range analyzeQueryTokens(opt, term) {
		terms = append(terms, t.Term)
	}
	if len(terms) == 0 {
		terms = []string{foldString(normalize(term, opt.Lowercase), opt.Lowercase)}
	}
	text, _ := ix.docTextLocked(field, did)
	frags := highlightText(text, terms, size, 3)
	if len(frags) == 0 {
		return nil
	}
	return []Highlight{{Field: field, Fragments: frags}}
}
func (ix *Index) phraseBitmap(field, value string, slop int) *Bitmap {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	opt := ix.cfg.Schema.Fields[field]
	toks := analyzeTokens(opt, value, true)
	fi := ix.fields[field]
	if len(toks) == 0 || fi == nil {
		return NewBitmap()
	}
	terms := make([]string, len(toks))
	qpos := make([]int, len(toks))
	contiguous := true
	for i, t := range toks {
		terms[i] = t.Term
		qpos[i] = t.Position - toks[0].Position
		if qpos[i] != i {
			contiguous = false
		}
	}
	if slop == 0 && contiguous && len(terms) >= 2 && len(terms) <= 4 && opt.Phrase && fi.phrases != nil {
		key := strings.Join(terms, "\x1f")
		if did := fi.phraseOne[key]; did != 0 && !ix.deleted.Has(did) {
			b := NewBitmap()
			b.Add(did)
			return b
		}
		if b := fi.phrases[key]; b != nil {
			return b.Clone()
		}
		return NewBitmap()
	}
	best, bestCount := -1, int(^uint(0)>>1)
	for i, t := range terms {
		c := postingCount(fi.terms, fi.termOne, t)
		if c == 0 {
			if did, ok := fi.unique[t]; ok && did != 0 {
				c = 1
			} else {
				return NewBitmap()
			}
		}
		if c < bestCount {
			bestCount, best = c, i
		}
	}
	bm := postingClone(fi.terms, fi.termOne, terms[best], ix.nextDocID)
	if bm.Empty() {
		if did, ok := fi.unique[terms[best]]; ok {
			bm.Add(did)
		}
	}
	for i, t := range terms {
		if i == best {
			continue
		}
		other := postingBitmap(fi.terms, fi.termOne, t, ix.nextDocID)
		if other.Empty() {
			if did, ok := fi.unique[t]; ok {
				other.Add(did)
			}
		}
		bm = bm.AndInPlace(other)
		if bm.Empty() {
			return bm
		}
	}
	r := NewBitmap()
	bm.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		if ix.phraseMatchLocked(fi, opt, field, id, terms, qpos, slop) {
			r.Add(id)
		}
		return true
	})
	return r
}

// phraseMatchLocked checks total slop: the sum of extra gaps beyond the
// query's own position gaps must be <= slop.
func (ix *Index) phraseMatchLocked(fi *fieldIndex, opt FieldOptions, field string, id DocID, terms []string, qpos []int, slop int) bool {
	if slop < 0 {
		slop = 0
	}
	lists := make([][]uint32, len(terms))
	hasPositions := true
	for i, t := range terms {
		lists[i] = fi.positionsAt(t, id)
		if len(lists[i]) == 0 {
			hasPositions = false
			break
		}
	}
	if !hasPositions {
		// Positions are only stored for Phrase fields; verify from text.
		text, _ := ix.docTextLocked(field, id)
		toks := analyzeTokens(opt, text, false)
		byTerm := map[string][]uint32{}
		for _, t := range toks {
			byTerm[t.Term] = append(byTerm[t.Term], uint32(t.Position))
		}
		for i, t := range terms {
			lists[i] = byTerm[t]
			if len(lists[i]) == 0 {
				return false
			}
		}
	}
	var rec func(i int, prev uint32, used int) bool
	rec = func(i int, prev uint32, used int) bool {
		if i == len(terms) {
			return used <= slop
		}
		want := qpos[i] - qpos[i-1]
		for _, p := range lists[i] {
			if p <= prev {
				continue
			}
			gap := int(p-prev) - want
			if gap < 0 {
				gap = 0
			}
			if used+gap > slop {
				break
			}
			if rec(i+1, p, used+gap) {
				return true
			}
		}
		return false
	}
	for _, p0 := range lists[0] {
		if rec(1, p0, 0) {
			return true
		}
	}
	return len(terms) == 1
}

func positionsPhrase(fi *fieldIndex, id DocID, terms []string, slop int) bool {
	qpos := make([]int, len(terms))
	for i := range qpos {
		qpos[i] = i
	}
	lists := make([][]uint32, len(terms))
	for i, t := range terms {
		lists[i] = fi.positionsAt(t, id)
		if len(lists[i]) == 0 {
			return false
		}
	}
	var rec func(i int, prev uint32, used int) bool
	rec = func(i int, prev uint32, used int) bool {
		if i == len(terms) {
			return used <= slop
		}
		for _, p := range lists[i] {
			if p <= prev {
				continue
			}
			gap := int(p-prev) - 1
			if used+gap > slop {
				break
			}
			if rec(i+1, p, used+gap) {
				return true
			}
		}
		return false
	}
	if slop < 0 {
		slop = 0
	}
	for _, p0 := range lists[0] {
		if rec(1, p0, 0) {
			return true
		}
	}
	return len(terms) == 1
}

func (ix *Index) proximityBitmap(field string, terms []string, slop int, ordered bool) *Bitmap {
	if ordered {
		return ix.phraseBitmap(field, strings.Join(terms, " "), slop)
	}
	opt := ix.cfg.Schema.Fields[field]
	analyzed := make([]string, 0, len(terms))
	for _, t := range terms {
		for _, tok := range analyzeTokens(opt, t, true) {
			analyzed = append(analyzed, tok.Term)
		}
	}
	if len(analyzed) == 0 {
		return NewBitmap()
	}
	qs := make([]Query, len(analyzed))
	for i, t := range analyzed {
		qs[i] = rawTerm{field, t}
	}
	candidates := And(qs).eval(ix)
	if slop < 0 {
		slop = 0
	}
	r := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	fi := ix.fields[field]
	candidates.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		// Collect (position, termIndex) and find the smallest window
		// covering every term; span must be <= (n-1)+slop.
		type posTerm struct {
			pos  int
			term int
		}
		var pts []posTerm
		for ti, t := range analyzed {
			positions := []uint32(nil)
			if fi != nil {
				positions = fi.positionsAt(t, id)
			}
			if len(positions) == 0 {
				text, _ := ix.docTextLocked(field, id)
				for _, tok := range analyzeTokens(opt, text, false) {
					if tok.Term == t {
						positions = append(positions, uint32(tok.Position))
					}
				}
			}
			for _, p := range positions {
				pts = append(pts, posTerm{int(p), ti})
			}
		}
		sort.Slice(pts, func(i, j int) bool { return pts[i].pos < pts[j].pos })
		counts := make([]int, len(analyzed))
		have, left := 0, 0
		for right := range pts {
			if counts[pts[right].term] == 0 {
				have++
			}
			counts[pts[right].term]++
			for have == len(analyzed) {
				if pts[right].pos-pts[left].pos <= len(analyzed)-1+slop {
					r.Add(id)
					return true
				}
				counts[pts[left].term]--
				if counts[pts[left].term] == 0 {
					have--
				}
				left++
			}
		}
		return true
	})
	return r
}

func (ix *Index) cidrBitmap(field, value string) *Bitmap {
	ip, netw, err := net.ParseCIDR(value)
	r := NewBitmap()
	if err != nil {
		return r
	}
	base4 := ip.To4()
	if base4 == nil {
		// IPv6: match dictionary terms / stored values that parse as IPs
		// inside the network.
		terms := ix.dictTermsMatching(field, func(t string) bool {
			parsed := net.ParseIP(t)
			return parsed != nil && netw.Contains(parsed)
		}, 100000)
		ix.mu.RLock()
		defer ix.mu.RUnlock()
		fi := ix.fields[field]
		if fi != nil {
			for _, t := range terms {
				r = ix.addTermPostingsLocked(fi, t, r)
			}
		}
		for i := 0; i < ix.stringColumnLen(field); i++ {
			id := DocID(i)
			if id == 0 || ix.isDeletedOrExpiredLocked(id) {
				continue
			}
			if v, _ := ix.stringValue(field, id); v != "" {
				if parsed := net.ParseIP(strings.TrimSpace(v)); parsed != nil && netw.Contains(parsed) {
					r.Add(id)
				}
			}
		}
		return r
	}
	ones, bits := netw.Mask.Size()
	if bits != 32 {
		return r
	}
	base := binary.BigEndian.Uint32(base4)
	var mask uint32
	if ones == 0 {
		mask = 0
	} else {
		mask = ^uint32(0) << uint(32-ones)
	}
	lo := base & mask
	hi := lo | ^mask
	ix.mu.Lock()
	defer ix.mu.Unlock()
	pairs := ix.sortedIPv4Locked(field)
	if len(pairs) == 0 {
		return r
	}
	start := sort.Search(len(pairs), func(i int) bool { return pairs[i].v >= lo })
	end := sort.Search(len(pairs), func(i int) bool { return pairs[i].v > hi })
	if end < start {
		end = start
	}
	r = NewBitmapCap(ix.nextDocID)
	for _, p := range pairs[start:end] {
		if !ix.isDeletedOrExpiredLocked(p.id) {
			r.Add(p.id)
		}
	}
	return r
}
func parseCIDR6(value string) bool {
	ip, _, err := net.ParseCIDR(value)
	return err == nil && ip.To4() == nil
}

func (ix *Index) domainWildcardBitmap(field, pattern string) *Bitmap {
	suffix := normalizeDomain(pattern)
	ix.mu.RLock()
	fi := ix.fields[field]
	if fi != nil {
		if did := fi.suffixOne[suffix]; did != 0 && !ix.isDeletedOrExpiredLocked(did) {
			r := NewBitmap()
			r.Add(did)
			ix.mu.RUnlock()
			return r
		}
		if b := fi.suffix[suffix]; b != nil {
			b = b.Clone()
			ix.mu.RUnlock()
			return b
		}
	}
	ix.mu.RUnlock()
	// No suffix postings (Normalize:"domain" not set): dictionary scan.
	if bm := ix.dictPatternBitmap(field, func(t string) bool {
		d := normalizeDomain(t)
		return d == suffix || strings.HasSuffix(d, "."+suffix)
	}, 10000); !bm.Empty() {
		return bm
	}
	r := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	for i := 0; i < ix.stringColumnLen(field); i++ {
		id := DocID(i)
		s, _ := ix.stringValue(field, id)
		if id == 0 || s == "" {
			continue
		}
		d := normalizeDomain(s)
		if d == suffix || strings.HasSuffix(d, "."+suffix) {
			r.Add(id)
		}
	}
	return r
}
func (ix *Index) vectorBitmap(field string, q []float64, k int, metric string, filter Query) *Bitmap {
	if k <= 0 {
		k = 10
	}
	var allowed *Bitmap
	if filter != nil {
		allowed = filter.eval(ix)
	}
	top := make([]scoredDoc, 0, min(k, 1024))
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	for id, v := range ix.vectors[field] {
		if allowed != nil && !allowed.Has(id) {
			continue
		}
		if ix.isDeletedOrExpiredLocked(id) {
			continue
		}
		var sc float64
		switch metric {
		case "l2":
			sc = l2(q, v)
		case "dot":
			sc = dot(q, v)
		default:
			sc = cosine(q, v)
		}
		candidate := scoredDoc{id: id, score: sc}
		if len(top) < k {
			top = globalTopKPush(top, candidate)
		} else if globalRankBetter(candidate, top[0]) {
			globalTopKReplaceWorst(top, candidate)
		}
	}
	r := NewBitmapCap(ix.nextDocID)
	for _, p := range top {
		r.Add(p.id)
	}
	return r
}

// TruncateWAL truncates the WAL only when a durable snapshot covers the
// current sequence (guarded; see TruncateWALGuarded). It refuses rather
// than silently discarding un-snapshotted writes.
func (ix *Index) TruncateWAL() error {
	return ix.TruncateWALGuarded(0)
}
func openTrunc(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND, 0644)
}

type ShardSet struct{ shards []*Index }

func NewShardSet(shards ...*Index) *ShardSet { return &ShardSet{shards: shards} }
func (s *ShardSet) Search(req SearchRequest) Result {
	out := Result{}
	limit := req.Limit
	if limit <= 0 {
		limit = 20
	}
	shardReq := req
	shardReq.Offset = 0
	shardReq.Limit = req.Offset + limit
	facetCounts := map[string]map[string]*FacetBucket{}
	for _, ix := range s.shards {
		r := ix.Search(shardReq)
		if r.Total > 0 {
			out.Total += r.Total
		}
		out.Hits = append(out.Hits, r.Hits...)
		for name, buckets := range r.Facets {
			if facetCounts[name] == nil {
				facetCounts[name] = map[string]*FacetBucket{}
			}
			for _, b := range buckets {
				if cur := facetCounts[name][b.Value]; cur != nil {
					cur.Count += b.Count
				} else {
					cp := b
					facetCounts[name][b.Value] = &cp
				}
			}
		}
	}
	sort.SliceStable(out.Hits, func(i, j int) bool {
		if out.Hits[i].Score != out.Hits[j].Score {
			return out.Hits[i].Score > out.Hits[j].Score
		}
		return out.Hits[i].DocID < out.Hits[j].DocID
	})
	from := req.Offset
	if from > len(out.Hits) {
		from = len(out.Hits)
	}
	to := from + limit
	if to > len(out.Hits) {
		to = len(out.Hits)
	}
	out.Hits = out.Hits[from:to]
	if len(facetCounts) > 0 {
		out.Facets = map[string][]FacetBucket{}
		for name, m := range facetCounts {
			buckets := make([]FacetBucket, 0, len(m))
			for _, b := range m {
				buckets = append(buckets, *b)
			}
			sortBuckets(buckets, req.FacetOptions[name].Order)
			out.Facets[name] = buckets
		}
	}
	return out
}

func (s *ShardSet) Upsert(id string, doc Document) error {
	if len(s.shards) == 0 {
		return nil
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return s.shards[int(h.Sum32())%len(s.shards)].Upsert(id, doc)
}

type ReplicaSet struct {
	primary  *Index
	replicas []*Index
}

func NewReplicaSet(primary *Index, replicas ...*Index) *ReplicaSet {
	return &ReplicaSet{primary: primary, replicas: replicas}
}
func (r *ReplicaSet) Upsert(id string, doc Document) error {
	if err := r.primary.Upsert(id, doc); err != nil {
		return err
	}
	var errs []error
	for _, rep := range r.replicas {
		if err := rep.Upsert(id, doc); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
func (r *ReplicaSet) Delete(id string) error {
	if err := r.primary.Delete(id); err != nil {
		return err
	}
	var errs []error
	for _, rep := range r.replicas {
		if err := rep.Delete(id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func sleepUntil(t time.Time) {
	if d := time.Until(t); d > 0 {
		time.Sleep(d)
	}
}
