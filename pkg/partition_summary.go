package lookupx

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash/fnv"
	"unicode/utf8"
)

// PartitionSummary is a conservative membership filter. A negative result can
// skip a partition; a positive result always runs the normal query. Missing or
// incompatible summaries fall back to searching, preserving old catalogs.
type PartitionSummary struct {
	RankFields  []string                    `json:"rank_fields,omitempty"`
	Frequencies map[string]fieldFrequencies `json:"frequencies,omitempty"`
	Prefixes    map[string][]byte           `json:"prefixes,omitempty"`
	Bounds      map[string][2]float64       `json:"bounds,omitempty"`
	Schema      string                      `json:"schema"`
	Fields      map[string][]byte           `json:"fields"`
	Terms       int                         `json:"terms,omitempty"`
	TermsKnown  bool                        `json:"terms_known,omitempty"`
	// FuzzyLengths is a bitmask (bit i set for rune length i, bit 63 for 63
	// or more) of fuzzy-candidate term lengths present per field. A fuzzy
	// query whose word length has no bit within the edit distance of any
	// present length cannot match this partition.
	FuzzyLengths map[string]uint64 `json:"fuzzy_lengths,omitempty"`
}

func lengthBit(n int) uint64 {
	if n > 63 {
		n = 63
	}
	if n < 0 {
		n = 0
	}
	return 1 << uint(n)
}

// fuzzyLengthMayMatch reports whether a field's recorded term lengths could
// contain a candidate within dist of n. A missing or unknown mask means the
// summary carries no fuzzy information, so it must not prune.
func (s *PartitionSummary) fuzzyLengthMayMatch(field string, n, dist int) bool {
	mask, ok := s.FuzzyLengths[field]
	if !ok {
		return true
	}
	lo, hi := n-dist, n+dist
	if lo < 0 {
		lo = 0
	}
	for l := lo; l <= hi; l++ {
		if mask&lengthBit(l) != 0 {
			return true
		}
	}
	return hi >= 63 && mask&lengthBit(63) != 0
}

func summarySchema(cfg Config) string {
	b, _ := json.Marshal(cfg.Schema)
	s := sha256.Sum256(b)
	return stringHex(s[:])
}
func stringHex(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[2*i] = digits[v>>4]
		out[2*i+1] = digits[v&15]
	}
	return string(out)
}
func bloomHashes(s string) (uint64, uint64) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	a := h.Sum64()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], a)
	_, _ = h.Write(b[:])
	return a, h.Sum64() | 1
}

// Twelve bits per key and seven probes give a target false-positive
// probability below 0.5%. Omit a filter that exceeds the per-field budget
// instead of emitting a saturated filter.
func summaryFilter(n int) []byte {
	if n > (8<<20)*8/12 {
		return nil
	}
	return make([]byte, (n*12+7)/8+64)
}
func bloomAdd(bits []byte, s string) {
	if len(bits) == 0 {
		return
	}
	a, b := bloomHashes(s)
	n := uint64(len(bits) * 8)
	for i := uint64(0); i < 7; i++ {
		p := (a + i*b) % n
		bits[p/8] |= 1 << (p % 8)
	}
}
func bloomHas(bits []byte, s string) bool {
	if len(bits) == 0 {
		return true
	}
	a, b := bloomHashes(s)
	n := uint64(len(bits) * 8)
	for i := uint64(0); i < 7; i++ {
		p := (a + i*b) % n
		if bits[p/8]&(1<<(p%8)) == 0 {
			return false
		}
	}
	return true
}
func (ix *Index) partitionSummaryLocked() *PartitionSummary {
	s := &PartitionSummary{Schema: summarySchema(ix.cfg), Fields: make(map[string][]byte), TermsKnown: true, Prefixes: map[string][]byte{}, Bounds: map[string][2]float64{}}
	if !ix.hasTTL {
		s.RankFields = ix.globalTermFields(GlobalTerm{})
		s.Frequencies = make(map[string]fieldFrequencies)
	}
	for name, exists := range ix.numericExists {
		vals := ix.numericDense[name]
		var bounds [2]float64
		first := true
		exists.Each(func(id DocID) bool {
			if int(id) < len(vals) {
				v := vals[id]
				if first || v < bounds[0] {
					bounds[0] = v
				}
				if first || v > bounds[1] {
					bounds[1] = v
				}
				first = false
			}
			return true
		})
		if !first {
			s.Bounds[name] = bounds
		}
	}
	for name, fi := range ix.fields {
		opt := ix.cfg.Schema.Fields[name]
		if opt.IndexAlias != "" {
			continue
		}
		if opt.Kind != FieldKeyword && opt.Kind != FieldText && opt.Kind != FieldBool {
			continue
		}
		n := len(fi.terms) + len(fi.termOne) + len(fi.unique)
		s.Terms += n
		if !ix.hasTTL {
			s.Frequencies[name] = ix.summarizeField(fi, n)
		}
		bits := summaryFilter(n)
		for term := range fi.terms {
			bloomAdd(bits, term)
		}
		for term := range fi.termOne {
			bloomAdd(bits, term)
		}
		for term := range fi.unique {
			bloomAdd(bits, term)
		}
		s.Fields[name] = bits
		if opt.Prefix && opt.MinPrefix <= 1 && opt.MaxPrefix <= 0 && !(opt.Kind == FieldText && opt.Lookup) {
			prefixes := summaryFilter(len(fi.prefix) + len(fi.prefixOne))
			for p := range fi.prefix {
				bloomAdd(prefixes, p)
			}
			for p := range fi.prefixOne {
				bloomAdd(prefixes, p)
			}
			s.Prefixes[name] = prefixes
		}
		if opt.Fuzzy && len(fi.fuzzyTerms) > 0 {
			if s.FuzzyLengths == nil {
				s.FuzzyLengths = make(map[string]uint64, len(ix.fields))
			}
			var mask uint64
			for length := range fi.fuzzyTerms {
				mask |= lengthBit(length)
			}
			s.FuzzyLengths[name] = mask
		}
	}
	return s
}
func (s *PartitionSummary) mayMatch(q Query, cfg Config) bool {
	if s == nil || s.Schema != summarySchema(cfg) {
		return true
	}
	return s.match(q, cfg)
}
func (s *PartitionSummary) term(field, value string, cfg Config) bool {
	if alias := cfg.Schema.Fields[field].IndexAlias; alias != "" {
		field = alias
	}
	terms := analyzedTermsForField(cfg.Schema.Fields[field], value)
	if len(terms) == 0 {
		return false
	}
	if stats, ok := s.Frequencies[field]; ok && stats.Complete {
		for _, term := range terms {
			if stats.Counts[term] != 0 {
				return true
			}
		}
		return false
	}
	bits, ok := s.Fields[field]
	if !ok {
		return true
	}
	for _, term := range terms {
		if bloomHas(bits, term) {
			return true
		}
	}
	return false
}
func (s *PartitionSummary) match(q Query, cfg Config) bool {
	switch x := q.(type) {
	case Prefix:
		return s.prefix(x.Field, x.Value, cfg)
	case Range:
		bounds, ok := s.Bounds[x.Field]
		if !ok {
			return true
		}
		lo, hasLo, inclLo := boundFloat(x.GTE, x.GT, true)
		hi, hasHi, inclHi := boundFloat(x.LTE, x.LT, false)
		return (!hasLo || bounds[1] > lo || inclLo && bounds[1] == lo) && (!hasHi || bounds[0] < hi || inclHi && bounds[0] == hi)
	case Term:
		return s.term(x.Field, x.Value, cfg)
	case *Term:
		if x != nil {
			return s.term(x.Field, x.Value, cfg)
		}
	case Terms:
		for _, v := range x.Values {
			if s.term(x.Field, v, cfg) {
				return true
			}
		}
		return false
	case And:
		for _, v := range x {
			if !s.match(v, cfg) {
				return false
			}
		}
		return true
	case Or:
		for _, v := range x {
			if s.match(v, cfg) {
				return true
			}
		}
		return false
	case Bool:
		for _, v := range x.Must {
			if !s.match(v, cfg) {
				return false
			}
		}
		for _, v := range x.Filter {
			if !s.match(v, cfg) {
				return false
			}
		}
		required := x.MinShouldMatch
		if required == 0 && len(x.Must) == 0 && len(x.Filter) == 0 && len(x.Should) > 0 {
			required = 1
		}
		possible := 0
		for _, v := range x.Should {
			if s.match(v, cfg) {
				possible++
			}
		}
		return possible >= required
	case GlobalTerm:
		fields := x.Fields
		if len(fields) == 0 {
			for name, opt := range cfg.Schema.Fields {
				if opt.TermSearch {
					fields = append(fields, name)
				}
			}
		}
		if len(fields) == 0 {
			return true
		}
		for _, word := range x.Words {
			possible := false
			n := utf8.RuneCountInString(word)
			for _, field := range fields {
				if s.term(field, word, cfg) || cfg.Schema.Fields[field].Prefix && s.prefix(field, word, cfg) {
					possible = true
					break
				}
				if x.Fuzzy && cfg.Schema.Fields[field].Fuzzy && s.fuzzyLengthMayMatch(field, n, 1) {
					possible = true
					break
				}
			}
			if !possible {
				return false
			}
		}
		return true
	case latestPerGroupQuery:
		return s.match(x.Candidate, cfg)
	case partitionLatestQuery:
		return s.match(x.rule.Candidate, cfg)
	}
	return true
}

func (s *PartitionSummary) prefix(field, value string, cfg Config) bool {
	opt := cfg.Schema.Fields[field]
	if opt.IndexAlias != "" {
		field = opt.IndexAlias
	}
	return bloomHas(s.Prefixes[field], normalize(value, opt.Lowercase))
}

// Small dictionaries double as exact membership filters. For larger fields,
// negative Bloom probes still supply an exact document frequency of zero.
type fieldFrequencies struct {
	Docs     int               `json:"docs"`
	Tokens   uint64            `json:"tokens"`
	Complete bool              `json:"complete,omitempty"`
	Counts   map[string]uint64 `json:"counts,omitempty"`
}

func (ix *Index) summarizeField(fi *fieldIndex, n int) fieldFrequencies {
	f := fieldFrequencies{Docs: fi.exists.Count(), Tokens: fi.totalTokens}
	if n > 4096 {
		return f
	}
	f.Counts = make(map[string]uint64, n)
	bytes := 0
	add := func(k string, count int) bool {
		bytes += len(k)
		if bytes > 128<<10 || !utf8.ValidString(k) {
			f.Counts = nil
			return false
		}
		if count > 0 {
			f.Counts[k] = uint64(count)
		}
		return true
	}
	for k, b := range fi.terms {
		if !add(k, ix.countLiveLocked(b)) {
			return f
		}
	}
	for _, m := range []map[string]DocID{fi.unique, fi.termOne} {
		for k, id := range m {
			if ix.live.Has(id) && !add(k, 1) {
				return f
			}
		}
	}
	f.Complete = true
	return f
}

// Check coverage before adding anything. Old summaries, TTL and unknown
// frequencies must use the same live-index statistics as before. A fuzzy
// query only forces a partition open for fields whose length-bucketed terms
// could plausibly match and whose dictionary isn't small enough to resolve
// directly from Counts below.
func (c *scoreCorpus) observeSummary(m PersistentManifest, schema string, cfg Config, q GlobalTerm) bool {
	s := m.Summary
	if s == nil || s.Schema != schema || len(s.Frequencies) == 0 {
		return false
	}
	fields := q.Fields
	if len(fields) == 0 {
		fields = s.RankFields
	}
	for _, name := range fields {
		field := name
		if a := cfg.Schema.Fields[field].IndexAlias; a != "" {
			field = a
		}
		f, ok := s.Frequencies[field]
		if !ok {
			return false
		}
		if f.Complete {
			continue
		}
		fuzzy := q.Fuzzy && cfg.Schema.Fields[name].Fuzzy
		for _, word := range q.Words {
			if s.term(name, word, cfg) {
				return false
			}
			if fuzzy && s.fuzzyLengthMayMatch(field, utf8.RuneCountInString(word), 1) {
				return false
			}
		}
	}
	c.n += float64(m.Docs)
	for _, name := range fields {
		field := name
		if a := cfg.Schema.Fields[field].IndexAlias; a != "" {
			field = a
		}
		f := s.Frequencies[field]
		l := c.lengths[name]
		l.docs += f.Docs
		l.tokens += f.Tokens
		c.lengths[name] = l
		if len(f.Counts) == 0 {
			continue
		}
		fuzzy := q.Fuzzy && cfg.Schema.Fields[name].Fuzzy
		seen := map[string]bool{}
		for _, word := range q.Words {
			for _, t := range analyzedTermsForField(cfg.Schema.Fields[name], word) {
				if !seen[t] {
					c.df[scoreTerm{name, t}] += int(f.Counts[t])
					seen[t] = true
				}
				if !fuzzy {
					continue
				}
				n := utf8.RuneCountInString(t)
				for key, count := range f.Counts {
					if seen[key] || abs(n-utf8.RuneCountInString(key)) > 1 {
						continue
					}
					if levenshtein(key, t, 1) <= 1 {
						c.df[scoreTerm{name, key}] += int(count)
						seen[key] = true
					}
				}
			}
		}
	}
	return true
}
