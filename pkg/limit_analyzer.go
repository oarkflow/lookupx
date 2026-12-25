package lookupx

import (
	"fmt"
	"html"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ---------------------------------------------------------------------------
// Composable analyzer pipeline (Elasticsearch-style):
//
//	AnalyzerSpec{CharFilters, Tokenizer, TokenFilters}
//
// An AnalyzerSpec implements the Analyzer interface, so it registers through
// the existing registry and is usable anywhere an analyzer name is accepted
// (FieldOptions.Analyzer / SearchAnalyzer, BCL `analyzer "..."`):
//
//	spec := lookupx.AnalyzerSpec{
//	    CharFilters:  []lookupx.CharFilterSpec{{Type: "html_strip"}},
//	    Tokenizer:    lookupx.TokenizerSpec{Type: "standard"},
//	    TokenFilters: []lookupx.TokenFilterSpec{
//	        {Type: "lowercase"}, {Type: "stop"}, {Type: "stem", Language: "spanish"},
//	    },
//	}
//	if err := lookupx.RegisterAnalyzerSpec("my_es", spec); err != nil { ... }
//	// or: lookupx.RegisterAnalyzer("my_es", spec)
//
// Positions (incl. stopword gaps and same-position synonym/shingle/phonetic
// expansions) and byte offsets into the ORIGINAL text are preserved through
// char filters via an offset map. Note: the RowWriter hot path calls
// Analyzer.Analyze (terms only) — see integrator note in the delivery report;
// analyzeTokens uses AnalyzeTokens when the analyzer provides it.
// ---------------------------------------------------------------------------

// CharFilterSpec is one character filter. Type: "html_strip" | "mapping".
// Mapping uses Mappings (longest match wins) and/or Rules of the form
// "from => to".
type CharFilterSpec struct {
	Type     string            `json:"type"`
	Mappings map[string]string `json:"mappings,omitempty"`
	Rules    []string          `json:"rules,omitempty"`
}

// TokenizerSpec selects the tokenizer. Type: "standard" (default) |
// "whitespace" | "keyword" | "ngram" | "edge_ngram" | "path_hierarchy".
// MinGram/MaxGram bound ngram/edge_ngram (defaults 1/2 and 1/… edge uses
// MinGram..MaxGram, MaxGram<=0 means full token). Delimiter is for
// path_hierarchy (default "/"). TokenChars for ngram/edge_ngram:
// "letter","digit","whitespace","punctuation","symbol" (default letter+digit).
type TokenizerSpec struct {
	Type       string   `json:"type,omitempty"`
	MinGram    int      `json:"min_gram,omitempty"`
	MaxGram    int      `json:"max_gram,omitempty"`
	Delimiter  string   `json:"delimiter,omitempty"`
	TokenChars []string `json:"token_chars,omitempty"`
}

// TokenFilterSpec is one token filter. Type: "lowercase" | "uppercase" |
// "stop" | "stem" | "porter_stem" | "snowball" | "asciifolding" |
// "transliteration" | "synonym" | "shingle" | "truncate" | "length" |
// "unique" | "reverse" | "phonetic" | "trim".
//
//   - stop: Stopwords, or Language for a built-in list (english, spanish,
//     french, german, portuguese, italian, dutch, russian).
//   - stem/snowball: Language (english default; spanish, french, german,
//     portuguese, italian, dutch, russian — see limit_analyzer_stem.go for
//     completeness notes).
//   - synonym: Synonyms map and/or Rules ("a, b" equivalence, "a => b, c").
//     Expansions are same-position.
//   - shingle: Min/Max shingle size (default 2/2), Separator (default " "),
//     OutputUnigrams (default true).
//   - truncate: Length (runes). length: Min/Max rune length (0 = unbounded).
//   - unique: OnlyOnSamePosition restricts dedupe to one position.
//   - phonetic: Encoder "metaphone" (default) | "soundex"; Replace
//     (default true) — false keeps the original and adds the code at the
//     same position.
//   - asciifolding/transliteration: PreserveOriginal adds the unfolded
//     token at the same position.
type TokenFilterSpec struct {
	Type               string              `json:"type"`
	Language           string              `json:"language,omitempty"`
	Stopwords          []string            `json:"stopwords,omitempty"`
	Synonyms           map[string][]string `json:"synonyms,omitempty"`
	Rules              []string            `json:"rules,omitempty"`
	Min                int                 `json:"min,omitempty"`
	Max                int                 `json:"max,omitempty"`
	Length             int                 `json:"length,omitempty"`
	Separator          string              `json:"separator,omitempty"`
	OutputUnigrams     *bool               `json:"output_unigrams,omitempty"`
	Encoder            string              `json:"encoder,omitempty"`
	Replace            *bool               `json:"replace,omitempty"`
	PreserveOriginal   bool                `json:"preserve_original,omitempty"`
	OnlyOnSamePosition bool                `json:"only_on_same_position,omitempty"`
}

// AnalyzerSpec is a composable analyzer definition.
type AnalyzerSpec struct {
	CharFilters  []CharFilterSpec  `json:"char_filters,omitempty"`
	Tokenizer    TokenizerSpec     `json:"tokenizer,omitempty"`
	TokenFilters []TokenFilterSpec `json:"token_filters,omitempty"`
}

var stemLanguages = map[string]bool{
	"": true, "english": true, "porter": true, "spanish": true, "french": true,
	"german": true, "portuguese": true, "italian": true, "dutch": true, "russian": true,
	"es": true, "fr": true, "de": true, "pt": true, "it": true, "nl": true, "ru": true, "en": true,
}

// Validate reports unknown filter/tokenizer types and bad parameters.
func (s AnalyzerSpec) Validate() error {
	for _, cf := range s.CharFilters {
		switch cf.Type {
		case "html_strip":
		case "mapping":
			if len(cf.Mappings) == 0 && len(cf.Rules) == 0 {
				return fmt.Errorf("lookupx: mapping char filter needs mappings or rules")
			}
			for _, r := range cf.Rules {
				if !strings.Contains(r, "=>") {
					return fmt.Errorf("lookupx: mapping rule %q must be \"from => to\"", r)
				}
			}
		default:
			return fmt.Errorf("lookupx: unknown char filter %q", cf.Type)
		}
	}
	switch s.Tokenizer.Type {
	case "", "standard", "whitespace", "keyword", "ngram", "edge_ngram", "path_hierarchy":
	default:
		return fmt.Errorf("lookupx: unknown tokenizer %q", s.Tokenizer.Type)
	}
	if s.Tokenizer.MinGram < 0 || s.Tokenizer.MaxGram < 0 ||
		s.Tokenizer.MaxGram > 0 && s.Tokenizer.MinGram > s.Tokenizer.MaxGram {
		return fmt.Errorf("lookupx: invalid tokenizer gram bounds %d/%d", s.Tokenizer.MinGram, s.Tokenizer.MaxGram)
	}
	for _, tf := range s.TokenFilters {
		switch tf.Type {
		case "lowercase", "uppercase", "asciifolding", "transliteration", "unique", "reverse", "trim":
		case "stop":
			if tf.Language != "" && builtinStopwords(tf.Language) == nil {
				return fmt.Errorf("lookupx: no built-in stopwords for language %q", tf.Language)
			}
		case "stem", "porter_stem", "snowball":
			if !stemLanguages[strings.ToLower(tf.Language)] {
				return fmt.Errorf("lookupx: unknown stemmer language %q", tf.Language)
			}
		case "synonym":
			if len(tf.Synonyms) == 0 && len(tf.Rules) == 0 {
				return fmt.Errorf("lookupx: synonym filter needs synonyms or rules")
			}
		case "shingle":
			if tf.Min < 0 || tf.Max < 0 || tf.Max > 0 && tf.Min > tf.Max {
				return fmt.Errorf("lookupx: invalid shingle bounds %d/%d", tf.Min, tf.Max)
			}
		case "truncate":
			if tf.Length <= 0 {
				return fmt.Errorf("lookupx: truncate filter needs length > 0")
			}
		case "length":
			if tf.Min < 0 || tf.Max < 0 || tf.Max > 0 && tf.Min > tf.Max {
				return fmt.Errorf("lookupx: invalid length bounds %d/%d", tf.Min, tf.Max)
			}
		case "phonetic":
			switch strings.ToLower(tf.Encoder) {
			case "", "metaphone", "soundex":
			default:
				return fmt.Errorf("lookupx: unknown phonetic encoder %q (have metaphone, soundex)", tf.Encoder)
			}
		default:
			return fmt.Errorf("lookupx: unknown token filter %q", tf.Type)
		}
	}
	return nil
}

// RegisterAnalyzerSpec validates and registers a composable analyzer under
// name, usable as FieldOptions.Analyzer/SearchAnalyzer.
func RegisterAnalyzerSpec(name string, spec AnalyzerSpec) error {
	if name == "" {
		return fmt.Errorf("lookupx: analyzer name must not be empty")
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	RegisterAnalyzer(name, spec)
	return nil
}

// Analyze implements Analyzer (terms only, in stream order).
func (s AnalyzerSpec) Analyze(text string, dst []string) []string {
	dst = dst[:0]
	for _, t := range s.AnalyzeTokens(text) {
		dst = append(dst, t.Term)
	}
	return dst
}

// AnalyzeTokens runs char filters -> tokenizer -> token filters, preserving
// positions and original-text byte offsets.
func (s AnalyzerSpec) AnalyzeTokens(text string) []AnalyzedToken {
	mt := mappedText{text: text}
	for _, cf := range s.CharFilters {
		mt = applyCharFilter(cf, mt)
	}
	toks := tokenizeSpec(s.Tokenizer, mt)
	for _, tf := range s.TokenFilters {
		toks = applyTokenFilter(tf, toks)
	}
	return toks
}

// --- char filters with offset mapping --------------------------------------

// mappedText is transformed text plus, for each byte index (and the final
// end position), the corresponding byte offset in the original text.
type mappedText struct {
	text string
	off  []int // per-byte original start offset (+ final end); nil = identity
	end  []int // per-byte original end offset
}

func (m mappedText) offset(i int) int {
	if m.off == nil {
		return i
	}
	if i >= len(m.off) {
		return m.off[len(m.off)-1]
	}
	return m.off[i]
}

// offsetEnd maps an exclusive end index to the original offset just past
// the last included byte (so dropped markup after a token is excluded).
func (m mappedText) offsetEnd(i int) int {
	if m.end == nil {
		return i
	}
	if i <= 0 {
		return m.offset(0)
	}
	if i-1 >= len(m.end) {
		return m.end[len(m.end)-1]
	}
	return m.end[i-1]
}

type mappedBuilder struct {
	b   strings.Builder
	off []int
	end []int
}

func (mb *mappedBuilder) write(s string, origStart, origEnd int) {
	// Map each output byte linearly onto [origStart, origEnd).
	for i := 0; i < len(s); i++ {
		o, e := origStart, origEnd
		if len(s) > 1 && origEnd > origStart {
			o = origStart + (origEnd-origStart)*i/len(s)
			e = origStart + (origEnd-origStart)*(i+1)/len(s)
		}
		mb.off = append(mb.off, o)
		mb.end = append(mb.end, e)
	}
	mb.b.WriteString(s)
}

func (mb *mappedBuilder) finish(origEnd int) mappedText {
	mb.off = append(mb.off, origEnd)
	return mappedText{text: mb.b.String(), off: mb.off, end: mb.end}
}

func applyCharFilter(cf CharFilterSpec, in mappedText) mappedText {
	switch cf.Type {
	case "html_strip":
		return htmlStrip(in)
	case "mapping":
		return mappingFilter(cf, in)
	}
	return in
}

// htmlStrip removes tags (replaced by nothing; block boundaries become a
// space so words don't fuse) and decodes HTML entities.
func htmlStrip(in mappedText) mappedText {
	s := in.text
	var mb mappedBuilder
	i := 0
	for i < len(s) {
		switch {
		case s[i] == '<':
			end := strings.IndexByte(s[i:], '>')
			if end < 0 {
				// Unterminated '<': keep the rest literally.
				mb.write(s[i:], in.offset(i), in.offset(len(s)))
				i = len(s)
				continue
			}
			tag := s[i : i+end+1]
			// Comments / script / style bodies are dropped wholesale by
			// callers' expectations in ES html_strip; here we drop the
			// tag and, for block-ish tags, emit one space.
			name := strings.Trim(tag, "<>/ ")
			if j := strings.IndexAny(name, " \t"); j >= 0 {
				name = name[:j]
			}
			switch strings.ToLower(name) {
			case "p", "div", "br", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article":
				mb.write(" ", in.offset(i), in.offset(i+end+1))
			}
			i += end + 1
		case s[i] == '&':
			semi := strings.IndexByte(s[i:], ';')
			if semi > 0 && semi <= 10 {
				ent := s[i : i+semi+1]
				dec := html.UnescapeString(ent)
				if dec != ent {
					mb.write(dec, in.offset(i), in.offset(i+semi+1))
					i += semi + 1
					continue
				}
			}
			mb.write("&", in.offset(i), in.offset(i+1))
			i++
		default:
			_, size := utf8.DecodeRuneInString(s[i:])
			mb.write(s[i:i+size], in.offset(i), in.offset(i+size))
			i += size
		}
	}
	return mb.finish(in.offset(len(s)))
}

func mappingFilter(cf CharFilterSpec, in mappedText) mappedText {
	mappings := map[string]string{}
	for k, v := range cf.Mappings {
		mappings[k] = v
	}
	for _, r := range cf.Rules {
		from, to, ok := strings.Cut(r, "=>")
		if ok {
			mappings[strings.TrimSpace(from)] = strings.TrimSpace(to)
		}
	}
	keys := make([]string, 0, len(mappings))
	for k := range mappings {
		if k != "" {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return len(keys[i]) > len(keys[j]) }) // longest first
	s := in.text
	var mb mappedBuilder
	i := 0
	for i < len(s) {
		matched := false
		for _, k := range keys {
			if strings.HasPrefix(s[i:], k) {
				mb.write(mappings[k], in.offset(i), in.offset(i+len(k)))
				i += len(k)
				matched = true
				break
			}
		}
		if !matched {
			_, size := utf8.DecodeRuneInString(s[i:])
			mb.write(s[i:i+size], in.offset(i), in.offset(i+size))
			i += size
		}
	}
	return mb.finish(in.offset(len(s)))
}

// --- tokenizers -------------------------------------------------------------

// rawStandardTokens is the standard tokenizer WITHOUT folding/lowercasing
// (those are token filters in a composable pipeline). Token runes include
// combining marks so Devanagari/accented words stay whole; decimals and
// intra-word apostrophes stay together, hyphens split.
func rawStandardTokens(mt mappedText) []AnalyzedToken {
	s := mt.text
	var toks []AnalyzedToken
	pos, start := 0, -1
	prevDigit, prevLetter := false, false
	flush := func(end int) {
		if start >= 0 {
			term := strings.Trim(s[start:end], "_")
			term = strings.ReplaceAll(term, "'", "")
			term = strings.ReplaceAll(term, "’", "")
			if term != "" {
				toks = append(toks, AnalyzedToken{Term: term, Position: pos, Start: mt.offset(start), End: mt.offsetEnd(end)})
				pos++
			}
			start = -1
		}
	}
	for i, r := range s {
		switch {
		case isTokenRune(r):
			if start < 0 {
				start = i
			}
			prevDigit = unicode.IsDigit(r)
			prevLetter = unicode.IsLetter(r)
		case r == '_' && start >= 0:
			prevDigit, prevLetter = false, false
		case (r == '.' || r == ',') && start >= 0 && prevDigit && nextIsDigit(s, i+1):
			prevDigit, prevLetter = false, false
		case (r == '\'' || r == '’') && start >= 0 && prevLetter && nextIsLetter(s, i+utf8.RuneLen(r)):
			prevDigit, prevLetter = false, true
		default:
			flush(i)
			prevDigit, prevLetter = false, false
		}
	}
	flush(len(s))
	return toks
}

func tokenizeSpec(spec TokenizerSpec, mt mappedText) []AnalyzedToken {
	s := mt.text
	switch spec.Type {
	case "", "standard":
		return rawStandardTokens(mt)
	case "keyword":
		if s == "" {
			return nil
		}
		return []AnalyzedToken{{Term: s, Position: 0, Start: mt.offset(0), End: mt.offsetEnd(len(s))}}
	case "whitespace":
		var toks []AnalyzedToken
		pos := 0
		for i := 0; i < len(s); {
			for i < len(s) {
				r, size := utf8.DecodeRuneInString(s[i:])
				if !unicode.IsSpace(r) {
					break
				}
				i += size
			}
			if i >= len(s) {
				break
			}
			start := i
			for i < len(s) {
				r, size := utf8.DecodeRuneInString(s[i:])
				if unicode.IsSpace(r) {
					break
				}
				i += size
			}
			toks = append(toks, AnalyzedToken{Term: s[start:i], Position: pos, Start: mt.offset(start), End: mt.offsetEnd(i)})
			pos++
		}
		return toks
	case "ngram", "edge_ngram":
		return gramTokens(spec, mt)
	case "path_hierarchy":
		delim := spec.Delimiter
		if delim == "" {
			delim = "/"
		}
		var toks []AnalyzedToken
		// Emit every prefix ending at a delimiter boundary (and the whole).
		for i := 0; i < len(s); {
			j := strings.Index(s[i:], delim)
			var end int
			if j < 0 {
				end = len(s)
			} else {
				end = i + j
			}
			if end > 0 {
				toks = append(toks, AnalyzedToken{Term: s[:end], Position: 0, Start: mt.offset(0), End: mt.offsetEnd(end)})
			}
			if j < 0 {
				break
			}
			i = end + len(delim)
			if i >= len(s) {
				break
			}
		}
		return toks
	}
	return rawStandardTokens(mt)
}

func gramTokens(spec TokenizerSpec, mt mappedText) []AnalyzedToken {
	minG, maxG := spec.MinGram, spec.MaxGram
	if minG <= 0 {
		minG = 1
	}
	if spec.Type == "ngram" && maxG <= 0 {
		maxG = 2
	}
	classes := map[string]bool{"letter": true, "digit": true}
	if len(spec.TokenChars) > 0 {
		classes = map[string]bool{}
		for _, c := range spec.TokenChars {
			classes[strings.ToLower(c)] = true
		}
	}
	isTok := func(r rune) bool {
		switch {
		case unicode.IsLetter(r) || unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Mc, r):
			return classes["letter"]
		case unicode.IsDigit(r):
			return classes["digit"]
		case unicode.IsSpace(r):
			return classes["whitespace"]
		case unicode.IsPunct(r):
			return classes["punctuation"]
		case unicode.IsSymbol(r):
			return classes["symbol"]
		}
		return false
	}
	s := mt.text
	var toks []AnalyzedToken
	pos := 0
	// Split into runs of token chars; grams of one run share its position.
	runStart := -1
	flushRun := func(end int) {
		if runStart < 0 {
			return
		}
		run := s[runStart:end]
		// Rune boundaries within the run.
		bounds := []int{0}
		for i := range run {
			if i > 0 {
				bounds = append(bounds, i)
			}
		}
		bounds = append(bounds, len(run))
		nRunes := len(bounds) - 1
		hi := maxG
		if hi <= 0 || hi > nRunes {
			hi = nRunes
		}
		for g := minG; g <= hi; g++ {
			starts := nRunes - g
			if spec.Type == "edge_ngram" {
				starts = 0
			}
			for st := 0; st <= starts; st++ {
				a, b := bounds[st], bounds[st+g]
				toks = append(toks, AnalyzedToken{
					Term: run[a:b], Position: pos,
					Start: mt.offset(runStart + a), End: mt.offsetEnd(runStart + b),
				})
			}
		}
		pos++
		runStart = -1
	}
	for i, r := range s {
		if isTok(r) {
			if runStart < 0 {
				runStart = i
			}
		} else {
			flushRun(i)
		}
	}
	flushRun(len(s))
	return toks
}

// --- token filters ----------------------------------------------------------

func applyTokenFilter(tf TokenFilterSpec, toks []AnalyzedToken) []AnalyzedToken {
	switch tf.Type {
	case "lowercase":
		for i := range toks {
			toks[i].Term = strings.ToLower(toks[i].Term)
		}
	case "uppercase":
		for i := range toks {
			toks[i].Term = strings.ToUpper(toks[i].Term)
		}
	case "trim":
		out := toks[:0]
		for _, t := range toks {
			t.Term = strings.TrimSpace(t.Term)
			if t.Term != "" {
				out = append(out, t)
			}
		}
		return out
	case "stop":
		set := map[string]bool{}
		for _, w := range tf.Stopwords {
			set[strings.ToLower(w)] = true
		}
		if len(set) == 0 {
			set = builtinStopwords(tf.Language)
		}
		out := toks[:0]
		for _, t := range toks {
			if !set[strings.ToLower(t.Term)] {
				out = append(out, t) // position gap preserved
			}
		}
		return out
	case "stem", "porter_stem", "snowball":
		for i := range toks {
			toks[i].Term = StemWord(tf.Language, toks[i].Term)
		}
	case "asciifolding":
		return foldTokens(toks, tf.PreserveOriginal, func(s string) string { return foldString(s, false) })
	case "transliteration":
		return foldTokens(toks, tf.PreserveOriginal, Transliterate)
	case "synonym":
		return synonymTokens(tf, toks)
	case "shingle":
		return shingleTokens(tf, toks)
	case "truncate":
		for i := range toks {
			r := []rune(toks[i].Term)
			if len(r) > tf.Length {
				toks[i].Term = string(r[:tf.Length])
			}
		}
	case "length":
		out := toks[:0]
		for _, t := range toks {
			n := utf8.RuneCountInString(t.Term)
			if n >= tf.Min && (tf.Max <= 0 || n <= tf.Max) {
				out = append(out, t)
			}
		}
		return out
	case "unique":
		seen := map[string]bool{}
		out := toks[:0]
		for _, t := range toks {
			key := t.Term
			if tf.OnlyOnSamePosition {
				key += "\x00" + strconv.Itoa(t.Position)
			}
			if !seen[key] {
				seen[key] = true
				out = append(out, t)
			}
		}
		return out
	case "reverse":
		for i := range toks {
			r := []rune(toks[i].Term)
			for a, b := 0, len(r)-1; a < b; a, b = a+1, b-1 {
				r[a], r[b] = r[b], r[a]
			}
			toks[i].Term = string(r)
		}
	case "phonetic":
		replace := tf.Replace == nil || *tf.Replace
		out := make([]AnalyzedToken, 0, len(toks))
		for _, t := range toks {
			code := PhoneticCode(tf.Encoder, t.Term)
			if code == "" {
				out = append(out, t)
				continue
			}
			if replace {
				t.Term = code
				out = append(out, t)
			} else {
				out = append(out, t)
				c := t
				c.Term = code
				out = append(out, c)
			}
		}
		return out
	}
	return toks
}

func foldTokens(toks []AnalyzedToken, preserve bool, f func(string) string) []AnalyzedToken {
	if !preserve {
		for i := range toks {
			toks[i].Term = f(toks[i].Term)
		}
		return toks
	}
	out := make([]AnalyzedToken, 0, len(toks))
	for _, t := range toks {
		out = append(out, t)
		if folded := f(t.Term); folded != t.Term && folded != "" {
			c := t
			c.Term = folded
			out = append(out, c)
		}
	}
	return out
}

func synonymTokens(tf TokenFilterSpec, toks []AnalyzedToken) []AnalyzedToken {
	expansions := map[string][]string{}
	add := func(from, to string) {
		from = strings.ToLower(strings.TrimSpace(from))
		to = strings.TrimSpace(to)
		if from == "" || to == "" || from == strings.ToLower(to) {
			return
		}
		for _, e := range expansions[from] {
			if e == to {
				return
			}
		}
		expansions[from] = append(expansions[from], to)
	}
	for k, vs := range tf.Synonyms {
		for _, v := range vs {
			add(k, v)
		}
	}
	for _, rule := range tf.Rules {
		if from, to, ok := strings.Cut(rule, "=>"); ok {
			for _, t := range strings.Split(to, ",") {
				add(from, t)
			}
		} else {
			parts := strings.Split(rule, ",")
			for _, a := range parts {
				for _, b := range parts {
					add(a, b)
				}
			}
		}
	}
	out := make([]AnalyzedToken, 0, len(toks))
	for _, t := range toks {
		out = append(out, t)
		for _, e := range expansions[strings.ToLower(t.Term)] {
			c := t
			c.Term = e
			out = append(out, c)
		}
	}
	return out
}

func shingleTokens(tf TokenFilterSpec, toks []AnalyzedToken) []AnalyzedToken {
	minS, maxS := tf.Min, tf.Max
	if minS <= 0 {
		minS = 2
	}
	if maxS <= 0 {
		maxS = minS
	}
	sep := tf.Separator
	if sep == "" {
		sep = " "
	}
	unigrams := tf.OutputUnigrams == nil || *tf.OutputUnigrams
	// Shingles are built over the position-ordered stream; same-position
	// tokens (synonyms) each participate via the first token per position
	// to keep output bounded and deterministic.
	type slot struct {
		tok AnalyzedToken
	}
	var slots []slot
	for _, t := range toks {
		if len(slots) == 0 || slots[len(slots)-1].tok.Position != t.Position {
			slots = append(slots, slot{t})
		}
	}
	var out []AnalyzedToken
	if unigrams {
		out = append(out, toks...)
	}
	for n := minS; n <= maxS; n++ {
		for i := 0; i+n <= len(slots); i++ {
			parts := make([]string, n)
			for j := 0; j < n; j++ {
				parts[j] = slots[i+j].tok.Term
			}
			out = append(out, AnalyzedToken{
				Term:     strings.Join(parts, sep),
				Position: slots[i].tok.Position,
				Start:    slots[i].tok.Start,
				End:      slots[i+n-1].tok.End,
			})
		}
	}
	// Stable order by position (unigrams before shingles at same position).
	sort.SliceStable(out, func(i, j int) bool { return out[i].Position < out[j].Position })
	return out
}

// builtinStopwords returns a small built-in list per language (nil if none).
// English reuses the existing registry list.
func builtinStopwords(lang string) map[string]bool {
	lists := map[string]string{
		"spanish":    "de la que el en y a los del se las por un para con no una su al es lo como más pero sus le ya o este sí porque esta entre cuando muy sin sobre también me hasta hay donde quien desde todo nos durante uno ni contra otros ese eso ante ellos esto mí antes algunos qué unos yo otro otras otra él tanto esa estos mucho quienes nada muchos cual poco ella estar estas algunas algo nosotros mi mis tú te ti tu tus ellas nosotras vosotros vosotras os mío mía tuyo tuya suyo suya nuestro nuestra vuestro vuestra esos esas estoy estás está estamos estáis están",
		"french":     "au aux avec ce ces dans de des du elle en et eux il je la le leur lui ma mais me même mes moi mon ne nos notre nous on ou par pas pour qu que qui sa se ses son sur ta te tes toi ton tu un une vos votre vous c d j l à m n s t y été étée étées été étant étante étants étantes suis es est sommes êtes sont serai seras sera serons serez seront",
		"german":     "aber als am an auch auf aus bei bin bis da dadurch daher darum das dass dein deine dem den der des die dies diese diesem diesen dieser dieses doch dort du durch ein eine einem einen einer eines er es euer eure für gegen habe haben hätte hätten hier hinter ich ihm ihn ihnen ihr ihre im in ins ist jede jedem jeden jeder jedes jene jenem jenen jener jenes jetzt kann kannst können könnte machen man mein meine mit muss müssen musste nach nein nicht nun oder seid sein seine sich sie sind so soll sollen sollte sonst und uns unsere unter vom von vor war waren warst was weil weiter welche welchem welchen welcher welches wenn wer werde werden werdet weshalb wie wieder wird wirst wo woher wohin zu zum zur über",
		"portuguese": "de a o que e do da em um para é com não uma os no se na por mais as dos como mas foi ao ele das tem à seu sua ou ser quando muito há nos já está eu também só pelo pela até isso ela entre era depois sem mesmo aos ter seus quem nas me esse eles estão você tinha foram essa num nem suas meu às minha têm numa pelos elas havia seja qual será nós tenho lhe deles essas esses pelas este fosse dele tu te vocês vos lhes meus minhas teu tua teus tuas nosso nossa nossos nossas dela delas esta estes estas aquele aquela aqueles aquelas isto aquilo estou está estamos estão estive esteve estivemos estiveram estava estávamos estavam",
		"italian":    "ad allo ai agli all agl alla alle con col coi da dal dallo dai dagli dall dagl dalla dalle di del dello dei degli dell degl della delle in nel nello nei negli nell negl nella nelle su sul sullo sui sugli sull sugl sulla sulle per tra fra lo la i gli le il un uno una che e è non di a da in con su per tra fra ma se come anche più meno molto poco tanto troppo già ancora sempre mai forse qui qua lì là dove quando perché come cosa chi cui quale quali quanto quanta quanti quante questo questa questi queste quello quella quelli quelle io tu lui lei noi voi loro mio mia miei mie tuo tua tuoi tue suo sua suoi sue nostro nostra nostri nostre vostro vostra vostri vostre loro essere avere fare potere volere dovere sapere stare venire dire vedere andare",
		"dutch":      "aan al alles als altijd ander andere aan bij daar dan dat de deze die dit doch door dus een eens en er geen haar had hebben heeft hem het hier hij hoe hun ik in is ja je kan kunnen maar me meer men met mij mijn moet na naar nog nu of om onder ons ook op over reeds saar te tegen toch toen tot u uit uw van veel voor waar want was wat we wel werd werden wezen wie wij wil worden zal ze zei zelf zich zij zijn zo zou",
		"russian":    "в и не что он на я с со как а то все она так его но да ты к у же вы за бы по только её мне было вот от меня ещё нет о из ему теперь когда даже ну вдруг ли если уже или ни быть был него до вас нибудь опять уж вам",
	}
	lang = strings.ToLower(lang)
	switch lang {
	case "", "english", "en":
		return stopwords
	case "es":
		lang = "spanish"
	case "fr":
		lang = "french"
	case "de":
		lang = "german"
	case "pt":
		lang = "portuguese"
	case "it":
		lang = "italian"
	case "nl":
		lang = "dutch"
	case "ru":
		lang = "russian"
	}
	words, ok := lists[lang]
	if !ok {
		return nil
	}
	set := map[string]bool{}
	for _, w := range strings.Fields(words) {
		set[w] = true
	}
	return set
}

// Built-in language analyzers: standard tokenizer + lowercase + stopwords +
// stemmer, registered under language names (spanish, french, ...).
func init() {
	for _, lang := range []string{"spanish", "french", "german", "portuguese", "italian", "dutch", "russian"} {
		_ = RegisterAnalyzerSpec(lang, AnalyzerSpec{
			Tokenizer: TokenizerSpec{Type: "standard"},
			TokenFilters: []TokenFilterSpec{
				{Type: "lowercase"},
				{Type: "stop", Language: lang},
				{Type: "stem", Language: lang},
			},
		})
	}
	_ = RegisterAnalyzerSpec("english", AnalyzerSpec{
		Tokenizer:    TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{{Type: "lowercase"}, {Type: "stop", Language: "english"}, {Type: "stem", Language: "english"}},
	})
}

// analyzedTermsForField returns the query-time analyzed terms for one
// GlobalTerm word in a field — the terms whose df/postings partition corpus
// statistics must use. For text fields this runs the field's search analyzer
// (stemming, synonyms, folding, custom specs); keyword/bool fields keep the
// existing normalize-only behavior. Returns nil when analysis removes the
// word entirely (e.g. a stopword).
//
// Integrator: replace normalizeSpecialString(field, word, opt.Lowercase)
// with a loop over analyzedTermsForField(opt, word) in
//   - pkg/partition_search.go  (*scoreCorpus).observe
//   - pkg/partition_summary.go (*scoreCorpus).observeSummary and
//     (*PartitionSummary).term (term: any analyzed term present)
//   - pkg/index.go             globalBM25ScoresLocked (score per term)
//
// so df keys match the indexed (analyzed) terms.
func analyzedTermsForField(opt FieldOptions, word string) []string {
	if opt.Kind != FieldText {
		t := normalizeSpecialString("", word, opt.Lowercase)
		if t == "" {
			return nil
		}
		return []string{t}
	}
	toks := analyzeTokens(opt, word, true)
	seen := map[string]bool{}
	var out []string
	for _, t := range toks {
		if t.Term != "" && !seen[t.Term] {
			seen[t.Term] = true
			out = append(out, t.Term)
		}
	}
	return out
}
