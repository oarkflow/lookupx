package lookupx

import (
	"regexp"
	"strconv"
	"strings"
)

// BoostQuery multiplies the score contribution of a clause.
type BoostQuery struct {
	Q     Query
	Boost float64
}

func (q BoostQuery) eval(ix *Index) *Bitmap {
	if q.Q == nil {
		return NewBitmap()
	}
	return q.Q.eval(ix)
}

// Match is the analyzed full-text query: text runs through the field
// analyzer (stemming, stopwords, synonyms) at query time. Operator is
// "or" (default) or "and"; MinShouldMatch / MinShouldMatchPercent bound
// how many analyzed positions must match under "or".
type Match struct {
	Field                 string
	Text                  string
	Operator              string
	MinShouldMatch        int
	MinShouldMatchPercent int
	Boost                 float64
}

// positionGroups groups analyzed tokens by position (synonyms share one).
func positionGroups(toks []AnalyzedToken) [][]string {
	var groups [][]string
	lastPos := -1 << 30
	for _, t := range toks {
		if t.Position != lastPos || len(groups) == 0 {
			groups = append(groups, nil)
			lastPos = t.Position
		}
		groups[len(groups)-1] = append(groups[len(groups)-1], t.Term)
	}
	return groups
}

func (ix *Index) matchGroups(field, text string) [][]string {
	opt, ok := ix.cfg.Schema.Fields[field]
	if !ok {
		return nil
	}
	if opt.Kind != FieldText && !opt.Indexed {
		// keyword-style match: whole value as one term
		v := normalizeStringByKind(ix.specialOf(field), text, opt.Lowercase)
		if v == "" {
			return nil
		}
		return [][]string{{v}}
	}
	return positionGroups(analyzeQueryTokens(opt, text))
}

func (ix *Index) specialOf(field string) specialNormalizer {
	if sf, ok := ix.fieldByNameLocked(field); ok {
		return sf.special
	}
	return specialNone
}

func groupsQuery(field string, groups [][]string, operator string, msm, msmPercent int) Query {
	if len(groups) == 0 {
		return MatchNone{}
	}
	clauses := make([]Query, 0, len(groups))
	for _, g := range groups {
		if len(g) == 1 {
			clauses = append(clauses, rawTerm{Field: field, Value: g[0]})
		} else {
			terms := make([]Query, len(g))
			for i, t := range g {
				terms[i] = rawTerm{Field: field, Value: t}
			}
			clauses = append(clauses, Or(terms))
		}
	}
	if strings.EqualFold(operator, "and") {
		return And(clauses)
	}
	return Bool{Should: clauses, MinShouldMatch: msm, MinShouldMatchPercent: msmPercent}
}

func (q Match) eval(ix *Index) *Bitmap {
	groups := ix.matchGroups(q.Field, q.Text)
	if strings.EqualFold(q.Operator, "and") || q.MinShouldMatch > 1 || q.MinShouldMatchPercent > 0 {
		return groupsQuery(q.Field, groups, q.Operator, q.MinShouldMatch, q.MinShouldMatchPercent).eval(ix)
	}
	// OR needs just one owned union. Read each posting under the same
	// lock instead of cloning every term (including synonym alternatives).
	out := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	sf, ok := ix.fieldByNameLocked(q.Field)
	if !ok {
		return out
	}
	for _, group := range groups {
		for _, term := range group {
			p := ix.resolveTermPostingLocked(sf, term)
			if p.one != 0 {
				if !ix.deleted.Has(p.one) {
					out.Add(p.one)
				}
			} else {
				out.OrInPlace(p.bm)
			}
		}
	}
	return out
}

// MatchNone matches no documents.
type MatchNone struct{}

func (MatchNone) eval(ix *Index) *Bitmap { return NewBitmap() }

// MultiMatch searches analyzed text across fields.
// Type: best_fields (default), most_fields, cross_fields, phrase.
type MultiMatch struct {
	Fields         []string
	FieldBoosts    map[string]float64
	Text           string
	Type           string
	Operator       string
	MinShouldMatch int
	Boost          float64
}

func (q MultiMatch) eval(ix *Index) *Bitmap {
	if len(q.Fields) == 0 {
		return NewBitmap()
	}
	switch strings.ToLower(q.Type) {
	case "cross_fields":
		// Analyze once per field; a position matches if any field has it.
		perField := make([][][]string, len(q.Fields))
		maxPos := 0
		for i, f := range q.Fields {
			perField[i] = ix.matchGroups(f, q.Text)
			if len(perField[i]) > maxPos {
				maxPos = len(perField[i])
			}
		}
		if maxPos == 0 {
			return NewBitmap()
		}
		clauses := make([]Query, 0, maxPos)
		for p := 0; p < maxPos; p++ {
			var terms []Query
			for i, f := range q.Fields {
				if p < len(perField[i]) {
					for _, t := range perField[i][p] {
						terms = append(terms, rawTerm{Field: f, Value: t})
					}
				}
			}
			if len(terms) == 1 {
				clauses = append(clauses, terms[0])
			} else if len(terms) > 1 {
				clauses = append(clauses, Or(terms))
			}
		}
		if strings.EqualFold(q.Operator, "and") {
			return And(clauses).eval(ix)
		}
		return Bool{Should: clauses, MinShouldMatch: q.MinShouldMatch}.eval(ix)
	case "phrase":
		clauses := make([]Query, len(q.Fields))
		for i, f := range q.Fields {
			clauses[i] = Phrase{Field: f, Value: q.Text}
		}
		return Or(clauses).eval(ix)
	default: // best_fields / most_fields: same match set, scoring differs
		clauses := make([]Query, len(q.Fields))
		for i, f := range q.Fields {
			clauses[i] = Match{Field: f, Text: q.Text, Operator: q.Operator, MinShouldMatch: q.MinShouldMatch}
		}
		if strings.EqualFold(q.Operator, "and") && strings.ToLower(q.Type) == "most_fields" {
			// most_fields with AND still unions fields; operator applies
			// within each field's Match above.
		}
		return Or(clauses).eval(ix)
	}
}

// ConstantScore wraps a query and assigns every hit the same score.
type ConstantScore struct {
	Q     Query
	Score float64
}

func (q ConstantScore) eval(ix *Index) *Bitmap {
	if q.Q == nil {
		return NewBitmap()
	}
	return q.Q.eval(ix)
}

// DisMax scores a document by its best-matching clause plus TieBreaker
// times the sum of the other clause scores.
type DisMax struct {
	Queries    []Query
	TieBreaker float64
	Boost      float64
}

func (q DisMax) eval(ix *Index) *Bitmap { return Or(q.Queries).eval(ix) }

// Boosting demotes documents matching Negative by NegativeBoost instead of
// excluding them.
type Boosting struct {
	Positive      Query
	Negative      Query
	NegativeBoost float64
}

func (q Boosting) eval(ix *Index) *Bitmap {
	if q.Positive == nil {
		return NewBitmap()
	}
	return q.Positive.eval(ix)
}

// FuzzyMatch is Fuzzy with prefix length, AUTO distance and transposition
// control. Distance -1 or Auto selects distance by term length
// (<=2:0, 3-5:1, >5:2), like Lucene/Elasticsearch AUTO.
type FuzzyMatch struct {
	Field            string
	Value            string
	Distance         int
	LimitTerms       int
	PrefixLength     int
	Auto             bool
	NoTranspositions bool
	Boost            float64
}

func autoFuzzyDistance(n int) int {
	switch {
	case n <= 2:
		return 0
	case n <= 5:
		return 1
	default:
		return 2
	}
}

func (q FuzzyMatch) eval(ix *Index) *Bitmap {
	return ix.fuzzyBitmapOpts(q.Field, q.Value, fuzzyOptions{
		dist: q.Distance, limit: q.LimitTerms, prefixLen: q.PrefixLength,
		auto: q.Auto, transpositions: !q.NoTranspositions,
	})
}

// Wildcard matches terms against a * / ? pattern over the term dictionary.
type Wildcard struct {
	Field   string
	Pattern string
	Boost   float64
}

func wildcardMatch(pattern, s string) bool {
	px, sx := 0, 0
	starP, starS := -1, -1
	pr, sr := []rune(pattern), []rune(s)
	for sx < len(sr) {
		if px < len(pr) && (pr[px] == '?' || pr[px] == sr[sx]) {
			px++
			sx++
		} else if px < len(pr) && pr[px] == '*' {
			starP, starS = px, sx
			px++
		} else if starP >= 0 {
			px = starP + 1
			starS++
			sx = starS
		} else {
			return false
		}
	}
	for px < len(pr) && pr[px] == '*' {
		px++
	}
	return px == len(pr)
}

func (q Wildcard) eval(ix *Index) *Bitmap {
	opt := ix.cfg.Schema.Fields[q.Field]
	pat := foldString(q.Pattern, opt.Lowercase)
	return ix.dictPatternBitmap(q.Field, func(term string) bool {
		return wildcardMatch(pat, term)
	}, 10000)
}

// Regexp matches terms against a regular expression over the term
// dictionary (anchored to the whole term, like Lucene RegexpQuery).
type Regexp struct {
	Field   string
	Pattern string
	Boost   float64
}

func (q Regexp) eval(ix *Index) *Bitmap {
	re, err := regexp.Compile("^(?:" + q.Pattern + ")$")
	if err != nil {
		return NewBitmap()
	}
	return ix.dictPatternBitmap(q.Field, re.MatchString, 10000)
}

// QueryString parses a Lucene-style query string: field:term, +required,
// -excluded, "phrases", prefix*, fuzzy~, term^boost, AND/OR/NOT keywords.
// Fields are the default fields for unfielded terms.
type QueryString struct {
	Fields       []string
	DefaultField string
	Query        string
	Boost        float64
}

func (q QueryString) defaultFields() []string {
	if len(q.Fields) > 0 {
		return q.Fields
	}
	if q.DefaultField != "" {
		return []string{q.DefaultField}
	}
	return nil
}

func (q QueryString) parse() Query {
	fields := q.defaultFields()
	var must, should, mustNot []Query
	pendingAnd, pendingOr, pendingNot := false, false, false
	toks := queryStringTokens(q.Query)
	for _, tok := range toks {
		switch tok {
		case "AND":
			pendingAnd = true
			continue
		case "OR":
			pendingOr = true
			continue
		case "NOT":
			pendingNot = true
			continue
		}
		req, neg := pendingAnd, pendingNot
		pendingAnd, pendingOr, pendingNot = false, false, false
		_ = pendingOr
		if strings.HasPrefix(tok, "+") {
			req, tok = true, tok[1:]
		} else if strings.HasPrefix(tok, "-") {
			neg, tok = true, tok[1:]
		}
		clause := q.clauseFor(fields, tok)
		if clause == nil {
			continue
		}
		switch {
		case neg:
			mustNot = append(mustNot, clause)
		case req:
			must = append(must, clause)
		default:
			should = append(should, clause)
		}
	}
	if len(must) == 0 && len(mustNot) == 0 && len(should) == 1 {
		return should[0]
	}
	return Bool{Must: must, Should: should, MustNot: mustNot}
}

func queryStringTokens(s string) []string {
	var toks []string
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n') {
			i++
		}
		if i >= len(s) {
			break
		}
		start := i
		if s[i] == '"' {
			i++
			for i < len(s) && s[i] != '"' {
				i++
			}
			if i < len(s) {
				i++
			}
		} else {
			for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' {
				if s[i] == '"' { // field:"a b"
					i++
					for i < len(s) && s[i] != '"' {
						i++
					}
					if i < len(s) {
						i++
					}
					continue
				}
				i++
			}
		}
		toks = append(toks, s[start:i])
	}
	return toks
}

func (q QueryString) clauseFor(fields []string, tok string) Query {
	boost := 0.0
	if idx := strings.LastIndex(tok, "^"); idx > 0 {
		if b, err := strconv.ParseFloat(tok[idx+1:], 64); err == nil {
			boost, tok = b, tok[:idx]
		}
	}
	field := ""
	if idx := strings.Index(tok, ":"); idx > 0 && !strings.HasPrefix(tok, "\"") {
		field, tok = tok[:idx], tok[idx+1:]
	}
	targets := fields
	if field != "" {
		targets = []string{field}
	}
	if len(targets) == 0 {
		return nil
	}
	var clauses []Query
	for _, f := range targets {
		var c Query
		switch {
		case strings.HasPrefix(tok, "\"") && strings.HasSuffix(tok, "\"") && len(tok) >= 2:
			c = Phrase{Field: f, Value: tok[1 : len(tok)-1]}
		case strings.HasSuffix(tok, "*") && len(tok) > 1 && !strings.HasPrefix(tok, "*"):
			c = Prefix{Field: f, Value: tok[:len(tok)-1]}
		case strings.HasPrefix(tok, "*") && len(tok) > 1:
			c = Wildcard{Field: f, Pattern: tok}
		case strings.Contains(tok, "*") || strings.Contains(tok, "?"):
			c = Wildcard{Field: f, Pattern: tok}
		case strings.Contains(tok, "~"):
			parts := strings.SplitN(tok, "~", 2)
			dist := 1
			if parts[1] != "" {
				if d, err := strconv.Atoi(parts[1]); err == nil {
					dist = d
				}
			}
			c = FuzzyMatch{Field: f, Value: parts[0], Distance: dist}
		default:
			c = Match{Field: f, Text: tok}
		}
		clauses = append(clauses, c)
	}
	var out Query
	if len(clauses) == 1 {
		out = clauses[0]
	} else {
		out = Or(clauses)
	}
	if boost > 0 {
		out = BoostQuery{Q: out, Boost: boost}
	}
	return out
}

func (q QueryString) eval(ix *Index) *Bitmap { return q.parse().eval(ix) }
