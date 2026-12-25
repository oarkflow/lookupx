package lookupx

import (
	"regexp"
	"sort"
	"strings"
)

// ensureTermKeysLocked builds the sorted term dictionary if dirty.
// Caller must hold ix.mu for writing.
func (ix *Index) ensureTermKeysLocked(fi *fieldIndex) {
	if fi.termKeys != nil && !fi.termKeysDirty {
		return
	}
	keys := make([]string, 0, len(fi.terms)+len(fi.termOne)+len(fi.unique))
	for term := range fi.termOne {
		keys = append(keys, term)
	}
	for term := range fi.terms {
		if fi.termOne[term] == 0 {
			keys = append(keys, term)
		}
	}
	for term := range fi.unique {
		if fi.termOne[term] == 0 && fi.terms[term] == nil {
			keys = append(keys, term)
		}
	}
	sort.Strings(keys)
	fi.termKeys = keys
	fi.termKeysDirty = false
}

// withTermKeys runs fn with the sorted dictionary under the read lock,
// upgrading to the write lock only to rebuild a dirty dictionary.
func (ix *Index) withTermKeys(field string, fn func(fi *fieldIndex, keys []string)) {
	ix.mu.RLock()
	fi := ix.fields[field]
	if fi == nil {
		ix.mu.RUnlock()
		return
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
		if fi == nil {
			ix.mu.RUnlock()
			return
		}
	}
	defer ix.mu.RUnlock()
	fn(fi, fi.termKeys)
}

func (ix *Index) addTermPostingsLocked(fi *fieldIndex, term string, out *Bitmap) *Bitmap {
	if id := fi.unique[term]; id != 0 {
		out.Add(id)
	}
	if id := fi.termOne[term]; id != 0 {
		out.Add(id)
	} else if bm := fi.terms[term]; bm != nil {
		out = out.OrInPlace(bm)
	}
	return out
}

// dictPatternBitmap unions postings of dictionary terms matching match,
// bounded to maxTerms expansions. This is the fallback that makes
// Prefix/Suffix/Contains/Fuzzy/Wildcard correct on keyword fields without
// derived postings instead of silently returning empty.
func (ix *Index) dictPatternBitmap(field string, match func(string) bool, maxTerms int) *Bitmap {
	out := NewBitmap()
	if maxTerms <= 0 {
		maxTerms = 10000
	}
	matched := 0
	ix.withTermKeys(field, func(fi *fieldIndex, keys []string) {
		for _, term := range keys {
			if matched >= maxTerms {
				break
			}
			if match(term) {
				matched++
				out = ix.addTermPostingsLocked(fi, term, out)
			}
		}
	})
	return out
}

// dictTermsMatching returns up to limit dictionary terms matching match.
func (ix *Index) dictTermsMatching(field string, match func(string) bool, limit int) []string {
	var out []string
	ix.withTermKeys(field, func(fi *fieldIndex, keys []string) {
		for _, term := range keys {
			if len(out) >= limit {
				break
			}
			if match(term) {
				out = append(out, term)
			}
		}
	})
	return out
}

func regexpMatcher(pattern string) func(string) bool {
	re, err := regexp.Compile("^(?:" + pattern + ")$")
	if err != nil {
		return func(string) bool { return false }
	}
	return re.MatchString
}

func (ix *Index) fuzzyClause(field, value string, dist, limit int, boost float64) []scoreClause {
	return ix.fuzzyClauseOpts(field, value, fuzzyOptions{dist: dist, limit: limit, transpositions: true}, boost)
}

func (ix *Index) fuzzyClauseOpts(field, value string, opts fuzzyOptions, boost float64) []scoreClause {
	opt := ix.cfg.Schema.Fields[field]
	v := foldString(value, opt.Lowercase)
	if ix.isTextField(field) {
		if toks := analyzeQueryTokens(opt, value); len(toks) > 0 {
			v = toks[0].Term
		}
	}
	var clauses []scoreClause
	ix.mu.RLock()
	fi := ix.fields[field]
	if fi != nil {
		fi.eachFuzzyOpts(v, opts, func(term string, dist int) {
			factor := 1.0 / float64(1+dist)
			if opts.noScoreDecay {
				factor = 1
			}
			clauses = append(clauses, scoreClause{field: field, terms: []string{term},
				boost: boost * ix.fieldBoost(field) * factor})
		})
	}
	ix.mu.RUnlock()
	if len(clauses) == 0 && fi != nil && len(fi.fuzzyTerms) == 0 {
		// No fuzzy term index: scan the dictionary.
		d := opts.effectiveDist(v)
		for _, term := range ix.dictTermsMatching(field, func(t string) bool {
			return fuzzyTermMatch(t, v, opts, d)
		}, 64) {
			clauses = append(clauses, scoreClause{field: field, terms: []string{term},
				boost: boost * ix.fieldBoost(field)})
		}
	}
	return clauses
}

func (ix *Index) prefixClause(field, value string, boost float64) []scoreClause {
	opt := ix.cfg.Schema.Fields[field]
	v := foldString(value, opt.Lowercase)
	if toks := analyzeQueryTokens(opt, value); len(toks) > 0 {
		v = toks[len(toks)-1].Term
	}
	terms := ix.dictTermsMatching(field, func(t string) bool { return strings.HasPrefix(t, v) }, 64)
	clauses := make([]scoreClause, 0, len(terms))
	for _, t := range terms {
		clauses = append(clauses, scoreClause{field: field, terms: []string{t}, boost: boost * ix.fieldBoost(field)})
	}
	return clauses
}

func (ix *Index) containsClause(field, value string, boost float64) []scoreClause {
	opt := ix.cfg.Schema.Fields[field]
	v := foldString(value, opt.Lowercase)
	terms := ix.dictTermsMatching(field, func(t string) bool { return strings.Contains(t, v) }, 64)
	clauses := make([]scoreClause, 0, len(terms))
	for _, t := range terms {
		clauses = append(clauses, scoreClause{field: field, terms: []string{t}, boost: boost * ix.fieldBoost(field)})
	}
	return clauses
}

// verifyContains filters n-gram candidates to documents whose stored value
// (or dictionary term) actually contains the substring, eliminating
// n-gram-intersection false positives.
func (ix *Index) verifyContains(field, value string, candidates *Bitmap) *Bitmap {
	opt := ix.cfg.Schema.Fields[field]
	v := foldString(value, opt.Lowercase)
	ix.mu.RLock()
	hasCol := ix.hasStringColumn(field)
	hasSource := !ix.cfg.DisableSource
	ix.mu.RUnlock()
	if !hasCol && !hasSource {
		// No stored values: dictionary terms containing the substring are
		// exact by construction.
		return candidates.AndInPlace(ix.dictPatternBitmap(field, func(t string) bool {
			return strings.Contains(t, v)
		}, 10000))
	}
	out := NewBitmap()
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	candidates.Each(func(id DocID) bool {
		if ix.isDeletedOrExpiredLocked(id) {
			return true
		}
		var raw string
		var ok bool
		if hasCol {
			raw, ok = ix.stringValue(field, id)
		}
		if !ok && hasSource && int(id) < len(ix.docs) && ix.docs[id] != nil {
			if mv := ix.multiStrings[field][id]; len(mv) > 0 {
				for _, s := range mv {
					if strings.Contains(foldString(s, opt.Lowercase), v) {
						out.Add(id)
						return true
					}
				}
				return true
			}
			if val, exists := ix.docs[id][field]; exists && val != nil {
				raw, ok = valueString(val), true
			}
		}
		if ok && strings.Contains(foldString(raw, opt.Lowercase), v) {
			out.Add(id)
		}
		return true
	})
	return out
}

func valueString(v any) string {
	vals := valuesInto(v, nil)
	return strings.Join(vals, " ")
}
