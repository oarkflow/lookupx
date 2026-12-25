package lookupx

import (
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

func (fi *fieldIndex) addFuzzyTerm(term string) {
	if term != "" {
		n := utf8.RuneCountInString(term)
		fi.fuzzyTerms[n] = append(fi.fuzzyTerms[n], term)
	}
}

func (fi *fieldIndex) putUnique(key string, id DocID, fuzzy bool) {
	if fuzzy && fi.unique[key] == 0 {
		fi.addFuzzyTerm(key)
	}
	fi.gen++
	fi.termKeysDirty = true
	fi.clearPatterns()
	fi.unique[key] = id
}

type fuzzyMatch struct {
	term     string
	distance int
}

func compareMatch(a, b fuzzyMatch) int {
	if a.distance != b.distance {
		return a.distance - b.distance
	}
	return strings.Compare(a.term, b.term)
}

var fuzzyPool = sync.Pool{New: func() any { r := make([]fuzzyMatch, 0, 64); return &r }}

// fuzzyOptions controls fuzzy term expansion.
type fuzzyOptions struct {
	dist           int
	limit          int
	prefixLen      int
	auto           bool
	transpositions bool
	noScoreDecay   bool
}

func (o fuzzyOptions) effectiveDist(value string) int {
	if o.auto || o.dist < 0 {
		return autoFuzzyDistance(utf8.RuneCountInString(value))
	}
	if o.dist == 0 {
		return 1
	}
	return o.dist
}

func fuzzyTermMatch(term, value string, opts fuzzyOptions, dist int) bool {
	if opts.prefixLen > 0 {
		pr, vr := []rune(term), []rune(value)
		if len(pr) < opts.prefixLen || len(vr) < opts.prefixLen ||
			string(pr[:opts.prefixLen]) != string(vr[:opts.prefixLen]) {
			return false
		}
	}
	if opts.transpositions {
		return damerauLevenshtein(term, value, dist) <= dist
	}
	return levenshtein(term, value, dist) <= dist
}

func fuzzyDistance(term, value string, opts fuzzyOptions, dist int) int {
	if opts.transpositions {
		return damerauLevenshtein(term, value, dist)
	}
	return levenshtein(term, value, dist)
}

// eachFuzzyOpts visits up to limit dictionary terms within edit distance,
// ordered by (distance, term). Caller holds at least the read lock.
func (fi *fieldIndex) eachFuzzyOpts(value string, opts fuzzyOptions, visit func(term string, dist int)) {
	if value == "" || len(fi.fuzzyTerms) == 0 {
		return
	}
	dist := opts.effectiveDist(value)
	limit := opts.limit
	if limit <= 0 {
		limit = 256
	}
	n := utf8.RuneCountInString(value)
	buf := fuzzyPool.Get().(*[]fuzzyMatch)
	best := (*buf)[:0]
	for length, terms := range fi.fuzzyTerms {
		if abs(n-length) > dist {
			continue
		}
		for _, term := range terms {
			if opts.prefixLen > 0 {
				pr, vr := []rune(term), []rune(value)
				if len(pr) < opts.prefixLen || len(vr) < opts.prefixLen ||
					string(pr[:opts.prefixLen]) != string(vr[:opts.prefixLen]) {
					continue
				}
			}
			d := fuzzyDistance(term, value, opts, dist)
			if d > dist {
				continue
			}
			v := fuzzyMatch{term, d}
			if len(best) == limit && compareMatch(v, best[limit-1]) >= 0 {
				continue
			}
			pos, _ := slices.BinarySearchFunc(best, v, compareMatch)
			if len(best) < limit {
				best = append(best, fuzzyMatch{})
			}
			copy(best[pos+1:], best[pos:])
			best[pos] = v
		}
	}
	for _, m := range best {
		visit(m.term, m.distance)
	}
	clear(best)
	if cap(best) <= 4096 {
		*buf = best[:0]
		fuzzyPool.Put(buf)
	}
}

// Length is a safe edit-distance lower bound, including when the first rune
// changes. A bounded set ordered by distance and term survives map reordering.
func (fi *fieldIndex) eachFuzzy(value string, dist, limit int, visit func(string)) {
	fi.eachFuzzyOpts(value, fuzzyOptions{dist: dist, limit: limit, transpositions: true},
		func(term string, _ int) { visit(term) })
}
