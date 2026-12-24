package pkg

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

// Length is a safe edit-distance lower bound, including when the first rune
// changes. A bounded set ordered by distance and term survives map reordering.
func (fi *fieldIndex) eachFuzzy(value string, dist, limit int, visit func(string)) {
	if value == "" || len(fi.fuzzyTerms) == 0 {
		return
	}
	if dist <= 0 {
		dist = 1
	}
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
			d := levenshtein(term, value, min(dist, max(n, length)))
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
		visit(m.term)
	}
	clear(best)
	if cap(best) <= 4096 {
		*buf = best[:0]
		fuzzyPool.Put(buf)
	}
}
