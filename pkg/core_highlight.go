package lookupx

import (
	"html"
	"sort"
	"strings"
	"unicode/utf8"
)

// highlightText returns HTML-escaped fragments of text with <mark> around
// occurrences of terms (matched case/fold-insensitively at token level).
// UTF-8 safe: fragments are cut on rune boundaries.
func highlightText(text string, terms []string, fragmentSize, maxFragments int) []string {
	if text == "" || len(terms) == 0 {
		return nil
	}
	if fragmentSize <= 0 {
		fragmentSize = 160
	}
	if maxFragments <= 0 {
		maxFragments = 1
	}
	want := map[string]bool{}
	for _, t := range terms {
		want[strings.ToLower(t)] = true
	}
	toks := tokenizeOffsets(text, true, nil)
	type span struct{ start, end int }
	var matches []span
	for _, tok := range toks {
		if want[tok.Term] || want[porterStem(tok.Term)] {
			matches = append(matches, span{tok.Start, tok.End})
		}
	}
	if len(matches) == 0 {
		return nil
	}
	// Build fragments around match clusters.
	var fragments []string
	i := 0
	for i < len(matches) && len(fragments) < maxFragments {
		center := matches[i]
		start := center.start - fragmentSize/2
		if start < 0 {
			start = 0
		}
		end := center.end + fragmentSize/2
		if end > len(text) {
			end = len(text)
		}
		start = runeBoundaryBefore(text, start)
		end = runeBoundaryAfter(text, end)
		// extend to include nearby matches inside the window
		j := i
		for j < len(matches) && matches[j].start < end {
			j++
		}
		var b strings.Builder
		cursor := start
		for k := i; k < j; k++ {
			m := matches[k]
			if m.start < cursor {
				continue
			}
			b.WriteString(html.EscapeString(text[cursor:m.start]))
			b.WriteString("<mark>")
			b.WriteString(html.EscapeString(text[m.start:m.end]))
			b.WriteString("</mark>")
			cursor = m.end
		}
		if cursor < end {
			b.WriteString(html.EscapeString(text[cursor:end]))
		}
		fragments = append(fragments, b.String())
		i = j
	}
	return fragments
}

func runeBoundaryBefore(s string, i int) int {
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return i
}
func runeBoundaryAfter(s string, i int) int {
	for i < len(s) && !utf8.RuneStart(s[i]) {
		i++
	}
	return i
}

// HighlightTerms highlights multiple terms in one field of a document.
func (ix *Index) HighlightTerms(id, field string, terms []string, size int) []Highlight {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	did, ok := ix.extToDoc[id]
	if !ok || ix.isDeletedOrExpiredLocked(did) {
		return nil
	}
	text, ok := ix.docTextLocked(field, did)
	if !ok {
		return nil
	}
	frags := highlightText(text, terms, size, 3)
	if len(frags) == 0 {
		return nil
	}
	return []Highlight{{Field: field, Fragments: frags}}
}

func (ix *Index) docTextLocked(field string, id DocID) (string, bool) {
	if mv := ix.multiStrings[field][id]; len(mv) > 0 {
		return strings.Join(mv, " "), true
	}
	if v, ok := ix.stringValue(field, id); ok {
		return v, true
	}
	if int(id) < len(ix.docs) && ix.docs[id] != nil {
		if raw, ok := ix.docs[id][field]; ok && raw != nil {
			return valueString(raw), true
		}
	}
	return "", false
}

// applyHighlightsLocked fills Hit.Highlights from analyzed query terms.
// Caller holds at least the read lock.
func (ix *Index) applyHighlightsLocked(hits []Hit, opts *HighlightOptions, termsByField map[string][]string) {
	if opts == nil {
		return
	}
	fields := opts.Fields
	if len(fields) == 0 {
		for f := range termsByField {
			fields = append(fields, f)
		}
		sort.Strings(fields)
	}
	for i := range hits {
		for _, field := range fields {
			terms := termsByField[field]
			if len(terms) == 0 {
				continue
			}
			text, ok := ix.docTextLocked(field, hits[i].DocID)
			if !ok {
				continue
			}
			frags := highlightText(text, terms, opts.FragmentSize, opts.MaxFragments)
			if len(frags) > 0 {
				hits[i].Highlights = append(hits[i].Highlights, Highlight{Field: field, Fragments: frags})
			}
		}
	}
}
