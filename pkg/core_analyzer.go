package lookupx

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// AnalyzedToken is one token from the analyzer pipeline. Position preserves
// gaps left by removed stopwords; Start/End are byte offsets in the source
// text (End exclusive), used for highlighting.
type AnalyzedToken struct {
	Term     string
	Position int
	Start    int
	End      int
}

// foldRune maps a precomposed Latin rune to its ASCII base form. It returns
// the replacement (possibly multi-rune, e.g. ß->ss) or "" to drop the rune
// (combining diacritical marks). Non-Latin scripts are returned unchanged so
// Devanagari vowel signs, virama and anusvara survive intact.
func foldRune(r rune) string {
	switch {
	case r >= 0x0300 && r <= 0x036F:
		return "" // combining diacritical marks (Latin accents)
	case r >= 0xFF01 && r <= 0xFF5E:
		return string(r - 0xFEE0) // fullwidth -> ASCII
	}
	if s, ok := latinFold[r]; ok {
		return s
	}
	return string(r)
}

var latinFold = buildLatinFold()

func buildLatinFold() map[rune]string {
	m := map[rune]string{}
	groups := []struct {
		base  string
		runes string
	}{
		{"a", "àáâãäåāăąǎȁȃạảấầẩẫậắằẳẵặ"},
		{"A", "ÀÁÂÃÄÅĀĂĄǍȀȂẠẢẤẦẨẪẬẮẰẲẴẶ"},
		{"ae", "æǽ"}, {"AE", "ÆǼ"},
		{"c", "çćĉċč"}, {"C", "ÇĆĈĊČ"},
		{"d", "ďđð"}, {"D", "ĎĐÐ"},
		{"e", "èéêëēĕėęěȅȇẹẻẽếềểễệ"},
		{"E", "ÈÉÊËĒĔĖĘĚȄȆẸẺẼẾỀỂỄỆ"},
		{"g", "ĝğġģ"}, {"G", "ĜĞĠĢ"},
		{"h", "ĥħ"}, {"H", "ĤĦ"},
		{"i", "ìíîïĩīĭįıǐȉȋịỉ"},
		{"I", "ÌÍÎÏĨĪĬĮİǏȈȊỊỈ"},
		{"j", "ĵ"}, {"J", "Ĵ"},
		{"k", "ķ"}, {"K", "Ķ"},
		{"l", "ĺļľŀł"}, {"L", "ĹĻĽĿŁ"},
		{"n", "ñńņňŋ"}, {"N", "ÑŃŅŇŊ"},
		{"o", "òóôõöøōŏőǒȍȏọỏốồổỗộớờởỡợơ"},
		{"O", "ÒÓÔÕÖØŌŎŐǑȌȎỌỎỐỒỔỖỘỚỜỞỠỢƠ"},
		{"oe", "œ"}, {"OE", "Œ"},
		{"r", "ŕŗřȑȓ"}, {"R", "ŔŖŘȐȒ"},
		{"s", "śŝşšșſ"}, {"S", "ŚŜŞŠȘ"},
		{"ss", "ß"}, {"SS", "ẞ"},
		{"t", "ţťŧț"}, {"T", "ŢŤŦȚ"},
		{"th", "þ"}, {"TH", "Þ"},
		{"u", "ùúûüũūŭůűųǔȕȗụủứừửữựư"},
		{"U", "ÙÚÛÜŨŪŬŮŰŲǓȔȖỤỦỨỪỬỮỰƯ"},
		{"y", "ýÿŷỳỵỷỹ"}, {"Y", "ÝŶỲỴỶỸ"},
		{"z", "źżž"}, {"Z", "ŹŻŽ"},
	}
	for _, g := range groups {
		for _, r := range g.runes {
			m[r] = g.base
		}
	}
	return m
}

// foldString applies ASCII folding (and optional lowercasing) to a string.
// It returns the input unchanged when nothing needs folding.
func foldString(s string, lower bool) string {
	needs := false
	for _, r := range s {
		if r >= 128 {
			if foldRune(r) != string(r) {
				needs = true
				break
			}
		} else if lower && r >= 'A' && r <= 'Z' {
			needs = true
			break
		}
	}
	if !needs {
		if lower {
			return lowerNoAlloc(s)
		}
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r < 128 {
			if lower && r >= 'A' && r <= 'Z' {
				r += 'a' - 'A'
			}
			b.WriteRune(r)
			continue
		}
		f := foldRune(r)
		if lower {
			f = strings.ToLower(f)
		}
		b.WriteString(f)
	}
	return b.String()
}

func isTokenRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) ||
		unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Mc, r) || unicode.Is(unicode.Me, r) ||
		r == 0x200C || r == 0x200D // ZWNJ / ZWJ joiners inside words
}

func isCJKRune(r rune) bool {
	return unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r)
}

// tokenizeOffsets splits text UAX#29-ish: letters/digits/combining marks form
// tokens (Devanagari and accented Latin stay whole), hyphens and sentence
// punctuation split, decimals (3.14) and intra-word apostrophes (don't) stay
// together. Tokens are ASCII-folded; lowercasing follows the lower flag.
func tokenizeOffsets(s string, lower bool, dst []AnalyzedToken) []AnalyzedToken {
	dst = dst[:0]
	if isASCII(s) {
		return tokenizeASCII(s, lower, dst)
	}
	pos := 0
	start := -1
	var buf strings.Builder
	flush := func(end int) {
		if start >= 0 {
			term := buf.String()
			if term != "" {
				dst = append(dst, AnalyzedToken{Term: term, Position: pos, Start: start, End: end})
				pos++
			}
			start = -1
			buf.Reset()
		}
	}
	prevDigit, prevLetter := false, false
	for i, r := range s {
		switch {
		case isTokenRune(r):
			if start < 0 {
				start = i
			}
			f := foldRune(r)
			if lower {
				f = strings.ToLower(f)
			}
			buf.WriteString(f)
			prevDigit = unicode.IsDigit(r)
			prevLetter = unicode.IsLetter(r)
		case r == '_':
			if start >= 0 {
				buf.WriteByte('_')
			}
			prevDigit, prevLetter = false, false
		case (r == '.' || r == ',') && start >= 0 && prevDigit && nextIsDigit(s, i+1):
			buf.WriteRune(r)
			prevDigit, prevLetter = false, false
		case (r == '\'' || r == '’') && start >= 0 && prevLetter && nextIsLetter(s, i+utf8.RuneLen(r)):
			// intra-word apostrophe: drop it, keep the token together
			prevDigit, prevLetter = false, true
		default:
			flush(i)
			prevDigit, prevLetter = false, false
		}
	}
	flush(len(s))
	return dst
}

func nextIsDigit(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	r, _ := utf8.DecodeRuneInString(s[i:])
	return unicode.IsDigit(r)
}
func nextIsLetter(s string, i int) bool {
	if i >= len(s) {
		return false
	}
	r, _ := utf8.DecodeRuneInString(s[i:])
	return unicode.IsLetter(r)
}

func tokenizeASCII(s string, lower bool, dst []AnalyzedToken) []AnalyzedToken {
	if lower {
		s = lowerNoAlloc(s)
	}
	pos := 0
	start := -1
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		switch {
		case isAlnum:
			if start < 0 {
				start = i
			}
		case c == '_' && start >= 0:
			// keep inside token
		case (c == '.' || c == ',') && start >= 0 && i > 0 && s[i-1] >= '0' && s[i-1] <= '9' &&
			i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9':
			// decimal / thousands separator inside a number
		case c == '\'' && start >= 0 && i+1 < len(s) &&
			(s[i+1] >= 'a' && s[i+1] <= 'z' || s[i+1] >= 'A' && s[i+1] <= 'Z'):
			// apostrophe: token continues; term built below strips it via
			// a slow path only when present (rare) — handled in flush.
		default:
			if start >= 0 {
				dst = append(dst, AnalyzedToken{Term: stripApostrophes(s[start:i]), Position: pos, Start: start, End: i})
				pos++
				start = -1
			}
		}
	}
	if start >= 0 {
		dst = append(dst, AnalyzedToken{Term: stripApostrophes(s[start:]), Position: pos, Start: start, End: len(s)})
	}
	return dst
}

func stripApostrophes(s string) string {
	if !strings.Contains(s, "'") {
		return strings.Trim(s, "_")
	}
	return strings.Trim(strings.ReplaceAll(s, "'", ""), "_")
}

// damerauLevenshtein is optimal-string-alignment distance (Levenshtein plus
// adjacent transpositions costing 1), bounded by max.
func damerauLevenshtein(a, b string, max int) int {
	ra, rb := []rune(a), []rune(b)
	if max >= 0 && abs(len(ra)-len(rb)) > max {
		return max + 1
	}
	prev2 := make([]int, len(rb)+1)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		rowMin := cur[0]
		for j := 1; j <= len(rb); j++ {
			cost := 0
			if ra[i-1] != rb[j-1] {
				cost = 1
			}
			cur[j] = min3(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
			if i > 1 && j > 1 && ra[i-1] == rb[j-2] && ra[i-2] == rb[j-1] {
				if v := prev2[j-2] + 1; v < cur[j] {
					cur[j] = v
				}
			}
			if cur[j] < rowMin {
				rowMin = cur[j]
			}
		}
		if max >= 0 && rowMin > max {
			return max + 1
		}
		prev2, prev, cur = prev, cur, prev2
	}
	return prev[len(rb)]
}

// porterStem is the classic Porter stemming algorithm for English words.
// Non-ASCII or short tokens are returned unchanged.
func porterStem(w string) string {
	if len(w) <= 2 || !isASCII(w) {
		return w
	}
	for i := 0; i < len(w); i++ {
		if w[i] < 'a' || w[i] > 'z' {
			return w
		}
	}
	b := []byte(w)
	var cons func(i int) bool
	cons = func(i int) bool {
		switch b[i] {
		case 'a', 'e', 'i', 'o', 'u':
			return false
		case 'y':
			return i == 0 || !cons(i-1)
		}
		return true
	}
	// m measures [C](VC)^m[V] over b[:j+1]
	measure := func(j int) int {
		n, i := 0, 0
		for i <= j && cons(i) {
			i++
		}
		for i <= j {
			for i <= j && !cons(i) {
				i++
			}
			if i > j {
				break
			}
			n++
			for i <= j && cons(i) {
				i++
			}
		}
		return n
	}
	hasVowel := func(j int) bool {
		for i := 0; i <= j; i++ {
			if !cons(i) {
				return true
			}
		}
		return false
	}
	doubleCons := func(j int) bool { return j >= 1 && b[j] == b[j-1] && cons(j) }
	cvc := func(j int) bool {
		return j >= 2 && cons(j-2) && !cons(j-1) && cons(j) &&
			b[j] != 'w' && b[j] != 'x' && b[j] != 'y'
	}
	ends := func(suf string) (int, bool) {
		if len(b) < len(suf) || string(b[len(b)-len(suf):]) != suf {
			return 0, false
		}
		return len(b) - len(suf) - 1, true
	}
	set := func(j int, suf string) { b = append(b[:j+1], suf...) }

	// Step 1a
	if j, ok := ends("sses"); ok {
		set(j, "ss")
	} else if j, ok := ends("ies"); ok {
		set(j, "i")
	} else if _, ok := ends("ss"); ok {
		// unchanged
	} else if j, ok := ends("s"); ok {
		b = b[:j+1]
	}
	// Step 1b
	trimmed := false
	if j, ok := ends("eed"); ok {
		if measure(j) > 0 {
			b = b[:len(b)-1]
		}
	} else if j, ok := ends("ed"); ok && hasVowel(j) {
		b, trimmed = b[:j+1], true
	} else if j, ok := ends("ing"); ok && hasVowel(j) {
		b, trimmed = b[:j+1], true
	}
	if trimmed {
		if j, ok := ends("at"); ok {
			set(j, "ate")
		} else if j, ok := ends("bl"); ok {
			set(j, "ble")
		} else if j, ok := ends("iz"); ok {
			set(j, "ize")
		} else if doubleCons(len(b)-1) && b[len(b)-1] != 'l' && b[len(b)-1] != 's' && b[len(b)-1] != 'z' {
			b = b[:len(b)-1]
		} else if measure(len(b)-1) == 1 && cvc(len(b)-1) {
			b = append(b, 'e')
		}
	}
	// Step 1c
	if j, ok := ends("y"); ok && hasVowel(j) {
		b[len(b)-1] = 'i'
	}
	// Step 2
	step2 := []struct{ suf, rep string }{
		{"ational", "ate"}, {"tional", "tion"}, {"enci", "ence"}, {"anci", "ance"},
		{"izer", "ize"}, {"abli", "able"}, {"alli", "al"}, {"entli", "ent"},
		{"eli", "e"}, {"ousli", "ous"}, {"ization", "ize"}, {"ation", "ate"},
		{"ator", "ate"}, {"alism", "al"}, {"iveness", "ive"}, {"fulness", "ful"},
		{"ousness", "ous"}, {"aliti", "al"}, {"iviti", "ive"}, {"biliti", "ble"},
		{"logi", "log"},
	}
	for _, r := range step2 {
		if j, ok := ends(r.suf); ok {
			if measure(j) > 0 {
				set(j, r.rep)
			}
			break
		}
	}
	// Step 3
	step3 := []struct{ suf, rep string }{
		{"icate", "ic"}, {"ative", ""}, {"alize", "al"}, {"iciti", "ic"},
		{"ical", "ic"}, {"ful", ""}, {"ness", ""},
	}
	for _, r := range step3 {
		if j, ok := ends(r.suf); ok {
			if measure(j) > 0 {
				set(j, r.rep)
			}
			break
		}
	}
	// Step 4
	step4 := []string{"al", "ance", "ence", "er", "ic", "able", "ible", "ant",
		"ement", "ment", "ent", "ion", "ism", "ate", "iti", "ous", "ive", "ize"}
	for _, suf := range step4 {
		if j, ok := ends(suf); ok {
			if suf == "ion" && (j < 0 || b[j] != 's' && b[j] != 't') {
				break
			}
			if measure(j) > 1 {
				b = b[:j+1]
			}
			break
		}
	}
	// Step 5a
	if j, ok := ends("e"); ok {
		if measure(j) > 1 || measure(j) == 1 && !cvc(j) {
			b = b[:j+1]
		}
	}
	// Step 5b
	if measure(len(b)-1) > 1 && doubleCons(len(b)-1) && b[len(b)-1] == 'l' {
		b = b[:len(b)-1]
	}
	return string(b)
}
