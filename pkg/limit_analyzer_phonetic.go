package lookupx

import "strings"

// PhoneticCode encodes a term with "metaphone" (default) or "soundex".
// Double Metaphone is NOT implemented; Metaphone (Philips 1990) is the
// encoder provided. Non-letter input is stripped; empty result means the
// term has no phonetic code (callers keep the original token).
func PhoneticCode(encoder, term string) string {
	switch strings.ToLower(encoder) {
	case "soundex":
		return Soundex(term)
	default:
		return Metaphone(term)
	}
}

// Soundex is American Soundex: first letter + 3 digits, H/W transparent,
// adjacent same-code letters (incl. across H/W) collapsed.
func Soundex(term string) string {
	var letters []byte
	for i := 0; i < len(term); i++ {
		c := term[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c >= 'A' && c <= 'Z' {
			letters = append(letters, c)
		}
	}
	if len(letters) == 0 {
		return ""
	}
	code := func(c byte) byte {
		switch c {
		case 'B', 'F', 'P', 'V':
			return '1'
		case 'C', 'G', 'J', 'K', 'Q', 'S', 'X', 'Z':
			return '2'
		case 'D', 'T':
			return '3'
		case 'L':
			return '4'
		case 'M', 'N':
			return '5'
		case 'R':
			return '6'
		}
		return 0
	}
	out := []byte{letters[0]}
	prev := code(letters[0])
	for _, c := range letters[1:] {
		if len(out) == 4 {
			break
		}
		if c == 'H' || c == 'W' {
			continue // transparent: prev code carries across
		}
		d := code(c)
		if d != 0 && d != prev {
			out = append(out, d)
		}
		prev = d
	}
	for len(out) < 4 {
		out = append(out, '0')
	}
	return string(out)
}

// Metaphone implements Lawrence Philips' original Metaphone rules.
// Vowels are kept only word-initially; TH -> 0, SH/CH(-CIA) -> X,
// PH -> F, etc. Input is folded to ASCII letters first.
func Metaphone(term string) string {
	w := strings.ToUpper(foldString(term, false))
	var b []byte
	for i := 0; i < len(w); i++ {
		if w[i] >= 'A' && w[i] <= 'Z' {
			b = append(b, w[i])
		}
	}
	if len(b) == 0 {
		return ""
	}
	// Drop duplicate adjacent letters, except C.
	dedup := b[:1]
	for _, c := range b[1:] {
		if c != dedup[len(dedup)-1] || c == 'C' {
			dedup = append(dedup, c)
		}
	}
	b = dedup
	isVowel := func(c byte) bool {
		return c == 'A' || c == 'E' || c == 'I' || c == 'O' || c == 'U'
	}
	at := func(i int) byte {
		if i < 0 || i >= len(b) {
			return 0
		}
		return b[i]
	}
	has := func(i int, s string) bool {
		return i >= 0 && i+len(s) <= len(b) && string(b[i:i+len(s)]) == s
	}

	var out []byte
	i := 0
	// Initial transformations.
	switch {
	case has(0, "AE"):
		out = append(out, 'E')
		i = 2
	case has(0, "GN") || has(0, "KN") || has(0, "PN"):
		out = append(out, 'N')
		i = 2
	case has(0, "WR"):
		out = append(out, 'R')
		i = 2
	case has(0, "WH"):
		out = append(out, 'W')
		i = 2
	case b[0] == 'X':
		out = append(out, 'S')
		i = 1
	case isVowel(b[0]):
		out = append(out, b[0])
		i = 1
	}
	for ; i < len(b); i++ {
		c := b[i]
		prev, next := at(i-1), at(i+1)
		switch c {
		case 'A', 'E', 'I', 'O', 'U':
			// dropped (non-initial)
		case 'B':
			if !(prev == 'M' && i == len(b)-1) {
				out = append(out, 'B')
			}
		case 'C':
			switch {
			case has(i, "CIA"):
				out = append(out, 'X')
			case has(i, "CH"):
				if prev == 'S' { // SCH -> SK
					out = append(out, 'K')
				} else {
					out = append(out, 'X')
				}
			case next == 'I' || next == 'E' || next == 'Y':
				if prev != 'S' { // SCI/SCE/SCY silent C
					out = append(out, 'S')
				}
			default:
				out = append(out, 'K')
			}
		case 'D':
			if has(i, "DGE") || has(i, "DGY") || has(i, "DGI") {
				out = append(out, 'J')
			} else {
				out = append(out, 'T')
			}
		case 'F':
			out = append(out, 'F')
		case 'G':
			switch {
			case has(i, "GH") && !isVowel(at(i+2)):
				// silent
			case has(i, "GN") && i+2 >= len(b), has(i, "GNED") && i+4 >= len(b):
				// silent
			case (next == 'I' || next == 'E' || next == 'Y') && prev != 'G':
				out = append(out, 'J')
			default:
				out = append(out, 'K')
			}
		case 'H':
			if !(prev == 'C' || prev == 'S' || prev == 'P' || prev == 'T' || prev == 'G') && isVowel(next) {
				out = append(out, 'H')
			} else if prev != 'C' && prev != 'S' && prev != 'P' && prev != 'T' && prev != 'G' && next == 0 {
				// trailing H after non-sibilant: kept in some variants; drop
			}
		case 'J':
			out = append(out, 'J')
		case 'K':
			if prev != 'C' {
				out = append(out, 'K')
			}
		case 'L':
			out = append(out, 'L')
		case 'M':
			out = append(out, 'M')
		case 'N':
			out = append(out, 'N')
		case 'P':
			if next == 'H' {
				out = append(out, 'F')
			} else {
				out = append(out, 'P')
			}
		case 'Q':
			out = append(out, 'K')
		case 'R':
			out = append(out, 'R')
		case 'S':
			if next == 'H' || has(i, "SIO") || has(i, "SIA") {
				out = append(out, 'X')
			} else {
				out = append(out, 'S')
			}
		case 'T':
			switch {
			case has(i, "TIA") || has(i, "TIO"):
				out = append(out, 'X')
			case has(i, "TH"):
				out = append(out, '0')
			case has(i, "TCH"):
				// silent
			default:
				out = append(out, 'T')
			}
		case 'V':
			out = append(out, 'F')
		case 'W':
			if isVowel(next) {
				out = append(out, 'W')
			}
		case 'X':
			out = append(out, 'K', 'S')
		case 'Y':
			if isVowel(next) {
				out = append(out, 'Y')
			}
		case 'Z':
			out = append(out, 'S')
		}
	}
	return string(out)
}
