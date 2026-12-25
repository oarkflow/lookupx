package lookupx

import "strings"

// StemWord stems one (already lowercased) word. Language: english/porter
// (classic Porter, existing), spanish, french, german, portuguese, italian,
// dutch, russian (also es/fr/de/pt/it/nl/ru/en codes).
//
// The non-English stemmers are Snowball-STYLE rule stemmers: real R1/R2/RV
// region logic and the main Snowball suffix steps, but abbreviated suffix
// tables and exception lists. They conflate regular inflections well; they
// are not bit-exact Snowball and will differ on irregular/exception words.
func StemWord(language, word string) string {
	switch strings.ToLower(language) {
	case "", "english", "en", "porter":
		return porterStem(word)
	case "spanish", "es":
		return stemSpanish(word)
	case "french", "fr":
		return stemFrench(word)
	case "german", "de":
		return stemGerman(word)
	case "portuguese", "pt":
		return stemPortuguese(word)
	case "italian", "it":
		return stemItalian(word)
	case "dutch", "nl":
		return stemDutch(word)
	case "russian", "ru":
		return stemRussian(word)
	}
	return word
}

// --- region machinery --------------------------------------------------------

type stemState struct {
	w      []rune
	vowels map[rune]bool
	r1, r2 int
	rv     int
}

func vowelSet(s string) map[rune]bool {
	m := map[rune]bool{}
	for _, r := range s {
		m[r] = true
	}
	return m
}

func newStem(word, vowels string) *stemState {
	s := &stemState{w: []rune(word), vowels: vowelSet(vowels)}
	s.r1 = s.region(0)
	s.r2 = s.region(s.r1)
	s.rv = len(s.w)
	return s
}

// region returns the R-region start at/after from: just after the first
// non-vowel that follows a vowel.
func (s *stemState) region(from int) int {
	for i := from + 1; i < len(s.w); i++ {
		if s.vowels[s.w[i-1]] && !s.vowels[s.w[i]] {
			return i + 1
		}
	}
	return len(s.w)
}

// romanceRV computes RV for es/pt/it (and fr with french=true).
func (s *stemState) romanceRV(french bool) {
	w := s.w
	s.rv = len(w)
	if len(w) < 3 {
		return
	}
	if french {
		if s.vowels[w[0]] && s.vowels[w[1]] {
			s.rv = 3
			return
		}
		for i := 1; i < len(w); i++ {
			if s.vowels[w[i]] {
				s.rv = i + 1
				return
			}
		}
		return
	}
	switch {
	case !s.vowels[w[1]]: // second letter consonant: after next vowel
		for i := 2; i < len(w); i++ {
			if s.vowels[w[i]] {
				s.rv = i + 1
				return
			}
		}
	case s.vowels[w[0]] && s.vowels[w[1]]: // two vowels: after next consonant
		for i := 2; i < len(w); i++ {
			if !s.vowels[w[i]] {
				s.rv = i + 1
				return
			}
		}
	default: // consonant + vowel: after third letter
		s.rv = 3
	}
}

// suffixAt returns start index of suffix if w ends with it and the suffix
// begins at or after region, else -1.
func (s *stemState) suffixAt(suffix string, region int) int {
	sr := []rune(suffix)
	start := len(s.w) - len(sr)
	if start < region || start < 0 {
		return -1
	}
	for i, r := range sr {
		if s.w[start+i] != r {
			return -1
		}
	}
	return start
}

// stripLongest removes the longest listed suffix that lies in region.
// Returns the suffix removed ("" if none).
func (s *stemState) stripLongest(region int, suffixes ...string) string {
	best, bestStart := "", -1
	for _, suf := range suffixes {
		if start := s.suffixAt(suf, region); start >= 0 && len([]rune(suf)) > len([]rune(best)) {
			best, bestStart = suf, start
		}
	}
	if bestStart >= 0 {
		s.w = s.w[:bestStart]
	}
	return best
}

// replaceLongest replaces the longest listed suffix in region with repl.
func (s *stemState) replaceLongest(region int, repl string, suffixes ...string) string {
	best, bestStart := "", -1
	for _, suf := range suffixes {
		if start := s.suffixAt(suf, region); start >= 0 && len([]rune(suf)) > len([]rune(best)) {
			best, bestStart = suf, start
		}
	}
	if bestStart >= 0 {
		s.w = append(s.w[:bestStart], []rune(repl)...)
	}
	return best
}

func (s *stemState) String() string { return string(s.w) }

func stripAccents(s string, table map[rune]rune) string {
	r := []rune(s)
	for i, c := range r {
		if v, ok := table[c]; ok {
			r[i] = v
		}
	}
	return string(r)
}

var latinAccentStrip = map[rune]rune{
	'á': 'a', 'à': 'a', 'â': 'a', 'ä': 'a', 'ã': 'a', 'å': 'a',
	'é': 'e', 'è': 'e', 'ê': 'e', 'ë': 'e',
	'í': 'i', 'ì': 'i', 'î': 'i', 'ï': 'i',
	'ó': 'o', 'ò': 'o', 'ô': 'o', 'ö': 'o', 'õ': 'o',
	'ú': 'u', 'ù': 'u', 'û': 'u', 'ü': 'u',
	'ç': 'c', 'ñ': 'n', 'ÿ': 'y',
}

// --- Spanish -----------------------------------------------------------------

func stemSpanish(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	s := newStem(word, "aeiouáéíóúü")
	s.romanceRV(false)
	// Step 0: attached pronoun, only after gerund/infinitive.
	saved := append([]rune(nil), s.w...)
	if s.stripLongest(s.rv, "selas", "selos", "sela", "selo", "las", "les", "los", "nos", "me", "se", "la", "le", "lo") != "" {
		rest := s.String()
		ok := false
		for _, suf := range []string{"ando", "iendo", "ándo", "iéndo", "ar", "er", "ir", "ár", "ér", "ír"} {
			if strings.HasSuffix(rest, suf) {
				ok = true
				break
			}
		}
		if !ok {
			s.w = saved
		}
	}
	done := false
	// Step 1: standard suffixes.
	if s.stripLongest(s.r2, "amientos", "amiento", "aciones", "ación", "uciones", "ución",
		"encias", "encia", "ancias", "ancia", "encias", "logías", "logía", "encias",
		"amente", "mente", "idades", "idad", "ivas", "ivos", "iva", "ivo",
		"ables", "ible", "ables", "able", "antes", "ante", "osas", "osos", "osa", "oso") != "" {
		done = true
	}
	// Step 2a: verb suffixes beginning with y.
	if !done && s.stripLongest(s.rv, "yeron", "yendo", "yamos", "yais", "yan", "yen", "yas", "yes", "ya", "ye", "yo", "yó") != "" {
		done = true
	}
	// Step 2b: verb suffixes.
	if !done && s.stripLongest(s.rv,
		"aríamos", "eríamos", "iríamos", "iéramos", "iésemos", "aríais", "eríais", "iríais",
		"aremos", "eremos", "iremos", "ábamos", "áramos", "ásemos", "ierais", "ieseis",
		"asteis", "isteis", "arían", "erían", "irían", "arías", "erías", "irías",
		"arán", "erán", "irán", "arás", "erás", "irás", "aría", "ería", "iría",
		"aréis", "eréis", "iréis", "ando", "iendo", "aron", "aban", "adas", "idos",
		"adas", "idas", "ado", "ido", "ada", "ida", "ara", "iera", "ase", "iese",
		"aste", "iste", "ando", "iendo", "amos", "ais", "éis", "ar", "er", "ir",
		"as", "es", "ís", "an", "en", "o", "a", "e", "í", "ó", "é") != "" {
		done = true
	}
	// Step 3: residual suffix.
	if !done {
		s.stripLongest(s.rv, "os", "as", "o", "a", "e", "á", "é", "í", "ó")
	} else {
		s.stripLongest(s.rv, "os", "as")
	}
	return stripAccents(s.String(), latinAccentStrip)
}

// --- French ------------------------------------------------------------------

func stemFrench(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	s := newStem(word, "aeiouyâàëéêèïîôùûü")
	s.romanceRV(true)
	done := false
	// Step 1: standard suffixes.
	switch {
	case s.replaceLongest(s.r2, "", "issements", "issement", "atrices", "atrice", "ateurs", "ateur",
		"ations", "ation", "ences", "ence", "ances", "ance", "iques", "ique", "ables", "able",
		"istes", "iste", "euses", "euse", "ales", "ale") != "":
		done = true
	case s.replaceLongest(s.r1, "al", "aux") != "":
		done = true
	case s.stripLongest(s.r2, "ement", "emment", "amment", "ence", "ité", "ités", "ives", "ive", "ifs", "if") != "":
		done = true
	case s.stripLongest(s.rv, "ière", "ières", "ier", "iers") != "":
		done = true
	case s.stripLongest(s.r2, "eaux") != "":
		done = true
	}
	// Step 2a: verb suffixes in RV preceded by non-vowel.
	if !done {
		if suf := s.stripLongest(s.rv, "issantes", "issantes", "issante", "issants", "issant",
			"issions", "issez", "issent", "issais", "issait", "issant", "issons", "issiez",
			"issons", "issez", "issent", "isses", "isse", "issiez", "issons", "issiez",
			"ière", "ière"); suf != "" {
			done = true
		}
	}
	// Step 2b: other verb suffixes.
	if !done && s.stripLongest(s.rv,
		"assions", "assiez", "assent", "asses", "asse", "assiez",
		"erions", "eriez", "erons", "erez", "erai", "eras", "erez", "eront",
		"èrent", "eriez", "iez", "ions", "iez", "ait", "ais", "ant", "ent",
		"ées", "ée", "és", "é", "ez", "er", "e") != "" {
		done = true
	}
	_ = done
	// Step 3/4: residual -e / -s, undoubling.
	if start := s.suffixAt("ière", s.rv); start >= 0 {
		s.w = s.w[:start]
	}
	s.stripLongest(s.rv, "e")
	if len(s.w) >= 2 && s.w[len(s.w)-1] == 's' {
		prev := s.w[len(s.w)-2]
		if prev == 'a' || prev == 'i' || prev == 'o' || prev == 'u' || prev == 's' {
			s.w = s.w[:len(s.w)-1]
		}
	}
	// Undouble final double consonants (elle->el style, abbreviated).
	if n := len(s.w); n >= 2 && s.w[n-1] == s.w[n-2] {
		switch s.w[n-1] {
		case 'l', 'n', 't', 'f', 'p', 'r', 'm':
			s.w = s.w[:n-1]
		}
	}
	return stripAccents(s.String(), latinAccentStrip)
}

// --- German ------------------------------------------------------------------

func stemGerman(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	word = strings.ReplaceAll(word, "ß", "ss")
	s := newStem(word, "aeiouyäöü")
	if s.r1 < 3 {
		s.r1 = 3
	}
	if s.r2 < 3 {
		s.r2 = 3
	}
	sEnding := func(start int) bool {
		if start <= 0 {
			return false
		}
		switch s.w[start-1] {
		case 'b', 'd', 'f', 'g', 'h', 'k', 'l', 'm', 'n', 'r', 't':
			return true
		}
		return false
	}
	stEnding := func(start int) bool {
		if start <= 0 {
			return false
		}
		switch s.w[start-1] {
		case 'b', 'd', 'f', 'g', 'h', 'k', 'l', 'm', 'n', 't':
			return true
		}
		return false
	}
	// Step 1.
	if suf := s.stripLongest(s.r1, "ern", "em", "er", "en", "es", "e"); suf == "" {
		if start := s.suffixAt("s", s.r1); start >= 0 && sEnding(start) {
			s.w = s.w[:start]
		}
	}
	// Step 2.
	if suf := s.stripLongest(s.r1, "est", "en", "er"); suf == "" {
		if start := s.suffixAt("st", s.r1); start >= 0 && stEnding(start) && start >= 3 {
			s.w = s.w[:start]
		}
	}
	// Step 3.
	if s.stripLongest(s.r2, "end", "ung") != "" {
		if start := s.suffixAt("ig", s.r2); start >= 0 && (start == 0 || s.w[start-1] != 'e') {
			s.w = s.w[:start]
		}
	} else if start := s.suffixAt("ig", s.r2); start >= 0 && (start == 0 || s.w[start-1] != 'e') {
		s.w = s.w[:start]
	} else if s.stripLongest(s.r2, "keit") != "" {
		s.stripLongest(s.r2, "lich", "ig")
	} else if s.stripLongest(s.r2, "lich", "isch", "ismus", "isch") != "" {
		s.stripLongest(s.r2, "er", "en")
	}
	out := stripAccents(s.String(), map[rune]rune{'ä': 'a', 'ö': 'o', 'ü': 'u'})
	return out
}

// --- Portuguese --------------------------------------------------------------

func stemPortuguese(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	s := newStem(word, "aeiouáéíóúâêôãõç")
	s.romanceRV(false)
	done := false
	// Step 1: standard suffixes.
	if s.replaceLongest(s.r2, "", "amentos", "amento", "imentos", "imento", "adoras", "adores",
		"adora", "ador", "ações", "ação", "uções", "ução", "ências", "ência", "âncias", "ância",
		"logias", "logia", "amente", "mente", "idades", "idade", "ivas", "ivos", "iva", "ivo",
		"áveis", "ável", "íveis", "ível", "istas", "ista", "osas", "osos", "osa", "oso",
		"icas", "icos", "ica", "ico") != "" {
		done = true
	}
	// Step 2: verb suffixes.
	if !done && s.stripLongest(s.rv,
		"aríamos", "eríamos", "iríamos", "ássemos", "êssemos", "íssemos",
		"aríeis", "eríeis", "iríeis", "áramos", "éramos", "íramos",
		"aremos", "eremos", "iremos", "áreis", "éreis", "íreis",
		"ariam", "eriam", "iriam", "arias", "erias", "irias",
		"aram", "eram", "iram", "asse", "esse", "isse", "aste", "este", "iste",
		"arei", "erei", "irei", "ando", "endo", "indo", "adas", "idas", "ados", "idos",
		"ada", "ida", "ado", "ido", "ava", "amos", "ais", "eis", "ar", "er", "ir",
		"as", "es", "is", "am", "em", "ou", "eu", "iu", "o", "a", "e", "i") != "" {
		done = true
	}
	// Step 3: residual.
	if !done {
		s.stripLongest(s.rv, "os", "as", "o", "a", "e")
	}
	out := s.String()
	out = strings.ReplaceAll(out, "ç", "c")
	return stripAccents(out, latinAccentStrip)
}

// --- Italian -----------------------------------------------------------------

func stemItalian(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	s := newStem(word, "aeiouàèéìòù")
	s.romanceRV(false)
	done := false
	if s.stripLongest(s.r2, "amente", "amenti", "amento", "azioni", "azione", "atrice", "atrici",
		"abile", "abili", "ibile", "ibili", "amente", "anza", "anze", "enza", "enze",
		"anza", "iche", "ichi", "ica", "ico", "ismo", "ismi", "ista", "iste", "isti",
		"ità", "ivo", "iva", "ivi", "ive") != "" {
		done = true
	}
	if !done && s.stripLongest(s.rv,
		"erebbero", "irebbero", "assero", "erebbe", "irebbe", "assimo", "assero",
		"eranno", "iranno", "erebbe", "erei", "eresti", "eremmo", "ereste",
		"assero", "assi", "asse", "assi", "ando", "endo", "erei", "erai",
		"ano", "ono", "ate", "ete", "ite", "ato", "eto", "ito", "ata", "eta", "ita",
		"are", "ere", "ire", "avo", "evo", "ivo", "ava", "eva", "iva",
		"o", "a", "e", "i", "ò", "à") != "" {
		done = true
	}
	if !done {
		s.stripLongest(s.rv, "a", "e", "i", "o", "à", "è", "ì", "ò")
	}
	return stripAccents(s.String(), latinAccentStrip)
}

// --- Dutch -------------------------------------------------------------------

func stemDutch(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	word = stripAccents(word, map[rune]rune{'ä': 'a', 'ë': 'e', 'ï': 'i', 'ö': 'o', 'ü': 'u', 'á': 'a', 'é': 'e', 'í': 'i', 'ó': 'o', 'ú': 'u'})
	s := newStem(word, "aeiouyè")
	if s.r1 < 3 {
		s.r1 = 3
	}
	if s.r2 < 3 {
		s.r2 = 3
	}
	// Step 1.
	if s.replaceLongest(s.r1, "heid", "heden") == "" {
		if start := s.suffixAt("ene", s.r1); start >= 0 {
			s.w = s.w[:start]
		} else if start := s.suffixAt("en", s.r1); start >= 0 && start > 0 && !s.vowels[s.w[start-1]] {
			s.w = s.w[:start]
		} else if start := s.suffixAt("s", s.r1); start >= 0 && start > 0 && !s.vowels[s.w[start-1]] && s.w[start-1] != 'j' {
			s.w = s.w[:start]
		}
	}
	// Step 2: final e in R1 after non-vowel.
	if start := s.suffixAt("e", s.r1); start >= 0 && start > 0 && !s.vowels[s.w[start-1]] {
		s.w = s.w[:start]
	}
	// Step 3a: heid in R2.
	s.stripLongest(s.r2, "heid")
	// Step 3b: end/ing in R2 (+ ig not preceded by e).
	if s.stripLongest(s.r2, "end", "ing") != "" {
		if start := s.suffixAt("ig", s.r2); start >= 0 && (start == 0 || s.w[start-1] != 'e') {
			s.w = s.w[:start]
		}
	}
	// Step 4: undouble final double consonant.
	if n := len(s.w); n >= 2 && s.w[n-1] == s.w[n-2] && !s.vowels[s.w[n-1]] {
		s.w = s.w[:n-1]
	}
	return s.String()
}

// --- Russian -----------------------------------------------------------------

func stemRussian(word string) string {
	if len([]rune(word)) <= 2 {
		return word
	}
	s := newStem(word, "аеёиоуыэюя")
	// RV: after first vowel.
	s.rv = len(s.w)
	for i, r := range s.w {
		if s.vowels[r] {
			s.rv = i + 1
			break
		}
	}
	// Step 1: perfective gerund.
	gerund := s.stripLongest(s.rv, "ывшись", "ившись", "ывши", "ивши", "ыв", "ив", "вшись", "вши", "в")
	if gerund == "" {
		// Reflexive.
		s.stripLongest(s.rv, "ся", "сь")
		// Adjectival (incl. participle endings abbreviated).
		adj := s.stripLongest(s.rv,
			"ейшего", "ейшему", "ейшим", "ейшем", "ейшая", "ейшее", "ейшие", "ейший",
			"ого", "его", "ому", "ему", "ым", "ом", "ей", "ой", "аа", "яя", "юю",
			"ая", "яя", "ое", "ее", "ые", "ие", "ый", "ий", "ой", "ою", "ею",
			"аю", "яю", "ою", "ею", "ую", "юю", "аа", "яя", "ою", "ею",
			"ых", "их", "ым", "им", "ом", "ем", "ой", "ей",
			"а", "я", "ю", "у", "е", "и", "о", "ы")
		// The single-letter adjective endings above are too aggressive
		// alone; they only fire when nothing longer matched, matching
		// noun-step behavior for common cases.
		if adj == "" {
			verb := s.stripLongest(s.rv,
				"ейте", "уйте", "ете", "ешь", "ет", "ем", "ут", "ют",
				"ла", "ло", "ли", "л", "ена", "ено", "ены",
				"ила", "ило", "или", "ил", "ить", "ишь", "ит", "им", "ите", "ят",
				"ует", "уют", "ую", "нно", "ть", "ти")
			if verb == "" {
				s.stripLongest(s.rv, "иями", "ями", "ами", "ией", "иям", "ием", "иях",
					"ов", "ев", "ам", "ям", "ах", "ях", "ом", "ем",
					"а", "я", "ю", "у", "е", "и", "о", "ы", "й", "ь")
			}
		}
	}
	// Step 2: residual и.
	s.stripLongest(s.rv, "и")
	// Step 3: derivational ость/ост in R2.
	s.stripLongest(s.r2, "ость", "ост")
	// Step 4: superlative / нн undouble / soft sign.
	s.stripLongest(s.rv, "ейше", "ейш")
	if n := len(s.w); n >= 2 && s.w[n-1] == 'н' && s.w[n-2] == 'н' {
		s.w = s.w[:n-1]
	}
	s.stripLongest(s.rv, "ь")
	return s.String()
}
