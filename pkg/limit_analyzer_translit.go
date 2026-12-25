package lookupx

import "strings"

// Transliterate folds text toward Latin/ASCII. Coverage (honest subset, NOT
// full ICU Any-Latin):
//   - Latin Extended (via the existing fold table) incl. ß->ss, æ->ae,
//     œ->oe, þ->th, ð->d, đ->d, ł->l, ø->o; combining diacritics dropped.
//   - Ligatures ﬀ ﬁ ﬂ ﬃ ﬄ ﬅ ﬆ Ĳ/ĳ; fullwidth forms -> ASCII.
//   - Greek (incl. tonos/dialytika forms): α->a β->b γ->g δ->d ε->e ζ->z
//     η->e θ->th ι->i κ->k λ->l μ->m ν->n ξ->x ο->o π->p ρ->r σ/ς->s τ->t
//     υ->y φ->ph χ->kh ψ->ps ω->o.
//   - Cyrillic (Russian + Ukrainian/Belarusian letters): ж->zh х->kh ц->ts
//     ч->ch ш->sh щ->shch ю->yu я->ya ё->yo є->ye ї->yi ґ->g, ъ/ь dropped.
//   - Devanagari -> simplified Latin romanization with inherent-vowel and
//     virama handling (नेपाल -> nepaala, काठमाडौं -> kaathamaadaun). This is
//     a search-folding romanization, not ISO 15919: no schwa deletion, so
//     word-final inherent "a" is retained; anusvara -> n, visarga -> h.
//   - Devanagari digits -> ASCII digits.
//
// Other scripts (CJK, Arabic, Hebrew, Armenian, Georgian, Thai, ...) pass
// through unchanged.
func Transliterate(s string) string {
	// Fast path: pure ASCII.
	ascii := true
	for i := 0; i < len(s); i++ {
		if s[i] >= 128 {
			ascii = false
			break
		}
	}
	if ascii {
		return s
	}
	runes := []rune(s)
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if isDevanagariConsonant(r) {
			// Consonant + optional nukta + matra/virama handling.
			base := devaConsonants[r]
			j := i + 1
			if j < len(runes) && runes[j] == '़' { // nukta
				if nb, ok := devaNukta[r]; ok {
					base = nb
				}
				j++
			}
			switch {
			case j < len(runes) && runes[j] == '्': // virama: no inherent vowel
				b.WriteString(base)
				i = j
			case j < len(runes) && devaMatras[runes[j]] != "":
				b.WriteString(base)
				b.WriteString(devaMatras[runes[j]])
				i = j
			default:
				b.WriteString(base)
				b.WriteByte('a') // inherent vowel
				i = j - 1
			}
			continue
		}
		if v, ok := translitRune(r); ok {
			b.WriteString(v)
			continue
		}
		b.WriteString(foldRune(r))
	}
	return b.String()
}

func translitRune(r rune) (string, bool) {
	if v, ok := translitMap[r]; ok {
		return v, true
	}
	// Devanagari independent vowels / signs / digits.
	if v, ok := devaStandalone[r]; ok {
		return v, true
	}
	return "", false
}

var translitMap = buildTranslitMap()

func buildTranslitMap() map[rune]string {
	m := map[rune]string{}
	add := func(pairs string) {
		// "α=a β=b ..." space-separated rune=value entries.
		for _, p := range strings.Fields(pairs) {
			k, v, ok := strings.Cut(p, "=")
			if !ok {
				continue
			}
			kr := []rune(k)
			if len(kr) == 1 {
				if v == "-" {
					v = ""
				}
				m[kr[0]] = v
			}
		}
	}
	// Greek lowercase + tonos/dialytika.
	add("α=a β=b γ=g δ=d ε=e ζ=z η=e θ=th ι=i κ=k λ=l μ=m ν=n ξ=x ο=o π=p ρ=r σ=s ς=s τ=t υ=y φ=ph χ=kh ψ=ps ω=o")
	add("ά=a έ=e ή=e ί=i ό=o ύ=y ώ=o ϊ=i ΐ=i ϋ=y ΰ=y")
	// Greek uppercase.
	add("Α=A Β=B Γ=G Δ=D Ε=E Ζ=Z Η=E Θ=Th Ι=I Κ=K Λ=L Μ=M Ν=N Ξ=X Ο=O Π=P Ρ=R Σ=S Τ=T Υ=Y Φ=Ph Χ=Kh Ψ=Ps Ω=O")
	add("Ά=A Έ=E Ή=E Ί=I Ό=O Ύ=Y Ώ=O Ϊ=I Ϋ=Y")
	// Cyrillic lowercase (Russian + Ukrainian/Belarusian).
	add("а=a б=b в=v г=g д=d е=e ё=yo ж=zh з=z и=i й=y к=k л=l м=m н=n о=o п=p р=r с=s т=t у=u ф=f х=kh ц=ts ч=ch ш=sh щ=shch ъ=- ы=y ь=- э=e ю=yu я=ya")
	add("є=ye і=i ї=yi ґ=g ў=u ђ=dj ѓ=gj ѕ=dz ј=j љ=lj њ=nj ћ=c џ=dzh")
	// Cyrillic uppercase.
	add("А=A Б=B В=V Г=G Д=D Е=E Ё=Yo Ж=Zh З=Z И=I Й=Y К=K Л=L М=M Н=N О=O П=P Р=R С=S Т=T У=U Ф=F Х=Kh Ц=Ts Ч=Ch Ш=Sh Щ=Shch Ъ=- Ы=Y Ь=- Э=E Ю=Yu Я=Ya")
	add("Є=Ye І=I Ї=Yi Ґ=G Ў=U Ђ=Dj Ѓ=Gj Ѕ=Dz Ј=J Љ=Lj Њ=Nj Ћ=C Џ=Dzh")
	// Ligatures and Latin specials not in the fold table.
	add("ﬀ=ff ﬁ=fi ﬂ=fl ﬃ=ffi ﬄ=ffl ﬅ=st ﬆ=st Ĳ=IJ ĳ=ij ƒ=f ſ=s")
	// Fullwidth space and common punctuation folds.
	m['　'] = " "
	return m
}

// --- Devanagari -------------------------------------------------------------

func isDevanagariConsonant(r rune) bool {
	_, ok := devaConsonants[r]
	return ok
}

var devaConsonants = map[rune]string{
	'क': "k", 'ख': "kh", 'ग': "g", 'घ': "gh", 'ङ': "ng",
	'च': "ch", 'छ': "chh", 'ज': "j", 'झ': "jh", 'ञ': "ny",
	'ट': "t", 'ठ': "th", 'ड': "d", 'ढ': "dh", 'ण': "n",
	'त': "t", 'थ': "th", 'द': "d", 'ध': "dh", 'न': "n",
	'प': "p", 'फ': "ph", 'ब': "b", 'भ': "bh", 'म': "m",
	'य': "y", 'र': "r", 'ल': "l", 'व': "v",
	'श': "sh", 'ष': "sh", 'स': "s", 'ह': "h",
	'ळ': "l",
}

// Nukta-modified consonants (base consonant rune -> romanization).
var devaNukta = map[rune]string{
	'क': "q", 'ख': "kh", 'ग': "gh", 'ज': "z", 'ड': "r", 'ढ': "rh", 'फ': "f",
}

// Dependent vowel signs (matras).
var devaMatras = map[rune]string{
	'ा': "aa", 'ि': "i", 'ी': "ee", 'ु': "u", 'ू': "oo", 'ृ': "ri",
	'े': "e", 'ै': "ai", 'ो': "o", 'ौ': "au", 'ॅ': "e", 'ॉ': "o",
}

var devaStandalone = map[rune]string{
	// Independent vowels.
	'अ': "a", 'आ': "aa", 'इ': "i", 'ई': "ee", 'उ': "u", 'ऊ': "oo",
	'ऋ': "ri", 'ए': "e", 'ऐ': "ai", 'ओ': "o", 'औ': "au", 'ऍ': "e", 'ऑ': "o",
	// Signs.
	'ं': "n", // anusvara
	'ँ': "n", // candrabindu
	'ः': "h", // visarga
	'ऽ': "'", // avagraha
	'।': " ", // danda
	'॥': " ",
	// Digits.
	'०': "0", '१': "1", '२': "2", '३': "3", '४': "4",
	'५': "5", '६': "6", '७': "7", '८': "8", '९': "9",
}
