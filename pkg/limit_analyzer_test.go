package lookupx

import (
	"reflect"
	"testing"
)

func termsOf(toks []AnalyzedToken) []string {
	out := []string{}
	for _, t := range toks {
		out = append(out, t.Term)
	}
	return out
}

func TestAnalyzerSpecPipelineHTMLStopStem(t *testing.T) {
	spec := AnalyzerSpec{
		CharFilters: []CharFilterSpec{{Type: "html_strip"}},
		Tokenizer:   TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{
			{Type: "lowercase"}, {Type: "stop"}, {Type: "stem", Language: "english"},
		},
	}
	if err := spec.Validate(); err != nil {
		t.Fatal(err)
	}
	toks := spec.AnalyzeTokens("<p>The <b>running</b> dogs &amp; cats</p>")
	if got, want := termsOf(toks), []string{"run", "dog", "cat"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("terms %v want %v", got, want)
	}
	// Stopword gap: "the" at position 0 removed, running keeps position 1.
	if toks[0].Position != 1 {
		t.Fatalf("position gap lost: %+v", toks)
	}
	// Offsets point into the original HTML.
	src := "<p>The <b>running</b> dogs &amp; cats</p>"
	if src[toks[0].Start:toks[0].End] != "running" {
		t.Fatalf("offset wrong: %q", src[toks[0].Start:toks[0].End])
	}
}

func TestAnalyzerSpecMappingCharFilterOffsets(t *testing.T) {
	spec := AnalyzerSpec{
		CharFilters:  []CharFilterSpec{{Type: "mapping", Rules: []string{"& => and", "ß => ss"}}},
		Tokenizer:    TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{{Type: "lowercase"}},
	}
	toks := spec.AnalyzeTokens("Fish & Chips")
	if got, want := termsOf(toks), []string{"fish", "and", "chips"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("terms %v want %v", got, want)
	}
	if toks[1].Start != 5 || toks[1].End != 6 {
		t.Fatalf("mapped offset %+v, want start 5 end 6 (&)", toks[1])
	}
}

func TestAnalyzerSpecTokenizers(t *testing.T) {
	cases := []struct {
		spec TokenizerSpec
		in   string
		want []string
	}{
		{TokenizerSpec{Type: "keyword"}, "Hello World", []string{"Hello World"}},
		{TokenizerSpec{Type: "whitespace"}, "a  b\tc", []string{"a", "b", "c"}},
		{TokenizerSpec{Type: "ngram", MinGram: 2, MaxGram: 2}, "cat", []string{"ca", "at"}},
		{TokenizerSpec{Type: "edge_ngram", MinGram: 1, MaxGram: 3}, "cat dog", []string{"c", "ca", "cat", "d", "do", "dog"}},
		{TokenizerSpec{Type: "path_hierarchy"}, "/a/b/c", []string{"/a", "/a/b", "/a/b/c"}},
		{TokenizerSpec{Type: "path_hierarchy", Delimiter: "-"}, "a-b-c", []string{"a", "a-b", "a-b-c"}},
		{TokenizerSpec{Type: "standard"}, "hello-world 3.14 don't", []string{"hello", "world", "3.14", "dont"}},
	}
	for _, c := range cases {
		spec := AnalyzerSpec{Tokenizer: c.spec}
		if got := termsOf(spec.AnalyzeTokens(c.in)); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s %q: got %v want %v", c.spec.Type, c.in, got, c.want)
		}
	}
}

func TestAnalyzerSpecTokenFilters(t *testing.T) {
	mk := func(tf TokenFilterSpec) AnalyzerSpec {
		return AnalyzerSpec{Tokenizer: TokenizerSpec{Type: "standard"},
			TokenFilters: []TokenFilterSpec{{Type: "lowercase"}, tf}}
	}
	cases := []struct {
		spec AnalyzerSpec
		in   string
		want []string
	}{
		{mk(TokenFilterSpec{Type: "asciifolding"}), "Café Straße", []string{"cafe", "strasse"}},
		{mk(TokenFilterSpec{Type: "transliteration"}), "Москва Αθήνα", []string{"moskva", "athena"}},
		{mk(TokenFilterSpec{Type: "truncate", Length: 3}), "abcdef gh", []string{"abc", "gh"}},
		{mk(TokenFilterSpec{Type: "length", Min: 3, Max: 4}), "a ab abc abcd abcde", []string{"abc", "abcd"}},
		{mk(TokenFilterSpec{Type: "unique"}), "a b a c b", []string{"a", "b", "c"}},
		{mk(TokenFilterSpec{Type: "reverse"}), "abc de", []string{"cba", "ed"}},
		{mk(TokenFilterSpec{Type: "synonym", Rules: []string{"fast, quick", "car => automobile"}}),
			"fast car", []string{"fast", "quick", "car", "automobile"}},
		{mk(TokenFilterSpec{Type: "phonetic", Encoder: "soundex"}), "Robert Rupert", []string{"R163", "R163"}},
	}
	for _, c := range cases {
		if got := termsOf(c.spec.AnalyzeTokens(c.in)); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%+v %q: got %v want %v", c.spec.TokenFilters, c.in, got, c.want)
		}
	}
	// Synonym expansion is same-position.
	toks := mk(TokenFilterSpec{Type: "synonym", Synonyms: map[string][]string{"fast": {"quick"}}}).AnalyzeTokens("fast car")
	if toks[1].Term != "quick" || toks[1].Position != 0 || toks[2].Position != 1 {
		t.Fatalf("synonym positions %+v", toks)
	}
	// Shingle with unigrams.
	sh := mk(TokenFilterSpec{Type: "shingle", Min: 2, Max: 2})
	if got, want := termsOf(sh.AnalyzeTokens("a b c")), []string{"a", "a b", "b", "b c", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("shingle %v want %v", got, want)
	}
	noUni := false
	sh2 := mk(TokenFilterSpec{Type: "shingle", Min: 2, Max: 3, OutputUnigrams: &noUni})
	if got, want := termsOf(sh2.AnalyzeTokens("a b c")), []string{"a b", "a b c", "b c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("shingle no-unigram %v want %v", got, want)
	}
	// Phonetic non-replace keeps original + code same position.
	rep := false
	ph := mk(TokenFilterSpec{Type: "phonetic", Encoder: "metaphone", Replace: &rep})
	toks = ph.AnalyzeTokens("smith")
	if len(toks) != 2 || toks[0].Term != "smith" || toks[1].Term != "SM0" || toks[1].Position != 0 {
		t.Fatalf("phonetic preserve %+v", toks)
	}
}

func TestAnalyzerSpecRegistrationAndFieldUse(t *testing.T) {
	spec := AnalyzerSpec{
		Tokenizer:    TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{{Type: "lowercase"}, {Type: "stem", Language: "spanish"}},
	}
	if err := RegisterAnalyzerSpec("limit_test_es", spec); err != nil {
		t.Fatal(err)
	}
	if err := RegisterAnalyzerSpec("limit_bad", AnalyzerSpec{Tokenizer: TokenizerSpec{Type: "nope"}}); err == nil {
		t.Fatal("expected validation error")
	}
	// RegisterAnalyzer(name, spec) also works (spec implements Analyzer).
	RegisterAnalyzer("limit_test_es2", spec)

	opt := FieldOptions{Kind: FieldText, Analyzer: "limit_test_es", Lowercase: true}
	toks := analyzeTokens(opt, "Universidades corriendo", false)
	if got, want := termsOf(toks), []string{"univers", "corr"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("field analyzer terms %v want %v", got, want)
	}
	// Built-in language analyzers resolve by name.
	for _, lang := range []string{"spanish", "french", "german", "portuguese", "italian", "dutch", "russian", "english"} {
		o := FieldOptions{Kind: FieldText, Analyzer: lang, Lowercase: true}
		if len(analyzeTokens(o, "test", false)) == 0 {
			t.Errorf("builtin analyzer %s produced no tokens", lang)
		}
	}
}

func TestPhoneticVectors(t *testing.T) {
	soundex := map[string]string{
		"Robert": "R163", "Rupert": "R163", "Ashcraft": "A261", "Tymczak": "T522",
		"Pfister": "P236", "Jackson": "J250", "Washington": "W252", "Lee": "L000",
		"Gutierrez": "G362", "Smith": "S530", "Smyth": "S530",
	}
	for in, want := range soundex {
		if got := Soundex(in); got != want {
			t.Errorf("Soundex(%q)=%s want %s", in, got, want)
		}
	}
	metaphone := map[string]string{
		"Smith": "SM0", "Smyth": "SM0", "phone": "FN", "knight": "NT",
		"write": "RT", "school": "SKL", "xavier": "SFR", "dumb": "TM",
		"Schmidt": "SKMTT", "Catherine": "K0RN", "Katherine": "K0RN",
	}
	for in, want := range metaphone {
		if got := Metaphone(in); got != want {
			t.Errorf("Metaphone(%q)=%s want %s", in, got, want)
		}
	}
}

func TestTransliterate(t *testing.T) {
	cases := map[string]string{
		"Café":       "Cafe",
		"Straße":     "Strasse",
		"Æsop œuvre": "AEsop oeuvre",
		"Αθήνα":      "Athena",
		"Москва":     "Moskva",
		"Київ":       "Kiyiv",
		"ﬁle ﬂow":    "file flow",
		"Ｈｅｌｌｏ":      "Hello",
		"नेपाल":      "nepaala",
		"काठमाडौं":   "kaathamaadaun",
		"हिन्दी":     "hindee",
		"२०२६":       "2026",
		"plain":      "plain",
	}
	for in, want := range cases {
		if got := Transliterate(in); got != want {
			t.Errorf("Transliterate(%q)=%q want %q", in, got, want)
		}
	}
}

func TestLanguageStemmers(t *testing.T) {
	cases := []struct{ lang, in, want string }{
		{"spanish", "universidades", "univers"},
		{"spanish", "corriendo", "corr"},
		{"spanish", "hablando", "habl"},
		{"spanish", "rápidamente", "rapid"},
		{"spanish", "perros", "perr"},
		{"french", "chevaux", "cheval"},
		{"french", "universités", "univers"},
		{"french", "nationales", "nation"},
		{"german", "häuser", "haus"},
		{"german", "kindern", "kind"},
		{"german", "schnellsten", "schnell"},
		{"german", "arbeitslosigkeit", "arbeitslos"},
		{"portuguese", "universidades", "univers"},
		{"portuguese", "rapidamente", "rapid"},
		{"portuguese", "correndo", "corr"},
		{"portuguese", "meninos", "menin"},
		{"italian", "università", "univers"},
		{"italian", "rapidamente", "rapid"},
		{"italian", "correndo", "corr"},
		{"italian", "ragazzi", "ragazz"},
		{"dutch", "vrienden", "vriend"},
		{"dutch", "vergaderende", "vergader"},
		{"dutch", "huizen", "huiz"},
		{"russian", "машины", "машин"},
		{"russian", "работает", "работа"},
		{"russian", "красивая", "красив"},
		{"russian", "студенты", "студент"},
		{"english", "running", "run"},
	}
	for _, c := range cases {
		if got := StemWord(c.lang, c.in); got != c.want {
			t.Errorf("StemWord(%s,%q)=%q want %q", c.lang, c.in, got, c.want)
		}
	}
}

// Devanagari regression: combining marks must stay inside tokens through the
// standard tokenizer and the composable pipeline, and the nepali analyzer
// must keep working.
func TestDevanagariRegression(t *testing.T) {
	spec := AnalyzerSpec{
		Tokenizer:    TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{{Type: "lowercase"}},
	}
	toks := spec.AnalyzeTokens("नेपाल काठमाडौं हिन्दी")
	if got, want := termsOf(toks), []string{"नेपाल", "काठमाडौं", "हिन्दी"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("devanagari tokens %v want %v", got, want)
	}
	opt := FieldOptions{Kind: FieldText, Analyzer: "nepali", Lowercase: true}
	if got := termsOf(analyzeTokens(opt, "नेपाल २०२६", false)); len(got) != 2 || got[0] != "नेपाल" {
		t.Fatalf("nepali analyzer %v", got)
	}
	// Transliteration filter makes Devanagari searchable as Latin.
	tr := AnalyzerSpec{
		Tokenizer:    TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{{Type: "transliteration"}},
	}
	if got, want := termsOf(tr.AnalyzeTokens("नेपाल")), []string{"nepaala"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("translit filter %v want %v", got, want)
	}
}

func TestAnalyzedTermsForFieldPartitionStats(t *testing.T) {
	// Stemmed text field: df must be keyed by the analyzed term.
	opt := FieldOptions{Kind: FieldText, Analyzer: "stem", Lowercase: true}
	if got, want := analyzedTermsForField(opt, "Running"), []string{"run"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("analyzedTermsForField stem %v want %v", got, want)
	}
	// Stopword-only word analyzes away.
	optStop := FieldOptions{Kind: FieldText, Analyzer: "stop", Lowercase: true}
	if got := analyzedTermsForField(optStop, "the"); got != nil {
		t.Fatalf("stopword terms %v want nil", got)
	}
	// Keyword field: normalize-only, unchanged behavior.
	optKw := FieldOptions{Kind: FieldKeyword, Lowercase: true}
	if got, want := analyzedTermsForField(optKw, "ABC"), []string{"abc"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("keyword terms %v want %v", got, want)
	}
	// Synonym expansion at query time yields multiple df terms.
	optSyn := FieldOptions{Kind: FieldText, Lowercase: true, Synonyms: map[string][]string{"fast": {"quick"}}}
	got := analyzedTermsForField(optSyn, "fast")
	if len(got) != 2 {
		t.Fatalf("synonym terms %v want 2", got)
	}
}

func TestAnalyzerSpecEndToEndIndex(t *testing.T) {
	if err := RegisterAnalyzerSpec("limit_test_html_es", AnalyzerSpec{
		CharFilters: []CharFilterSpec{{Type: "html_strip"}},
		Tokenizer:   TokenizerSpec{Type: "standard"},
		TokenFilters: []TokenFilterSpec{
			{Type: "lowercase"}, {Type: "stop", Language: "spanish"}, {Type: "stem", Language: "spanish"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	ix, err := New(Config{Schema: Schema{Fields: map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Lowercase: true, Analyzer: "limit_test_html_es", TermSearch: true},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	defer ix.Close()
	if err := ix.Upsert("1", Document{"body": "<p>Las universidades de España</p>"}); err != nil {
		t.Fatal(err)
	}
	res := ix.Search(SearchRequest{Query: Match{Field: "body", Text: "universidad"}, Limit: 10})
	if res.Total != 1 {
		t.Fatalf("spanish stem search total=%d hits=%+v", res.Total, res.Hits)
	}
}
