package lookupx

import (
	"fmt"
	"strings"
	"testing"
)

func BenchmarkMatchCommon20k(b *testing.B) {
	ix, err := New(Config{DisableSource: true, Schema: Schema{Fields: map[string]FieldOptions{
		"body": {Kind: FieldText, Indexed: true, Lowercase: true, Phrase: true, TermSearch: true},
	}}})
	if err != nil {
		b.Fatal(err)
	}
	words := []string{"wireless", "keyboard", "mouse", "monitor", "laptop", "cable", "battery", "screen", "router", "server", "cloud", "backup", "security", "software", "hardware", "device"}
	for i := 0; i < 20000; i++ {
		var sb strings.Builder
		for j := 0; j < 50; j++ {
			sb.WriteString(words[(i*7+j*j)%len(words)])
			sb.WriteByte(' ')
		}
		if err := ix.Upsert(fmt.Sprint(i), Document{"body": sb.String()}); err != nil {
			b.Fatal(err)
		}
	}
	q := Match{Field: "body", Text: "wireless keyboard"}
	res := ix.Search(SearchRequest{Query: q, Limit: 10})
	b.Logf("total=%d top=%.3f", res.Total, res.Hits[0].Score)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ix.Search(SearchRequest{Query: q, Limit: 10})
	}
}
