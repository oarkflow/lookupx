# Query guide

Queries are Go values (embedded) or JSON objects (HTTP, see
[http-api.md](http-api.md)). `SearchRequest` carries the query plus
`Limit`, `Offset`, `AfterDocID` (keyset pagination), `SkipTotal`,
`WithDocs`, `Sort`, `Facets`, `Projection`, and `Profile`.

## Query types

| Go type | JSON `type` | Meaning |
|---|---|---|
| `MatchAll{}` | `match_all` | all live documents |
| `Term{Field, Value}` | `term` | exact term (analyzed token for text fields) |
| `Terms{Field, Values}` | `terms` / `in` | any of the values |
| `Prefix{Field, Value}` | `prefix` | term prefix |
| `Suffix{Field, Value}` | `suffix` | term suffix |
| `Contains{Field, Value}` | `contains` | substring via n-gram index (field needs `Ngram`) |
| `Fuzzy{Field, Value, Distance, LimitTerms}` | `fuzzy` | Levenshtein within distance (field needs `Fuzzy`) |
| `Phrase{Field, Value, Slop}` | `phrase` | ordered phrase, optional slop |
| `Proximity{Field, Terms, Slop, Ordered}` | `proximity` | terms within a window |
| `Range{Field, GTE, GT, LTE, LT}` | `range` | numeric/time range |
| `Exists{Field}` / `Missing{Field}` | `exists` / `missing` | field presence |
| `Bool{Must, Should, Filter, MustNot, MinShouldMatch}` | `bool` | boolean combination |
| `And{...}` / `Or{...}` / `Not{Q}` | `and` / `or` | set operations |
| `GlobalTerm{Words, Fields, Fuzzy}` | — (use `term=` lookup param) | BM25-ranked fulltext across term-search fields |
| `VectorQuery{Field, Vector, K, Metric, Filter}` | `vector` | vector similarity (cosine/dot/l2) |
| `CIDR{Field, Value}` | `cidr` | IPv4 CIDR containment |
| `DomainWildcard{Field, Pattern}` | `domain_wildcard` | domain suffix wildcard |
| `Simple(field, expr)` | `simple` | `+required -excluded prefix* *suffix term~1` mini-syntax |

Notes and honest limits (see [limitations.md](limitations.md)):

- Ranked BM25 scoring is provided by `GlobalTerm`; other query types are
  primarily set-retrieval. Facets and sort can be combined with search
  requests — check current behavior in tests before relying on ranked
  order with facets/sort.
- Prefix/suffix/contains/fuzzy/phrase need the corresponding per-field
  option enabled at index-definition time (they build derived structures).
- Analyzers: standard, stopword, stem, CJK, Devanagari profiles, plus a
  synonym registry. Query-side analysis coverage is being unified —
  test your analyzer + query combination.
- No geo, nested, percolator, more-like-this, function-score, or
  suggest/autocomplete queries yet (see `../ROADMAP.md`).

## Examples

```go
// Ranked fulltext with facets
res := ix.Search(lookupx.SearchRequest{
	Query:    lookupx.GlobalTerm{Words: []string{"wireless", "keyboard"}},
	Limit:    10,
	WithDocs: true,
	Facets:   []string{"category"},
})

// Boolean filter + range, sorted
res = ix.Search(lookupx.SearchRequest{
	Query: lookupx.Bool{Filter: []lookupx.Query{
		lookupx.Term{Field: "category", Value: "keyboards"},
		lookupx.Range{Field: "price", LTE: 100.0},
	}},
	Sort:     []lookupx.SortField{{Field: "price"}},
	WithDocs: true,
})

// Keyset pagination: pass the last hit's DocID as AfterDocID
res = ix.Search(lookupx.SearchRequest{
	Query: lookupx.MatchAll{}, Limit: 100, AfterDocID: lastDocID,
})
```

Low-allocation paths (`SearchInto`, `CollectTerm`, `EachTerm`, iterator
APIs) reuse caller buffers for hot loops; see package documentation.
