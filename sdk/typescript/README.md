# LookupX TypeScript client

Fetch-based client (Node 18+ / browsers), no runtime dependencies.

```bash
npm install @oarkflow/lookupx
# from this repo: cd sdk/typescript && npm install && npm run build
```

```ts
import { LookupXClient, LookupXError } from "@oarkflow/lookupx";

const client = new LookupXClient({
  baseUrl: "http://127.0.0.1:8089",
  apiKey: "YOUR_API_KEY",
});

await client.createIndex("products", {
  title: { kind: "text", indexed: true, stored: true, lowercase: true, phrase: true },
  category: { kind: "keyword", indexed: true, stored: true, lowercase: true, facetable: true },
  price: { kind: "float", indexed: true, stored: true, sortable: true },
});

await client.bulk("products", {
  p1: { title: "Wireless mechanical keyboard", category: "keyboards", price: 120 },
  p2: { title: "Wireless ergonomic mouse", category: "mice", price: 45 },
});

try {
  const res = await client.search("products", {
    type: "multi_match",
    fields: ["title"],
    text: "wireless keyboard",
    verbose: true,
    limit: 10,
    aggregations: [{ name: "by_category", field: "category", type: "terms" }],
    highlight: { fields: ["title"] },
    explain: true,
  });
  for (const hit of res.hits) console.log(hit.score.toFixed(3), hit.doc?.title);
  console.log("total", res.total, res.aggregations?.by_category.buckets);
} catch (err) {
  if (err instanceof LookupXError) console.error(err.status, err.code, err.message, err.requestId);
  throw err;
}
```

Covered: health, index create/delete/list, doc upsert/get/patch/delete,
bulk NDJSON, search (full query DSL), count, delete-by-query, suggest,
analyze, percolator register/delete/match. Full query reference:
`docs/http-api.md` in the server repository.
