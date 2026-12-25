# LookupX Python client

Urllib-based client, no dependencies (Python 3.9+).

```bash
pip install lookupx-client
# from this repo: pip install ./sdk/python
```

```python
from lookupx_client import LookupXClient, LookupXError

client = LookupXClient("http://127.0.0.1:8089", api_key="YOUR_API_KEY")

client.create_index("products", {
    "title": {"kind": "text", "indexed": True, "stored": True, "lowercase": True, "phrase": True},
    "category": {"kind": "keyword", "indexed": True, "stored": True, "lowercase": True, "facetable": True},
    "price": {"kind": "float", "indexed": True, "stored": True, "sortable": True},
})

client.bulk("products", {
    "p1": {"title": "Wireless mechanical keyboard", "category": "keyboards", "price": 120},
    "p2": {"title": "Wireless ergonomic mouse", "category": "mice", "price": 45},
})

try:
    res = client.search("products", {
        "type": "multi_match", "fields": ["title"], "text": "wireless keyboard",
        "verbose": True, "limit": 10,
        "aggregations": [{"name": "by_category", "field": "category", "type": "terms"}],
        "highlight": {"fields": ["title"]},
        "explain": True,
    })
    for hit in res["hits"]:
        print(f"{hit['score']:.3f}", hit["doc"]["title"])
    print("total", res["total"], res["aggregations"]["by_category"]["buckets"])
except LookupXError as err:
    print(err.status, err.code, err.message, err.request_id)
    raise
```

Covered: health, index create/delete/list, doc upsert/get/patch/delete,
bulk NDJSON, search (full query DSL), count, delete-by-query, suggest,
analyze, percolator register/delete/match. Full query reference:
`docs/http-api.md` in the server repository.
