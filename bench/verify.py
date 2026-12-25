#!/usr/bin/env python3
"""Check complete, ordered result pages against a shared query manifest."""
import argparse
import json
from pathlib import Path


def by_name(items, source):
    queries = {}
    for item in items:
        name = item["name"]
        if name in queries:
            raise SystemExit(f"{source} repeats query {name}")
        queries[name] = item
    if not queries:
        raise SystemExit(f"{source} has no queries")
    return queries


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("left")
    parser.add_argument("right")
    parser.add_argument("--queries", default="benchdata/queries.jsonl")
    args = parser.parse_args()
    left, right = (json.loads(Path(p).read_text()) for p in (args.left, args.right))
    if left["rows"] <= 0 or left["rows"] != right["rows"]:
        raise SystemExit(f"invalid row counts {left['rows']} vs {right['rows']}")
    with Path(args.queries).open() as stream:
        manifest = by_name(map(json.loads, stream), args.queries)
    lq = by_name(left["queries"], args.left)
    rq = by_name(right["queries"], args.right)
    if lq.keys() != manifest.keys() or rq.keys() != manifest.keys():
        raise SystemExit(f"expected {sorted(manifest)}, got {sorted(lq)} and {sorted(rq)}")
    failed = False
    for name, spec in manifest.items():
        a, b = lq[name], rq[name]
        ids = a.get("top_ids", [])
        other = b.get("top_ids", [])
        same = (ids == other and a["hits"] == b["hits"] == len(ids)
                and len(ids) == len(set(ids)) and len(ids) <= spec.get("limit", 10)
                and all(ids) and len(ids) == spec.get("expected_hits", len(ids)))
        print(f"{name}: {'PASS' if same else 'FAIL'}, {a['hits']} vs {b['hits']} hits, "
              f"ordered IDs {'match' if ids == other else 'differ'}")
        if not same:
            failed = True
            for i, (x, y) in enumerate(zip(ids, other)):
                if x != y:
                    print(f"  first difference at rank {i+1}: {x!r} vs {y!r}")
                    break
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
