#!/usr/bin/env python3
"""Generate shared CPT-like data and FullTextDao-compatible query cases."""
import argparse
import json
from pathlib import Path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/tmp/lookupx-fulltext-bench")
    ap.add_argument("--rows", type=int, default=10000)
    args = ap.parse_args()
    if args.rows < 1:
        ap.error("--rows must be positive")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    prefix_count = contains_count = office_count = range_count = 0
    with (out / "dataset.jsonl").open("w") as stream:
        for i in range(args.rows):
            code = f"992{i:03d}" if i < 1000 else f"{1000000 + i}"
            wid = 100100 + (i % 16)
            if wid == 100100:
                prefix_count += code.startswith("992")
                contains_count += "200" in code
            office_count += i % 4 in (0, 1)
            range_count += 50 <= 10 + i % 100 <= 60
            desc = ("Established patient office visit level four" if i % 4 == 0 else
                    "New patient office visit level three" if i % 4 == 1 else
                    "Diagnostic laboratory procedure panel" if i % 4 == 2 else
                    "Therapeutic service follow up")
            row = {
                "id": f"{code}:{wid}",
                "fields": {
                    "cpt_code": code,
                    "patient_status": f"status-{i % 3}",
                    "event_dos": f"2025-{(i % 12) + 1:02d}-01",
                    "work_item_id": str(wid),
                    "owner_id": str(wid),
                    "client_proc_desc": desc,
                    "category": f"cat-{i % 8}",
                    "price": str(10 + (i % 100)),
                },
            }
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    queries = [
        {"type": "prefix", "name": "cpt-code-exact-and-prefix", "field": "cpt_code", "value": "992000", "work_item_id": "100100", "owner_id": "100100", "limit": 100},
        {"type": "prefix", "name": "cpt-code-prefix", "field": "cpt_code", "value": "992", "work_item_id": "100100", "owner_id": "100100", "limit": 100},
        {"type": "prefix", "name": "description-token-prefix", "field": "client_proc_desc", "value": "establ", "work_item_id": "100100", "owner_id": "100100", "limit": 100},
        {"type": "prefix", "name": "description-office-prefix", "field": "client_proc_desc", "value": "offic", "work_item_id": "100100", "owner_id": "100100", "limit": 100},
    ]
    with (out / "queries.jsonl").open("w") as stream:
        work_items = (args.rows + 15) // 16
        for query, count in zip(queries, [1, prefix_count, work_items, work_items], strict=True):
            query["expected_hits"] = min(query["limit"], count)
            stream.write(json.dumps(query, separators=(",", ":")) + "\n")
    all_fields = ["cpt_code", "patient_status", "event_dos", "work_item_id", "owner_id", "client_proc_desc", "category", "price"]
    with (out / "dataset.jsonl").open() as stream:
        first = json.loads(stream.readline())["fields"]
    generic_queries = [
        {"type": "composite", "name": "exact-composite", "fields": {field: first[field] for field in all_fields}, "limit": 10},
        {"type": "term", "name": "exact-cpt-code", "field": "cpt_code", "value": "992000", "owner_id": "100100", "limit": 10},
        {"type": "prefix", "name": "cpt-code-prefix", "field": "cpt_code", "value": "992", "owner_id": "100100", "limit": 50},
        {"type": "contains", "name": "cpt-code-contains", "field": "cpt_code", "value": "200", "owner_id": "100100", "limit": 50},
        {"type": "phrase", "name": "description-phrase", "field": "client_proc_desc", "value": "office visit", "limit": 50},
        {"type": "text", "name": "description-or", "field": "client_proc_desc", "value": "office patient", "limit": 50},
        {"type": "range", "name": "price-range", "field": "price", "gte": "50", "lte": "60", "limit": 50},
        {"type": "page", "name": "status-offset-page", "field": "patient_status", "value": "status-0", "offset": 100, "limit": 25},
    ]
    with (out / "generic-queries.jsonl").open("w") as stream:
        counts = [1, 1, prefix_count, contains_count, office_count, office_count,
                  range_count, (args.rows + 2) // 3]
        for query, count in zip(generic_queries, counts, strict=True):
            query["expected_hits"] = min(query["limit"], max(0, count - query.get("offset", 0)))
            stream.write(json.dumps(query, separators=(",", ":")) + "\n")
    print(f"wrote {args.rows} rows, {len(queries)} autocomplete queries, and {len(generic_queries)} general queries to {out}")


if __name__ == "__main__":
    main()
