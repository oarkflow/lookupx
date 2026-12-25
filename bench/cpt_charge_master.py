#!/usr/bin/env python3
"""Create shared exact/prefix/text/range/page inputs from a synthetic CPT fixture."""
import argparse
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="/tmp/lookupx-cpt-bench", help="directory for shared JSONL data and query manifest")
    parser.add_argument("--rows", type=int, default=10000)
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    subprocess.run([
        sys.executable,
        str(ROOT / "bench/scala/generate_fulltext_fixture.py"),
        "--rows", str(args.rows), "--out", str(out),
    ], check=True)
    shutil.copyfile(out / "generic-queries.jsonl", out / "queries.jsonl")
    print(f"selected the 8-query exact/prefix/contains/phrase/text/range/page manifest in {out}")


if __name__ == "__main__":
    main()
