"""Fixed workload for the pipeline comparison: the 50 benchmark requests plus their 50
paraphrases (benchmarks/results/semantic_cache_cases.csv), shuffled once with seed 260.
Written as workload.tsv: case_id <TAB> text_json (a JSON string, ready to paste into a body)."""
import csv
import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).with_name("workload.tsv")


def build():
    reqs = json.loads((ROOT / "benchmarks/requests.json").read_text())["requests"]
    rows = [(r["request_id"], r["request_text"]) for r in reqs]
    with open(ROOT / "benchmarks/results/semantic_cache_cases.csv", newline="") as f:
        rows += [(f"{r['source_request']}-para", r["text"]) for r in csv.DictReader(f) if r["group"] == "paraphrase"]
    random.Random(260).shuffle(rows)
    return rows


if __name__ == "__main__":
    rows = build()
    OUT.write_text("".join(f"{cid}\t{json.dumps(text)}\n" for cid, text in rows))
    print(f"wrote {OUT} ({len(rows)} requests, {len({t for _, t in rows})} distinct texts)")
