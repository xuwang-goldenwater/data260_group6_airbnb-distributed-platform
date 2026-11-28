"""Prepare a separately named synthetic search DB; default is validation only."""
import _search_perf_bootstrap
import argparse
import json
from search_perf.dataset import DEFAULT_DB, prepare


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--apply", action="store_true")
    p.add_argument("--copies", type=int, default=25)
    p.add_argument("--database", default=DEFAULT_DB)
    args = p.parse_args()
    print(json.dumps(prepare(args.database, args.copies, apply=args.apply), indent=2))
