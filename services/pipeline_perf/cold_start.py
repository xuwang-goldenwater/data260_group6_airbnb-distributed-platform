"""Cold-start policy for every pipeline run (B, B+S, B+S+K, B+S+K+Other).

Each run starts cold:
  1. parse cache  : restart api.py (and worker.py for the Kafka configs); the cache lives in memory
  2. search cache : delete the Redis search-cache keys (property-search:v1:*) with this script.
                    Restarting the search API does NOT clear Redis, so this step is required.
                    Only those keys are deleted; nothing else in Redis is touched (no FLUSHALL).
report.py then checks that the run really was cold/warm as intended: B+S+K+Other must record at
least one Redis MISS (cold start) and at least one HIT (cache exercised); the other three must be
BYPASS only.

  python services/pipeline_perf/cold_start.py              # delete and confirm 0 keys remain
  python services/pipeline_perf/cold_start.py --check      # only count the keys
"""
import argparse
import os
import sys

from core import SEARCH_CACHE_KEY_PATTERN


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--redis-url", default=os.environ.get("PROPERTY_REDIS_URL", "redis://localhost:6379/0"))
    a.add_argument("--check", action="store_true")
    args = a.parse_args()
    import redis
    r = redis.Redis.from_url(args.redis_url)
    keys = list(r.scan_iter(match=SEARCH_CACHE_KEY_PATTERN, count=1000))
    if not args.check and keys:
        for i in range(0, len(keys), 500):
            r.delete(*keys[i:i + 500])
    left = sum(1 for _ in r.scan_iter(match=SEARCH_CACHE_KEY_PATTERN, count=1000))
    print(f"search-cache keys: found {len(keys)}, {'kept' if args.check else 'deleted'}; remaining {left}")
    sys.exit(0 if (args.check or left == 0) else 1)


if __name__ == "__main__":
    main()
