"""Measure the same isolated search with Redis OFF and ON, at 100 threads by default."""
import _search_perf_bootstrap
import argparse
from search_perf.dataset import DEFAULT_DB, repository
from search_perf.cache_runner import run_cache

if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--database', default=DEFAULT_DB)
    p.add_argument('--off-url', default='http://127.0.0.1:8014')
    p.add_argument('--on-url', default='http://127.0.0.1:8015')
    p.add_argument('--threads', type=int, default=100)
    p.add_argument('--loops', type=int, default=20)
    p.add_argument('--rounds', type=int, default=2)
    p.add_argument('--ramp', type=int, default=1)
    p.add_argument('--jmeter', default='jmeter')
    p.add_argument('--output-root')
    args = p.parse_args()
    run_cache(repository(args.database), args.off_url, args.on_url, threads=args.threads,
              loops=args.loops, rounds=args.rounds, ramp=args.ramp, binary=args.jmeter, output_root=args.output_root)
