"""Run paired JMeter trials against the isolated search API and restore index visibility."""
import _search_perf_bootstrap
import argparse
from search_perf.dataset import DEFAULT_DB, repository, set_visibility, verify
from search_perf.runner import run


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database", default=DEFAULT_DB)
    p.add_argument("--url", default="http://127.0.0.1:8014")
    p.add_argument("--threads", default="1,10,25,50")
    p.add_argument("--loops", type=int, default=20)
    p.add_argument("--rounds", type=int, default=2)
    p.add_argument("--ramp", type=int, default=1)
    p.add_argument("--jmeter", default="jmeter")
    p.add_argument("--output-root")
    p.add_argument("--html", action="store_true")
    p.add_argument("--restore-index", action="store_true")
    args = p.parse_args()
    repo = repository(args.database)
    if args.restore_index:
        verify(repo)
        set_visibility(repo, True)
        print("Dedicated performance DB search index is visible; shared DB unchanged.")
    else:
        run(repo, args.url, threads=tuple(int(v) for v in args.threads.split(',')), loops=args.loops,
            rounds=args.rounds, ramp=args.ramp, binary=args.jmeter, output_root=args.output_root, html=args.html)
