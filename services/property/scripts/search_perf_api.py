"""Start an isolated read-only Property search process on 127.0.0.1:8014."""
import _search_perf_bootstrap
import argparse
from dataclasses import replace
import uvicorn
from search_perf.api import create_perf_app
from search_perf.dataset import DEFAULT_DB, repository, verify


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database", default=DEFAULT_DB)
    p.add_argument("--port", type=int, default=8014)
    p.add_argument("--cache", choices=("off", "on"), default="off")
    args = p.parse_args()
    if not 1024 <= args.port <= 65535: p.error("Use an unprivileged local TCP port")
    repo = repository(args.database)
    repo.settings = replace(repo.settings, cache_enabled=args.cache == "on", cache_ttl_s=300)
    verify(repo)
    uvicorn.run(create_perf_app(repo), host="127.0.0.1", port=args.port, access_log=False)
