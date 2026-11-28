"""Start an isolated read-only Property search process on 127.0.0.1:8014."""
import _search_perf_bootstrap
import argparse
import uvicorn
from search_perf.api import create_perf_app
from search_perf.dataset import DEFAULT_DB, repository, verify


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--database", default=DEFAULT_DB)
    p.add_argument("--port", type=int, default=8014)
    args = p.parse_args()
    if not 1024 <= args.port <= 65535: p.error("Use an unprivileged local TCP port")
    repo = repository(args.database)
    verify(repo)
    uvicorn.run(create_perf_app(repo), host="127.0.0.1", port=args.port, access_log=False)
