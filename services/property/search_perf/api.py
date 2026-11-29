from fastapi.responses import JSONResponse

from property_api.app import create_app
from listings_core.search_cache import SearchCache
from .dataset import KIND, metadata


def create_perf_app(repo, *, search_cache=None):
    info = metadata(repo)
    cache = search_cache if search_cache is not None else SearchCache(repo.settings)
    app = create_app(settings=repo.settings, repository=repo, search_cache=cache)

    @app.middleware("http")
    async def read_only(request, call_next):
        allowed = ((request.method == "POST" and request.url.path == "/properties/search") or
                   (request.method == "GET" and request.url.path in {"/health", "/ready", "/internal/perf/info"}))
        if not allowed:
            return JSONResponse({"error": {"code": "PERF_READ_ONLY", "message": "Only isolated search benchmarking is enabled.",
                                           "trace_id": "tr-perf-read-only", "retryable": False}}, status_code=403)
        return await call_next(request)

    @app.get("/internal/perf/info")
    def perf_info():
        return {"kind": KIND, "database": repo.settings.mysql_database, "cache_enabled": repo.settings.cache_enabled,
                "cache_ttl_s": repo.settings.cache_ttl_s, "cache_stats": cache.stats(),
                "use_invisible_indexes": False, "read_only_api": True, "dataset": info}

    return app
