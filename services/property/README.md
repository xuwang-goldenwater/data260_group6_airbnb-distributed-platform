# Property Service (Role A)

Setup, endpoint contracts, JWT configuration, tests, smoke checks and current
scope are in [`../user/README.md`](../user/README.md).

From the repository root:

```bash
PYTHONPATH=services/user:services/property services/user/.venv/bin/python -m uvicorn property_api.app:app --host 127.0.0.1 --port 8003
```

MySQL supplies listing/profile data; Booking's HTTP API supplies date availability.
The service does not regenerate seed, reserve dates, or silently fall back to JSON.

## Rating projection

Consume `review.created` to maintain rating/count safely. See
[`RATINGS.md`](RATINGS.md) for baseline initialization, tests and worker commands.



## Search cache

Optional Redis listing-search caching and the separate event invalidator are
documented in [`CACHE.md`](CACHE.md), including live checks and measurements.

## Search index/JMeter experiment

See [`SEARCH_PERFORMANCE.md`](SEARCH_PERFORMANCE.md) for the isolated synthetic
fixture, read-only performance API, paired index visibility runs and raw evidence.
## View events

Guest detail reads queue `property.viewed` through the existing outbox. See
[`VIEWS.md`](VIEWS.md) for retry semantics, tests and live verification.

- [100-thread search cache OFF/ON experiment](SEARCH_CACHE_PERFORMANCE.md): same
  isolated 25,370-row fixture and visible index, with raw cache outcomes and result
  equality checks. This is separate from semantic-cache/Kafka system comparisons.

## User / Property web client

Run the bundled React client on port 8007 after restarting User and Property:
`services/user/.venv/bin/python frontend/user-property/server.py`.
See [`frontend/user-property/README.md`](../../frontend/user-property/README.md)
for account connection, search/save, listing management, profile and booking flows.
