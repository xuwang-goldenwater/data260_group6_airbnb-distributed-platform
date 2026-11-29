# 100-thread Property search cache comparison

Status: MEASURED

Fixture data rows: 25,370 (metadata table excluded).

| Table | Rows |
|---|---:|
| hosts | 60 |
| guests | 120 |
| amenities | 5 |
| properties | 5,000 |
| saved_properties | 360 |
| property_amenities | 19,825 |

The default fixture has 200 source properties replicated 25 times = 5,000 properties total,
not 5,000 times 25. Replicated synthetic fixtures are not independent random listings.
The fixed 200-property AI quality benchmark remains unchanged.

Same undated public search, fixture, visible search index, JSON results, loops and ramp for both modes.
Only the application Redis search cache is switched OFF/ON. Each case has 10 warm-up requests
excluded from measurements. ON is a warm repeated-query workload, not a general cache hit-rate estimate.
Normal cache TTL is set to 300 seconds in these isolated API processes; measured MISSes are recorded.
BYPASS/FALLBACK/RACE in the ON trial invalidates the comparison.

JMeter uses the requested number of concurrent threads. Throughput counts completed search HTTP
requests from first start to last completion, including ramp; JVM startup and the initial thread-start barrier are excluded.
Latency percentiles describe successful requests; failures and missing samples are retained explicitly.
Search index visibility is checked before/after; this runner never alters indexes or fixture rows.

**Scope:** listing search result caching, not semantic caching, Kafka scaling or complete AI recommendation throughput.
Kafka is not in this measured request path. Do not label these two cases B and B+S+K+Other.

| Mode | Threads | Round | Samples | Errors | Mean ms | p95 ms | Requests/s | Cache outcomes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| cache_off | 100 | 1 | 2000 | 0 | 2683.495 | 3039.0 | 36.65487601488188 | {'BYPASS': 2000} |
| cache_on | 100 | 1 | 2000 | 0 | 973.6845 | 1104.0 | 100.66945185483465 | {'HIT': 2000} |
| cache_on | 100 | 2 | 2000 | 0 | 969.018 | 1082.0 | 100.92854259184497 | {'HIT': 2000} |
| cache_off | 100 | 2 | 2000 | 0 | 2658.882 | 2945.0 | 36.96994343598654 | {'BYPASS': 2000} |

Keep JTL, command, warm-up, EXPLAIN and runtime files with this report. Report the observed result,
including no benefit or a slowdown. These local measurements do not establish production capacity.
