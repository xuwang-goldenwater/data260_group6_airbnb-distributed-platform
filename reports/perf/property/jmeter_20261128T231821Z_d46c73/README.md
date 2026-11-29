# Isolated Property search JMeter results

Status: MEASURED

Synthetic properties: 5000; copies: 25.
Cache disabled. Undated public HTTP search, including validation, SQL/filtering, hydration, sorting and pagination.
Booking, Kafka delivery, Redis and authentication latency are excluded. This is not the fixed 200-property evaluation pool.

Only idx_properties_search_city_price is toggled visible/invisible; other indexes stay unchanged.
Index-on makes the index available but does not FORCE its use. EXPLAIN files show actual optimizer choices.
Throughput uses the first-sample start to last-sample end window, including ramp-up; JVM startup/HTML generation are excluded.
Latency percentiles use successful samples; errors and incomplete runs remain explicit. Warm-up samples are separate.

| Mode | Threads | Round | Samples | Errors | Mean ms | p95 ms | p99 ms | Requests/s | Search index used |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| index_on | 1 | 1 | 20 | 0 | 24.200 | 40.000 | 48.000 | 26.281 | True |
| index_off | 1 | 1 | 20 | 0 | 20.450 | 21.000 | 36.000 | 30.395 | False |
| index_off | 10 | 1 | 200 | 0 | 236.105 | 299.000 | 357.000 | 36.717 | False |
| index_on | 10 | 1 | 200 | 0 | 230.495 | 281.000 | 300.000 | 37.545 | True |
| index_on | 25 | 1 | 500 | 0 | 616.088 | 744.000 | 838.000 | 37.956 | True |
| index_off | 25 | 1 | 500 | 0 | 645.762 | 796.000 | 862.000 | 36.277 | False |
| index_off | 50 | 1 | 1000 | 0 | 1294.604 | 1527.000 | 1611.000 | 37.160 | False |
| index_on | 50 | 1 | 1000 | 0 | 1330.101 | 1544.000 | 1647.000 | 36.170 | True |
| index_off | 1 | 2 | 20 | 0 | 20.800 | 21.000 | 34.000 | 29.940 | False |
| index_on | 1 | 2 | 20 | 0 | 22.700 | 29.000 | 40.000 | 28.450 | True |
| index_on | 10 | 2 | 200 | 0 | 233.100 | 298.000 | 335.000 | 37.244 | True |
| index_off | 10 | 2 | 200 | 0 | 228.285 | 280.000 | 293.000 | 37.764 | False |
| index_off | 25 | 2 | 500 | 0 | 637.862 | 773.000 | 830.000 | 36.794 | False |
| index_on | 25 | 2 | 500 | 0 | 626.484 | 732.000 | 775.000 | 37.400 | True |
| index_on | 50 | 2 | 1000 | 0 | 1327.772 | 1575.000 | 1675.000 | 36.262 | True |
| index_off | 50 | 2 | 1000 | 0 | 1328.511 | 1616.000 | 1766.000 | 36.279 | False |

Keep raw JTL, EXPLAIN, runtime metadata and workload alongside this summary. Report the observed result even if index-on is slower or uses another plan.
These are local measurements on derived synthetic data; they do not establish production capacity or statistical significance.
