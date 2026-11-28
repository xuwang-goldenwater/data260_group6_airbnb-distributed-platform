# Calendar push latency (spec 13.4)

A viewer has `property-2001`'s calendar open over `WebSocket /bookings/stream`; other guests book one night at a time (30 trials after one warm-up). Same machine and clock for every timestamp.

| Measure | n | mean ms | p50 ms | p95 ms | max ms |
|---|---:|---:|---:|---:|---:|
| Booker's request → viewer's push | 30 | 22.3 | 23.2 | 26.6 | 28.3 |
| Event committed → viewer's push | 30 | 7.0 | 7.0 | 8.7 | 9.9 |

Stale booking: after each push the viewer requested the same night; 30/30 were refused with `409 DATES_UNAVAILABLE`.

The first figure includes the API write, Kafka to the worker, the worker's MySQL transaction, and Kafka to the WebSocket gateway. The second covers only the last hop (worker publish → gateway → browser socket).

Run: `make calendar-push` · git `5496f02` · 2026-11-28T17:48:28Z. Raw data: `trials.csv`.
