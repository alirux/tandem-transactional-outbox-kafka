# Four relay workers against eight

2026-12-19, for the relay's default worker count (LLD-jdbc §3.1, relay-sizing.md §2).

**Result.** Four workers delivered earlier than eight, at a lower CPU cost for PostgreSQL and the relay, at 400 and
at 1 000 events/s, in both runs of each. Nothing was lost, duplicated or reordered. The figures are in
[summary.csv](summary.csv), one line per measurement: CPU is the mean over the measured window as a percentage of
one core, memory the maximum.

**Setup.** The 1.1 relay (claims of up to 16 rows per aggregate), one instance, `SINGLE` coordination, in a process
of its own; 256 buckets, batch 100, poll 100 ms with a 10 ms floor, no wakeup; PostgreSQL 16 and one Kafka broker in
Docker. Developer Mac with 6 cores and 12 threads, so the ratios hold and the rates do not transfer.

| Scenario | Load | Warm-up | Measured |
|---|---|---:|---:|
| S2 | a fixed 400 events/s, then 1 000, over many aggregates | 15 s | 40 s each |
| S3 | 400 events/s, 80% of them on one aggregate | 10 s | 45 s |

The runs went 4, 8, 8, 4 workers, one after the other, so that a drift of the host weighs on both counts alike.
They used a driver kept outside this repository: the harness's own S2 chooses its rate from a search, and two worker
counts would have been compared at different loads.

**Not measured here.** The throughput ceiling, the former default of twice the CPU count (24 on this host), and
added network latency between the relay, the database and the broker.
