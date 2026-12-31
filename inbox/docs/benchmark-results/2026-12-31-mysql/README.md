# 2026-12-31: MySQL 8.4 next to PostgreSQL 16

The inbox alone on both databases, and its correctness on MySQL over 70 minutes of faults. Harness
`tools/tandem-inbox-benchmark` with `--database` ([LLD-benchmark](../../LLD-benchmark.md)). Every scenario of every run
passed: each effect applied exactly once. The guide does not quote these runs.

**The first event of an aggregate costs less now.** These runs come before the write on MySQL reported whether it created
the row ([LLD-mysql §4.1](../../LLD-mysql.md#41-the-conditional-write)): a first event took a second statement, which it
no longer does. One event in four of the drains is a first one. The figures of MySQL with the inbox are therefore those
of the older write, and need new runs before anything quotes them. The correctness run used the older write too.

## Host

**Not a reference host**: the laptop of the [first release's runs](../2026-11-21-first-release/README.md#host). Throughput
is a property of this machine and of the disk of Docker's VM, not of the library.

| What | Value |
|---|---|
| Machine | MacBook Pro, Intel Core i7-8850H (6 cores, 12 threads), 16 GB; Docker 29.9.3, VM with 12 CPUs and 8 GB |
| Host state | Mains power, Spotlight indexing off. **Swap high: 4.8 to 6.7 GB in use** (0.5 to 0.8 GB in the first release's runs), and `knowledgeconstructiond` running. `host-state.txt` in each run |
| MySQL | `mysql:8.4` (8.4.13), its own defaults: buffer pool 128 MB, `REPEATABLE READ`, binary log on. Durable: `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, doublewrite on, read back at the start of each run (third line of `loadtest.log`) |
| PostgreSQL | `postgres:16-alpine` (16.16), its own defaults: 128 MB of shared buffers. Durable, read back the same way |
| Load | 128 byte JSON payloads, 40 thousand records per drain (10 s warm up excluded), 4 consumers; paced runs at 200 events per second for 120 s |

## Runs

| Directory | Arguments | What it holds |
|---|---|---|
| `a-*`, `b-*`, `c-*` | `--database=<db> --duration=40 --warmup=10 --aggregates=10000 I1,I2,I3,I5` | Three replicates per database, in the order PostgreSQL, MySQL, MySQL, PostgreSQL, PostgreSQL, MySQL; `b` with `--reverse` |
| `*-latency` | `--database=<db> --duration=120 --warmup=20 --rate=200 --aggregates=2000 I8` | The latency at a fixed rate, one after each run above |
| `nobinlog-mysql` | `I1` with `-Dtandem.inbox.benchmark.mysql.args=--skip-log-bin` | One run, to tell what the binary log costs |
| `diagnosis/<variant>-1`, `-2` | `--database=mysql --duration=10 --warmup=3 --aggregates=10000 I1`, two of each variant: `base`, the defaults; `off`, `--innodb-log-writer-threads=OFF`; `nobin`, `--skip-log-bin`; `both` | What makes the baseline of MySQL slow. Short runs, with the laptop in use. The logs of `off` and `both` do not print the setting |
| `soak-mysql` | `--database=mysql --duration=4200 --rate=200 --aggregates=2000 I9` | Correctness over 70 minutes |
| `soak-postgres` | the same with `--duration=300` on PostgreSQL | The control of the scenario |
| `control-broken-inbox` | `--smoke --database=mysql I8,I9` on a harness changed to skip the inbox for one event in forty | The negative control: `I9` must fail, and does |
| `rest-*` | `--duration=40 --warmup=10 --aggregates=10000 I4,I6,I7` | One replicate: sizes and counts |

`out=` in the logs is replaced by `<dir>`; nothing else is edited, except that `control-broken-inbox` leaves out the
stack frames.

## Performance

A figure is the range of the three replicates.

| | Better | PostgreSQL 16 | MySQL 8.4 |
|---|---|---|---|
| No inbox (`baseline`), events/s | higher | 1545 to 1622 | 576 to 606 |
| With the inbox (`inline`), events/s | higher | 1090 to 1192 | 487 to 516 |
| Throughput the inbox costs | lower | 26% to 31% | 10% to 16% |
| Time the inbox adds to an event, p50 | lower | 0.75 to 1.01 ms | 0.84 to 1.18 ms |
| Transaction with the inbox, p50 / p99 | lower | 3.0 to 3.3 / 5.2 to 5.8 ms | 7.0 to 7.3 / 20 to 23 ms |
| Latency at 200 events/s, p50 | lower | 9.5 to 9.6 ms | 11.3 to 12.2 ms |
| Latency at 200 events/s, p99 | lower | 13.5 to 14.8 ms | 30 to 58 ms |
| Full re read of duplicates, events/s | higher | 1477 to 1528 | 1036 to 1148 |
| CPU of the database per 1000 events, with the inbox | lower | 0.82 to 0.91 s | 2.31 to 2.47 s |
| CPU of the harness per 1000 events, with the inbox | lower | 0.25 to 0.29 s | 0.67 to 0.77 s |
| Peak memory of the database, with the inbox | lower | 80 to 84 MiB | 558 to 591 MiB |

- **The inbox costs about the same on both** at the median: about 1 ms per event. The median hides the first events, which
  took a second statement on MySQL: in the short runs of `diagnosis`, where most events are first ones, the inbox
  adds 1.9 to 2.6 ms at the median, whatever the settings. The share in percent is lower on MySQL only because
  the transaction it joins is slower.
- **The database makes the difference**, not the inbox: without the inbox MySQL applies about 2.7 times fewer events.
- **The binary log explains part of it.** Without it (one run) the baseline goes to 932 per second and the inbox to 714,
  still below PostgreSQL.
- **The threads that write the redo log explain another part** (`diagnosis`, below).
- **Marks against a table of processed messages** (`I5`): 1198 to 1247 against 1298 to 1340 per second on PostgreSQL, 472
  to 536 against 523 to 601 on MySQL. The differences are within the spread of this host.
- **Spring** (`I2`): the two tiers are the same on both databases, within the spread.
- **Growth** (`I4`, one run): throughput does not change from 10 thousand to 10 million marks on either. 10 million take
  2.3 GiB on PostgreSQL and 2.1 GiB on MySQL, table and indexes.
- No deadlock in any drain (`transactions.retried` is 0).
- The driver kept the rate of the paced runs: late by 2.4 ms at most at p99.
- PostgreSQL's overhead is above the 16% to 24% of the first release's runs: the baseline is the same, the inbox about 10%
  slower. The swap is a possible cause, not a proven one. Both databases ran in the same conditions.

### What makes MySQL slow

Without the inbox, from `diagnosis`:

| | Better | Defaults | Log writer threads off | No binary log | Both |
|---|---|---|---|---|---|
| Transaction, p50 | lower | 5.9 to 6.0 ms | 4.8 to 4.9 ms | 3.9 to 4.4 ms | 3.1 to 3.3 ms |
| Events/s | higher | 609 to 614 | 729 to 743 | 828 to 935 | 1094 to 1127 |
| CPU of MySQL per 1000 events | lower | 1.56 to 1.58 s | 0.98 to 1.01 s | 1.01 to 1.12 s | 0.69 to 0.71 s |

- The cost is in the commit, not in a query of the inbox: these transactions have none.
- `innodb_log_writer_threads=OFF` keeps the commit durable. [On MySQL §6](../../../guide/mysql.md#6-cost) suggests trying it.
- Leaving the binary log out is a diagnosis, not advice: replicas and point in time recovery need it.
- The peak memory of MySQL is the same in all four: 544 to 549 MiB.
- The p99 of MySQL is not attributed.

## Correctness on MySQL

`soak-mysql`, `PASS`: 70 minutes at 200 events per second.

| What | Count |
|---|---|
| Distinct events | 843,360 |
| Effects in the ledger | 843,360, each once |
| Effects out of order | 0 |
| Duplicates discarded | 1,045,061 |
| Late events refused | 1,680 sent, 3,360 refused: two groups read each |
| Duplicates that reached the handler | 0 |
| Faults | 206: 62 crashes after a commit, 62 inside a transaction, 62 times every connection ended, 20 times the server killed and started again |
| Attempts made again | 492, all for a lost connection; no deadlock |
| Commits whose answer was lost | 76: applied, and seen as duplicates by the attempt that followed |

The memory and the CPU of MySQL stayed level over the 70 minutes (about 490 MiB, 1.0 cores), and so did the heap of the
consumers (about 42 MiB).

**What it does not prove.** Killing the server is a crash of the process, not of the machine: it does not test that the
disk keeps what was synced. The handler makes updates relative to the current row, so the stale reads of
`REPEATABLE READ` ([On MySQL §3](../../../guide/mysql.md#3-call-the-inbox-before-you-read)) are out of its reach.
