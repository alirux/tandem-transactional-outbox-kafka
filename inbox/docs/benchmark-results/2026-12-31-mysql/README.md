# 2026-12-31: MySQL 8.4 next to PostgreSQL 16

The inbox alone on both databases, and its correctness on MySQL under faults, twice. Harness
`tools/tandem-inbox-benchmark` with `--database` ([LLD-benchmark](../../LLD-benchmark.md)). Every run that
started passed, each effect applied exactly once; one did not start (`laptop-day/b-postgres-failed`). The guide does not quote these runs.

**Read the runs of the day, not those of the night.** The first runs, in the root of this directory, were taken by night with a
high swap, and before the write on MySQL reported whether it created the row
([LLD-mysql §4.1](../../LLD-mysql.md#41-the-conditional-write)): a first event took a second statement, which it no
longer does. `laptop-day` and `aws` repeat them with the write as it is now. The figures below are theirs, unless they say
otherwise.

## Hosts

**Neither is a reference host.** Throughput is a property of the machine and of its disk, not of the library.

| What | Laptop | AWS |
|---|---|---|
| Machine | MacBook Pro, Intel Core i7-8850H (6 cores, 12 threads), 16 GB; Docker 29.9.3, VM with 12 CPUs and 8 GB. The one of the [first release's runs](../2026-11-21-first-release/README.md#host) | `m7i-flex.large`, 2 vCPU, 8 GB, gp3 disk, Ubuntu 24.04, Docker 29.7.2. Burstable: its throughput may change during a run |
| State | Mains power, Spotlight indexing off, `knowledgeconstructiond` running. Swap in use: 0.5 to 0.6 GB by day, **4.8 to 6.7 GB by night** | Nothing else running, no swap |
| MySQL | `mysql:8.4` (8.4.13), its own defaults: buffer pool 128 MB, `REPEATABLE READ`, binary log on. Durable: `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, doublewrite on, read back at the start of each run (third line of `loadtest.log`) | The same |
| PostgreSQL | `postgres:16-alpine` (16.16), its own defaults: 128 MB of shared buffers. Durable, read back the same way | The same |
| Load | 128 byte JSON payloads, 4 consumers; drains of 40 thousand records, one event in four the first of its aggregate; paced runs at 200 events per second for 120 s | The same with drains of 20 thousand records; paced runs at 100 events per second for 60 s |

## Runs

| Directory | Arguments | What it holds |
|---|---|---|
| `laptop-day/<replicate>-<db>`, `-latency` | The arguments of the two rows of the night below, in the same order | Three replicates per database. The first `b-postgres` failed before it measured anything, since Kafka never answered: its log is `b-postgres-failed`, and `b-postgres` was run again after the others |
| `aws/<replicate>-<variant>` | `--duration=20 --warmup=5 --aggregates=5000`, `I1,I3,I5` for `postgres` and `mysql`, `I1` for the others | Three replicates, `b` in the opposite order with `--reverse`. `mysql-old`: the library with the older write. `mysql-off`: `--innodb-log-writer-threads=OFF` |
| `aws/*-latency` | `--duration=60 --warmup=15 --rate=100 --aggregates=1000 I8` | The latency at a fixed rate |
| `aws/soak-mysql` | `--database=mysql --duration=3600 --rate=100 --aggregates=1000 I9` | Correctness over an hour, with the write as it is now |
| `a-*`, `b-*`, `c-*` | `--database=<db> --duration=40 --warmup=10 --aggregates=10000 I1,I2,I3,I5` | By night. Three replicates per database, in the order PostgreSQL, MySQL, MySQL, PostgreSQL, PostgreSQL, MySQL; `b` with `--reverse` |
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

### On the laptop, by day

| | Better | PostgreSQL 16 | MySQL 8.4 |
|---|---|---|---|
| No inbox (`baseline`), events/s | higher | 1555 to 1742 | 608 to 641 |
| With the inbox (`inline`), events/s | higher | 1233 to 1252 | 533 to 547 |
| Throughput the inbox costs | lower | 21% to 28% | 12% to 15% |
| Time the inbox adds to an event, p50 | lower | 0.67 to 0.76 ms | 0.88 to 1.07 ms |
| Transaction with the inbox, p50 / p99 | lower | 2.9 to 3.1 / 4.4 to 5.1 ms | 6.8 to 6.9 / 17 to 19 ms |
| Latency at 200 events/s, p50 | lower | 9.4 to 9.7 ms | 10.9 to 11.4 ms |
| Latency at 200 events/s, p99 | lower | 14 to 34 ms | 27 to 30 ms |
| Full re read of duplicates, events/s | higher | 1561 to 1611 | 1144 to 1208 |
| Marks / table of processed messages (`I5`), events/s | higher | 1251 to 1319 / 1349 to 1389 | 539 to 583 / 569 to 628 |
| CPU of the database per 1000 events, with the inbox | lower | 0.76 to 0.79 s | 2.22 to 2.29 s |
| CPU of the harness per 1000 events, with the inbox | lower | 0.24 to 0.30 s | 0.66 to 0.71 s |
| Peak memory of the database, with the inbox | lower | 80 to 137 MiB | 590 to 691 MiB |

### On AWS

| | Better | PostgreSQL 16 | MySQL, older write | MySQL | MySQL, log writer threads off |
|---|---|---|---|---|---|
| No inbox, events/s | higher | 1897 to 1905 | 530 to 588 | 529 to 621 | 563 to 626 |
| With the inbox, events/s | higher | 1863 to 1884 | 482 to 510 | 505 to 506 | 528 to 541 |
| Transaction with the inbox, p50 | lower | 1.96 to 1.97 ms | 7.9 to 8.5 ms | 7.7 to 8.2 ms | 6.2 to 6.8 ms |
| Transaction with the inbox, p99 | lower | 3.7 to 3.9 ms | 13.6 to 14.6 ms | 13.7 to 14.5 ms | 13.1 to 13.5 ms |
| CPU of the database per 1000 events, with the inbox | lower | 0.28 to 0.29 s | 0.72 to 0.73 s | 0.70 to 0.71 s | 0.61 to 0.62 s |
| CPU of the harness per 1000 events, with the inbox | lower | 0.12 s | 0.40 to 0.48 s | 0.39 to 0.45 s | 0.37 to 0.42 s |
| Peak memory of the database, with the inbox | lower | 67 to 70 MiB | 550 to 551 MiB | 550 to 552 MiB | 552 MiB |
| Latency at 100 events/s, p50 / p99 | lower | 7.7 to 7.8 / 14 to 17 ms | | 11.3 to 11.4 / 26 to 40 ms | |

### What they say

- **The database makes the difference**, not the inbox: without the inbox MySQL applies 2.5 to 2.8 times fewer events than
  PostgreSQL on the laptop, 3 to 3.6 times fewer on AWS.
- **The inbox adds about 1 ms to an event on MySQL** on the laptop. On AWS it is 0.6 to 2.5 ms: the baseline of MySQL
  moves by a fifth between the replicates there, so its overhead is not a figure to quote. PostgreSQL's is close to zero
  there because its transaction takes the same 1.95 ms with and without the inbox, probably set by the disk.
- **The older write against the present one**: a small gain in every pair with the inbox but the reversed one, within the spread. One event in
  four is a first one, the only kind that changed.
- **`innodb_log_writer_threads=OFF` helps with the inbox in every replicate**: 4% to 7% more events, 1 to 2 ms less at the median,
  12% less CPU. The reversed replicate shows no gain without the inbox.
- **Marks against a table of processed messages** (`I5`): the marks are 5% to 7% slower on PostgreSQL and 5% to 10% on MySQL on the laptop, 9% to
  11% on AWS, in every replicate.
- No deadlock in any drain (`transactions.retried` is 0).
- The p99 of PostgreSQL's paced run was 34 ms in one replicate of three by day, 14 and 18 ms in the others.

### By night

The first runs, kept for the record: high swap, older write. PostgreSQL applied 1545 to 1622 events per second without the
inbox and 1090 to 1192 with it, MySQL 576 to 606 and 487 to 516. MySQL is slower than by day without the
inbox too, so the difference is at least in part the host's. Two of them were not repeated:

- **Growth** (`I4`, one run): throughput does not change from 10 thousand to 10 million marks on either. 10 million take
  2.3 GiB on PostgreSQL and 2.1 GiB on MySQL, table and indexes.
- **No binary log** (`nobinlog-mysql`, one run): 932 events per second without the inbox and 714 with it.

### What makes MySQL slow

Without the inbox, from `diagnosis`, short runs on the laptop:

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

Two runs, both `PASS`: `soak-mysql`, on the laptop with the older write, and `aws/soak-mysql`, with the write as it is now.

| What | Laptop, 70 minutes at 200 events/s | AWS, 60 minutes at 100 events/s |
|---|---|---|
| Distinct events | 843,360 | 361,440 |
| Effects in the ledger | 843,360, each once | 361,440, each once |
| Effects out of order | 0 | 0 |
| Duplicates discarded | 1,045,061 | 447,875 |
| Late events, sent / refused (two groups read each) | 1,680 / 3,360 | 720 / 1,440 |
| Duplicates that reached the handler | 0 | 0 |
| Crashes after a commit / inside a transaction | 62 / 62 | 54 / 53 |
| Every connection ended / server killed and started again | 62 / 20 | 53 / 17 |
| Attempts made again, all for a lost connection | 492 | 393 |
| Commits whose answer was lost: applied, then seen as duplicates | 76 | 21 |

The memory and the CPU of MySQL stayed level over the 70 minutes on the laptop (about 490 MiB, 1.0 cores), and so did the
heap of the consumers (about 42 MiB). The same over the hour on AWS: 460 to 500 MiB, 0.2 cores, a heap of about 46 MiB.

**What it does not prove.** Killing the server is a crash of the process, not of the machine: it does not test that the
disk keeps what was synced. The handler makes updates relative to the current row, so the stale reads of
`REPEATABLE READ` ([On MySQL §3](../../../guide/mysql.md#3-call-the-inbox-before-you-read)) are out of its reach.
