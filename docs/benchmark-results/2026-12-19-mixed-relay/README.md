# Relays of 1.0.0 and 1.1 sharing one database

2026-12-19. Whether a rolling upgrade from 1.0.0 to 1.1, and a rollback, keep the delivery guarantees while relays of
both versions run together (HLD §1.4).

**Result.** They do. In two runs of about 41 800 events each, nothing was lost and every aggregate's events arrived in
order, through two crashes and one clean stop.

| | Run 1 | Run 2 |
|---|---:|---:|
| Events written by 1.0.0 | 41 704 | 41 836 |
| Lost | 0 | 0 |
| Out of order within an aggregate | 0 | 0 |
| Duplicates, all after a crash | 17 | 19 |
| Most duplicates of one aggregate over the run | 2 | 2 |
| An aggregate passing from 1.0 to 1.1 | 106 | 106 |
| An aggregate passing from 1.1 to 1.0 | 208 | 208 |
| Events undelivered at the end of "upgrade" | 6 | 5 |
| Events undelivered at the end of "rollback" | 923 | 2 481 |

**The older version catches up more slowly.** The crash leaves a backlog on the dead relay's aggregates. After the
upgrade it was gone within the 40 s phase; after the rollback it was not. On a relay with a backlog, expect a rollback
to 1.0 to need longer than the upgrade did.

**What ran.** Relay processes under `LEASE` coordination, 256 buckets, 4 workers each, on PostgreSQL 16 and one Kafka
broker in Docker, on a developer Mac. The writer is 1.0.0's: 8 busy aggregates at 20 events/s each and 200 others
sharing 100 events/s. The phases last 40 s, the last one 20 s:

1. **Together**: one relay of each version, 128 buckets each.
2. **Upgrade**: the 1.0 relay is killed, a second 1.1 relay starts.
3. **Rollback**: a 1.1 relay is killed, a 1.0 relay starts.
4. **Clean stop**: the remaining 1.1 relay stops, 1.0 is alone.

Before each kill the broker is paused for 1.5 s, so that the relay dies with sends in flight. The leases are shorter
than the defaults (`row-lease` 25 s, `bucket-lease` 10 s, `delivery.timeout.ms` 10 s) so that a dead relay's rows come
back within the phase.

**Files.** [summary.csv](summary.csv) has the deliveries per phase and relay, told apart by the CloudEvents `source`
each relay is given. `run.sh` repeats a run, `MixedRelay.java` drives it and gives a verdict, and `check.py` reads the
deliveries again on its own, after showing that it notices a swapped and a missing event.

**Not covered.** The `pg-notify` wakeup, `SINGLE` coordination (which allows one relay only), a 1.1 writer, and the
Admin API.
