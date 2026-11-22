# AGENTS.md: tandem-inbox-benchmark

Read the root `AGENTS.md` first. Design: `docs/LLD-benchmark.md` (§7 holds the rules as design). This file is
the record of the mistakes made on this harness and on an earlier benchmark comparison, each with the rule that
keeps it from coming back. Every one of them produced numbers that looked plausible and were published or
nearly published. Add an entry whenever a run is withdrawn or a figure corrected.

## Mistakes made, and the rule each left

1. **PostgreSQL without durability.** Testcontainers starts PostgreSQL with `fsync=off`. `run1` to `run6`
   ran that way, their commits never waited for the disk; all withdrawn. An earlier benchmark comparison
   lost its first four sessions to the same default.
   Rule: the environment sets `fsync`, `synchronous_commit`, `full_page_writes` on the command line, reads
   them back from `pg_settings` and fails otherwise. Never remove or weaken that check, and suspect every
   default of a test library (Testcontainers, a Docker image) of trading safety for speed.

2. **The load driver measured itself.** `E1` wrote the four events of an order back to back, so they waited
   on each other on the lock of `lockedWrite()`; at 500 events/s the driver was at its own limit and the
   "latency" (p50 4.9 s in `run4-cpu`) was its backlog.
   Rule: before reading a latency, check that the driver sustains the offered rate (intended time vs actual
   send) and that its own threads are not contending; spread the keys of a load over many aggregates in
   flight. An absurd number is a bug of the harness until proven otherwise.

3. **A table without statistics.** The reset truncates Tandem's outbox; until autovacuum analyzed it, the
   relay claimed with a bitmap scan that never marked delivered rows dead. p99 of the same code ranged from
   88 ms to 7.7 s depending on when autovacuum ran.
   Rule: analyze every truncated or seeded table before measuring it. Run to run variance this large is a
   symptom to diagnose, not noise to average.

4. **A tail published before it was attributed.** The 7.7 s tail was first taken as the system's.
   Rule: run `--probe` and put each slow second next to what PostgreSQL, the relay and the consumers did
   before any tail reaches the guide. "The host" is a conclusion only when every stage slows at once with
   nothing in the chain busier.

5. **A bottleneck moved by a fix.** With durable commits two consumers queued (records waiting up to 600 ms
   in a polled batch), so `E1` to `E4` measured the consumers' capacity; the chain moved to four.
   Rule: after any change of environment (durability, versions, sizes) recheck that the component under
   test, not a neighbour, is the bottleneck. Keep the diagnosis run in the archive.

6. **Configuration assumed, not read** (an earlier comparison: a CDC connector ran seven sessions with an offset flush
   the image had overridden). Rule: what the log prints comes from the running system, never from the
   arguments passed to it.

7. **Variants run in a fixed order** (an earlier comparison). Rule: alternate A B, B A, A B (`--reverse`); a
   variant's figure is the range over replicates, never one drain.

8. **The host neither prepared nor recorded** (an earlier comparison: swap, Spotlight, `knowledgeconstructiond`
   moved figures more than the differences measured). Rule: prepare the Mac as LLD-benchmark §7 says,
   `host-state.txt` at start and end, leave out and name a visibly disturbed run.

9. **Noise claimed as a finding** (an earlier comparison). Rule: a difference within the spread of the replicates
   (about 10 to 15% here) is reported as the same.

10. **Duplicates counted where they were not made** (an earlier comparison: test consumer re-reads counted as
    messages written twice). Rule: a duplicate is what the consumer under test discarded, and the archive
    says what produced it.

## How a correction is handled

- A withdrawn run stays in `docs/benchmark-results/` for the record and its diagnoses, marked withdrawn with
  the reason; a run only partly valid says which rows are not representative.
- A fix to the harness or the environment invalidates every figure taken before it: rerun, then update in the
  same change the guide, the archive README, LLD-benchmark and the charts. The guide quotes only the archive.
- The smoke run in `check` asserts correctness, never a number: a threshold there would hide the mistakes
  above behind a green build.
