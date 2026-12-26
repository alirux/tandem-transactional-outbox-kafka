# Tandem Inbox: Testing

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#16-testing).

## 1. The library's own tests

- Tandem's approach: JUnit and AssertJ, no mocks (real in memory collaborators for unit tests),
  Testcontainers for integration tests.
- Integration tests consume events produced by a released Tandem from Maven Central, through its real
  relay.
- Every store adapter passes the same contract suite (§2), and every built in envelope reader its own.
- Matrices as stated in [HLD-api-stability §4](HLD-api-stability.md#4-supported-versions): Spring Boot
  lines, PostgreSQL majors, Kafka clients.
- The diagnosis is tested on both sides: an offset rewind reports nothing, a reorder injected at a new
  offset is reported.
- The conditional write is tested under concurrency against a real PostgreSQL, from increment 1: two
  transactions racing on the first event of an aggregate with different ids, and on an existing row;
  a duplicate is reported from the row it locked, a lower id is never lost to the race, the loser
  under `REPEATABLE READ` and `SERIALIZABLE` gets a serialization failure
  ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)). A load test with many clients on few
  aggregates then checks the invariants: no effect applied twice, none out of id order, every mark
  equal to the highest id applied, every window equal to the last N ids applied.
- The operations keep the diagnosis right: after a recorded skip the retried record is an ordinary
  duplicate, never an ordering violation, for as long as its id is above the mark, however many events were
  applied or skipped since; once the mark has passed it, it is judged like an applied event; the events of
  the producer below a skipped id are applied; after a reset no id above the new mark stays in the window or
  among the skipped ids.
- Crash points are tested, not assumed: after the effect and before the commit, between the commit and
  the broker's acknowledgement, during a rebalance.

## 2. `tandem-inbox-test`

A published module for applications and adapter authors, the counterpart of `tandem-test`.

| Piece | For | Increment |
|---|---|---|
| `InMemoryMarkStore` | Unit tests of a handler without a database. | 1 |
| `RecordingMetrics` | Asserting on metrics without a registry. | 1 |
| `MarkStoreContract` | The suite a store adapter runs, ours or a third party's: the conditional write, what it reports, and no write outside the caller's transaction ([HLD §5.1](HLD.md#51-ports)). | 1 |
| `EnvelopeReaderContract` | The suite a custom envelope reader runs ([HLD §2.1](HLD.md#21-envelope-readers)). | 1 |
| `Redelivery` | Drives a handler through duplicates, out of order events, a crash before the commit and a reset, and reports how many times each effect was applied. | 2 |
| A Testcontainers helper | PostgreSQL and Kafka with the schema applied. | 1 |

- `Redelivery` answers the question an application cannot answer by reading its code: is my handler
  correct under redelivery and reset, including the effects outside the transaction.
- Test scope dependencies only reach the application through this module, and only if it asks for it.
