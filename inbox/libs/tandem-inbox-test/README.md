# tandem-inbox-test

Test support for applications that use Tandem Inbox and for authors of adapters. Meant for test
scope only.

- **Artifact**: `com.codingful:tandem-inbox-test`.
- **Dependencies**: `tandem-inbox-core`, `tandem-inbox-jdbc`, Testcontainers (PostgreSQL, MySQL and Kafka),
  `kafka-clients`. They reach an application only through this module, in test scope.
- **Design**: [LLD-test](../../docs/LLD-test.md), [testing](../../docs/HLD-testing.md).

## What is inside

| Type | For |
|---|---|
| `InMemoryMarkStore` | Unit tests of a handler without a database; also a `MarkAdminStore`, so the operations run on it. |
| `InMemoryTransactions` | The transaction of those tests, serial by construction. |
| `RecordingMetrics` | Asserting on metrics without a registry, the stuck partitions included. |
| `MarkStoreContract` | The suite a store adapter runs, ours or a third party's: the conditional write, what it reports, and no write outside the caller's transaction. |
| `MarkAdminStoreContract` | The suite the store side of the operations runs: the skip, the reset, the delete, their dry runs, no trace of a rolled back operation, the audit trail, the latest write and the summary read back. |
| `ContractTransactions` | What a store adapter gives the contract suite to open and end its transactions. |
| `EnvelopeReaderContract` | The suite a custom envelope reader runs. |
| `Redelivery` | Drives a handler through a crash before the commit, an offset rewind, a republish, an unserialized producer and a reset, and reports how many times each effect was invoked and committed. |
| `TandemInboxTestContainer` | PostgreSQL and, **Since 0.2**, MySQL, each with the schema applied, and Kafka, shared by a test run. |

The PostgreSQL image is `postgres:16-alpine` unless the `tandem.inbox.test.postgres.image` system
property names another one; the MySQL image is `mysql:8.4` unless `tandem.inbox.test.mysql.image` does. MySQL's
driver is not a dependency: add it to your tests.

## How it is used

See [Testing](../../guide/testing.md) in the guide.

## Tests

The in-memory store is run against the contract suites the module ships, and `Redelivery` against three handlers; no Docker.

```bash
./gradlew :tandem-inbox-test:test
```
