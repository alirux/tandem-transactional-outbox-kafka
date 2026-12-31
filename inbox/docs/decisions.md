# Tandem Inbox: Decisions to confirm

The decisions taken during a low level design without the user's confirmation, in one place, each with its
status. The design itself is in the LLD each section names; a decision confirmed or changed is applied there.

| Status | Meaning |
|---|---|
| Open | Taken without the user, to confirm. |
| Confirmed | Confirmed by the user. |

## LLD-core §10

Increment 1, [LLD-core §10](LLD-core.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | The names: `MarkInbox` and its builder, `CloudEventsReader` and `TandemRawReader` in `core.envelope`. |
| 2 | Confirmed | `Advance(advanced, found)` as the report of the conditional write; a duplicate costs a second statement, the read under the upsert's lock ([LLD-jdbc §3](LLD-jdbc.md#3-jdbcmarkstore)). |
| 3 | Confirmed | The window as a parameter of the upsert (`[1:?]`) instead of the fixed 8 of the verified statement. |
| 4 | Confirmed | The guarded form only behind a package private constructor of `JdbcMarkStore`; the plain form is the public one. |
| 5 | Confirmed | The completion watched on every outcome, not only `APPLIED` (LLD-core §5.2), so that a duplicate whose transaction does not commit is a failed attempt too: an extension of [HLD §5.2](HLD.md#52-what-apply-does). |
| 6 | Confirmed | A store failure counted in `handler.failures`, and `none` as the exception class of a transaction that did not commit with no exception through the inbox. |
| 7 | Confirmed | The failure memory keeps one record per partition, the lowest offset, and its attempt count (LLD-core §5.4). |
| 8 | Confirmed | The schema checked on the first call of the store, not at startup ([LLD-jdbc §3](LLD-jdbc.md#3-jdbcmarkstore)). |
| 9 | Confirmed | The changelog's SQL files serve as the Flyway scripts, with no second copy ([LLD-jdbc §7](LLD-jdbc.md#7-schema)). |
| 10 | Confirmed | `tandem_inbox_meta (key, value, updated_at)`, seeded with `schema_version = '1'`. |
| 11 | Confirmed | `InMemoryTransactions` added to `tandem-inbox-test`, serial by construction. |
| 12 | Confirmed | The counterexamples (a bare update, an update followed by an insert) stay as SQL in `ConditionalWriteConcurrencyIT`; skip and reset go through `JdbcMarkAdminStore`. |

## LLD-core §12.7

Increment 3, [LLD-core §12.7](LLD-core.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | `InboxAdmin` implemented in core (`MarkAdmin`) over a store SPI (`MarkAdminStore`): the store reports, the core logs and counts, and the in memory store serves the tests. |
| 2 | Confirmed | The operations run in the caller's transaction, as `apply` does: no transaction of their own. |
| 3 | Confirmed | `reset` takes `fromId`, the first id to apply again, and lowers the mark to `fromId - 1`. |
| 4 | Confirmed | A skip with no mark inserts one; a skip of an id already in the window does not repeat it. |
| 5 | Confirmed | `Mark.recentIds` may be empty after a reset (LLD-core §12.1), instead of a window holding an id that was never applied. |
| 6 | Confirmed | Every operation is recorded, a reset that changes nothing included; a bulk reset records its count, not each mark. |
| 7 | Confirmed | One schema version needed by both stores, the operations' table included ([LLD-jdbc §10.4](LLD-jdbc.md#104-schema-version-2)). |
| 8 | Confirmed | `skipped` counted on commit, as the counters of the events are: a skip rolled back with its caller's transaction is not counted. |
| 9 | Confirmed | `InboxSkipRecoverer` runs its delegate before the skip; an unreadable record is passed over with a `WARN` ([LLD-spring §8.2](LLD-spring.md#82-inboxskiprecoverer)). |
| 10 | Confirmed | `tandem.inbox.retry.skip-after-attempts` as the one property that turns on the recorded skip in the default error handler ([LLD-spring §8.3](LLD-spring.md#83-the-property)). An event held by `OrderViolationPolicy.FAIL` is never skipped by it, and the skip goes on the mark of the inbox that refused the event, whatever its consumer name and stream. |
| 11 | Confirmed | No list of the marks of a selector in the API; the operation records are read with `operations` (LLD-core §12), through the Admin API and `operations list` of the command line. |
| 12 | Confirmed | The story of the examples stops at deduplication ([HLD-examples §3](HLD-examples.md#3-the-story)); the recovery chapter carries the operations. Outside the story, `run.sh --live` of the Spring example publishes a poison event to try a skip on. No benchmark scenario: the operations are not on the path of an event. |

| 13 | Confirmed | A skip leaves the mark and records the id in `skipped_ids`, a column of its own instead of the last N ids ([HLD-data-model §2](HLD-data-model.md#2-tandem_inbox_mark)). |
| 14 | Confirmed | A skip with no mark inserts one at 0, which stands for "nothing applied", or at the skipped id less one when that id is 0 or negative: `InboxEvent.id` stays any `long` (LLD-core §12.2). |
| 15 | Confirmed | A reset also undoes the skips above its point, and counts the marks it changed, not only those it lowered. |
| 16 | Confirmed | `skipped_ids` has no maximum: a limit would let a skipped event be applied. |
| 17 | Confirmed | The skipped ids the mark has passed are left out when the row is read, by `Mark`, so every API shows the same list; the conditional write does no cleanup (LLD-core §2). |

## LLD-spring §6

Increment 2, [LLD-spring §6](LLD-spring.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | `ListenerBinder` as a public SPI in `tandem-inbox-spring`, so that the annotation stays transport neutral as [HLD-spring §1](HLD-spring.md#1-modules) places it. |
| 2 | Confirmed | Rollback only through a `beforeCommit` that throws, not through the `TransactionStatus`, in the plain tier; the annotation tier marks the status too, to keep the method's own exception (LLD-spring §2.5). |
| 3 | Confirmed | An advisor with role infrastructure instead of an `@Aspect`: no AspectJ needed, and the startup check of its place in the chain. |
| 4 | Confirmed | The annotation's own `Policy` enum with `DEFAULT`, and only three `@Transactional` attributes aliased. |
| 5 | Confirmed | `tandem.inbox.consumer` for the plain tier's `Inbox` bean, plus `Inboxes` for several names. |
| 6 | Confirmed | The default back off: 1 s, times 2, at most 1 min; every exception retryable, poison records included. |
| 7 | Confirmed | The schema checked at startup on both tiers, a database out of reach only logged (LLD-spring §2.8). |
| 8 | Confirmed | `SpringKafkaDelivery` reads the dead letter origin header; `KafkaDelivery` stays free of Spring's conventions. |
| 9 | Confirmed | `RetryTopicConfiguration` beans (retry topics configured without the annotation) are not detected at startup: their records reach the listener with the dead letter headers and fall below the mark, reported as ordering violations. |
| 10 | Confirmed | No benchmark harness of its own: the cost of the Spring tier is scenario `I2` of [HLD-benchmark §2](HLD-benchmark.md#2-the-inbox-alone), run with increment 5. |
| 11 | Confirmed | The default error handler waits with the failed record's partition paused, not with the thread asleep (LLD-spring §3.4). |

## LLD-observability §7

Increment 4, [LLD-observability §7](LLD-observability.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | One SPI, `InboxSpanRecorder`, for traces and for the MDC, with a `composite`; the MDC as a recorder in `tandem-inbox-kafka`, so that the core runs it around the handler on every tier. |
| 2 | Confirmed | No span for an event without a readable trace context (LLD-observability §4), as Tandem's relay does. |
| 3 | Confirmed | On Spring, the outcome and ids added to Spring Kafka's listener observation; no second span, and no OpenTelemetry recorder autoconfigured. |
| 4 | Confirmed | `stuck.age_seconds` tagged by consumer, stream and partition, not by source; 0 once unstuck. |
| 5 | Confirmed | Histogram ceilings fixed at 1 minute (handle) and 1 hour (end to end). |
| 6 | Confirmed | The exception's message never reaches a span, only its class. |
| 7 | Confirmed | `tandem.inbox.logging.mdc`, on by default. |
| 8 | Confirmed | No benchmark harness of its own: the cost of the adapters is a variant of scenario `I1` (`inline-observed`) of increment 5's harness ([HLD-benchmark §1](HLD-benchmark.md#1-module)). |
| 9 | Confirmed | No change to the examples: increment 4 adds no integration tier. |

## LLD-benchmark §8

Increment 5, [LLD-benchmark §8](LLD-benchmark.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | The module under `tools/`, a new directory, as Tandem's. |
| 2 | Confirmed | The overhead rows by draining a pre-filled topic (service time, no schedule), the latency rows by an open model with the intended time as `t0`. |
| 3 | Confirmed | `I6` simulates time instead of running for weeks, and measures sizes after a `VACUUM`. |
| 4 | Confirmed | The guarded form reached through a benchmark class in the package of `tandem-inbox-jdbc`. |
| 5 | Confirmed | The Spring scenarios on the Boot 4 line only. |
| 6 | Confirmed | The Spring Boot 4 BOM aligns the whole classpath of the harness, so every scenario runs with the Kafka client Boot 4 manages (4.2.x), not the floor of the libraries (3.9). |
| 7 | Confirmed | `E1` counts its latency from the intended time of the producer's write, carried in the payload, to the consumer's commit: the producer's own commit is inside that interval, and a late write counts its delay. |
| 8 | Confirmed | The drains count the outcomes returned by `apply`; `RecordingMetrics` only where a count of the inbox is compared with an injected one (`I7`, `E*`), since it keeps every latency in memory. |
| 9 | Confirmed | The reference host for the first results is the maintainer's Mac, stated as not a reference host; the open question of [HLD-benchmark §5](HLD-benchmark.md#5-open-questions) stays open. |
| 10 | Confirmed | CPU from a statistics stream per container, interpolated at the window's instants, instead of a `docker stats` call per sample: a one-shot call takes about a second to answer, which would put a hole in the window. `I2` (a Spring context runs its own listener), `I6` (simulated time), `I7` and `E2` to `E4` have no CPU rows. |
| 11 | Confirmed | `E1` analyzes the outbox once, early in the warm up, instead of leaving it to autovacuum: the plan of a production outbox, and a run that does not depend on when autovacuum's cycle falls. The other `E*` scenarios measure correctness, not latency, and keep the plain reset. |
| 12 | Confirmed | PostgreSQL is durable (`fsync`, `synchronous_commit`, `full_page_writes` on, checked at start): the defaults a production database runs with. The first runs, with the `fsync=off` of Testcontainers, are withdrawn and kept in the archive as superseded. A durable commit prices the disk of Docker's VM, which a reference host would price differently: one more reason the throughput is the host's, while the overhead against the baseline compares drains that pay the same commit. |
| 13 | Confirmed | Three replicates of every comparison and of `E1` in one session, alternated (forward, `--reverse`, forward), and one replicate of the scenarios that compare nothing (`I4`, `I6`, `I7`, `E2` to `E4`), whose figures are sizes and counts. |
| 14 | Confirmed | `HostState` records the host from inside the harness (best effort, a missing command is noted), instead of a session script beside it: a run started by hand is recorded too. |
| 15 | Confirmed | The consumers of the chain (`E1` to `E4`) are four, as many as a drain, instead of two. With durable commits a consumer transaction takes about 4 ms, so two consumers apply about 500 events a second, the rate of `E1`: the first durable runs measured their queue (p50 56 ms to 3.1 s, records waiting up to 600 ms in a polled batch, `e1-probe.csv`), not the chain. `I7` keeps two: it counts, it does not time. |
| 16 | Confirmed | `--database=mysql` runs the inbox alone on MySQL 8.4, with the server's defaults and the same durability check. The binary log stays on, as shipped. |
| 17 | Confirmed | A deadlock is tried again by the drain and counted, as an error handler does, instead of failing the run. |
| 18 | Confirmed | `I8`, the latency at a fixed rate without the outbox, so that both databases have one. |
| 19 | Confirmed | `I9`, correctness over a long run under faults. Its smoke run is part of `check`; the long one is started by hand. |

## LLD-release §10

Increment 5, [LLD-release §10](LLD-release.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | The first version, `0.1.0`; `1.0.0-rc.1` when the conditions of [HLD-api-stability §1](HLD-api-stability.md#1-what-100-freezes) hold. |
| 2 | Confirmed | The repository URL in the POM is Tandem's repository, `https://github.com/alirux/tandem-transactional-outbox-kafka`, where the inbox lives under `inbox/`. |
| 3 | Confirmed | A reduced port of Tandem's gates: binary compatibility only for the Java API, no schema compatibility test against the baseline's adapter; the OpenAPI gate with the Admin API ([LLD-admin §5](LLD-admin.md#5-the-contracts-gate)). |
| 4 | Confirmed | The Read the Docs project name, `tandem-inbox`, a project of its own. |
| 5 | Confirmed | One marketplace for the repository, named `tandem`: it lists the inbox's skill, and later the outbox's (LLD-release §6). |
| 6 | Confirmed | The site section as static files with no framework, its panels self-contained scripts ([site-section/README.md](../site-section/README.md)). |
| 7 | Confirmed | No evaluation fixture for the skill in the repository: it is tried by hand before a release ([release checklist](release-checklist.md)). |
| 8 | Confirmed | CI exercises Java 25, PostgreSQL 14 and 18, the Kafka client of Boot 4 (4.2.2) by properties on the test tasks. |

## LLD-admin §7

Increment 12, [LLD-admin §7](LLD-admin.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | Selectors as query parameters and body fields, never path segments (`GET /marks/aggregate`, `POST /marks/skip|reset|delete`). |
| 2 | Confirmed | A reason required in the contract on every write; `acknowledgeConsumerStopped` required on a reset and a delete that are not dry runs; no check of the consumer, its latest write shown instead (`lastWriteAt`). |
| 3 | Confirmed | The operator from the principal, else `unauthenticated`; never a field of the request. |
| 4 | Confirmed | `503 store-unavailable` for a failure of the store, `415` for a body that is not JSON. |
| 5 | Confirmed | Problem types under `https://tandem.codingful.com/inbox/problems/`, their pages in the site section. |
| 6 | Confirmed | Base path `/tandem-inbox/admin`, property `tandem.inbox.admin.base-path`. |
| 7 | Confirmed | Three reads added to `InboxAdmin` and `MarkAdminStore` as abstract methods, since nothing is released. |
| 8 | Confirmed | No index on `tandem_inbox_operation` for the audit trail. |
| 9 | Confirmed | A standalone server under a new `apps/` directory, versioned and released with the library, image on GHCR; Java 25 as Tandem's relay. |
| 10 | Confirmed | Tandem's OpenAPI gate ported whole, with its severity policy and its acceptance cases. |
| 11 | Confirmed | No change to the story of the Spring example: the Admin API is not an integration tier ([HLD-examples §2](HLD-examples.md#2-the-modules)). The standalone server and the CLI's end to end test are the runnable demonstration. A live mode outside the story (`run.sh --live`, [HLD-examples §6](HLD-examples.md#6-the-spring-example)) runs the standalone server beside the consumer to try the CLI on it; the example still depends on no class of the Admin API. |
| 12 | Confirmed | `AdminTransactions`, an interface of the module's internals, between the controllers and Spring's transactions, so the web tests run on the in memory store. |
| 13 | Confirmed | `415` and `406` raised around the choice of a handler are rendered by the path resolver, as `404` and `405`; the problem's content type is set on the response, so an `Accept` without JSON still gets it. |
| 14 | Confirmed | `GET /marks/summary`, the inbox's counterpart of Tandem's outbox summary: totals, per source and stream, the highest offset per partition and the latest operation; a window of one minute, fixed; at most 100 sources and streams, the most active, listed by name; no new index, its cost documented instead (LLD-admin §1.5). |

## LLD-cli §11

Increment 12, [LLD-cli §11](LLD-cli.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | A binary of its own, `tandem-inbox-cli`: the two command lines speak to different APIs with versions of their own. |
| 2 | Confirmed | Flags for every selector, no positional arguments. |
| 3 | Confirmed | Two live views: `marks summary --watch`, the dashboard of a consumer name as tandem-cli's `outbox summary --watch`, and `marks get --watch` for one aggregate. |
| 4 | Confirmed | Skip confirmed as well as reset and delete; for reset and delete the confirmation is the acknowledgement of the stopped consumer, preceded by the dry run. |
| 5 | Confirmed | Exit code 9 for `store-unavailable`; 401 and 403 both exit 3, read from the status since their body is the host's. |
| 6 | Confirmed | The logo with the name on two rows, to stay within 80 columns. |
| 7 | Confirmed | The manual generated into the user guide (`guide/cli-reference/`), not kept beside the code. |
| 8 | Confirmed | The end to end test against the standalone server's image, in CI. |
| 9 | Confirmed | The summary's dashboard: `5s` by default rather than tandem-cli's `2s`, bars for the writes of the last minute, offsets per second from the store's clock, at most 20 rows of each kind in a frame: the most active, kept in order of name. |
| 10 | Confirmed | A watch gives up after `--error-timeout`, `30s` of failed readings in a row (`0` never); a healthy watch has no time limit. tandem-cli's watch retries forever; this flag is this CLI's, and tandem-cli could take the same. |
| 11 | Confirmed | The dashboard's partition table shows `APPLIED/S` and `LAST_APPLIED`, a held partition in yellow. It needs `lastWriteAt` per partition in the summary, an addition within `/v1` (LLD-admin §1.5). Telling "nothing arrives" from "every partition stuck" stays Kafka's lag, which the API does not read. |
| 12 | Confirmed | A note on the dashboard explains an `APPLIED/S` at zero after a reset, while duplicates are discarded. A guess from the latest operation rather than a reading; the reading is increment 14 of the roadmap (the read position per partition). |

## LLD-mysql §11

Increment 7, [LLD-mysql §11](LLD-mysql.md). The decisions shared with the outbox are in
[HLD-mysql](../../docs/HLD-mysql.md).

| # | Status | Decision |
|---|---|---|
| 1 | Confirmed | A read or an operation on a `source` or `stream` MySQL cannot store is refused with an `IllegalArgumentException`, and `400` from the Admin API, instead of answering that there is no mark. |
| 2 | Confirmed | A product that is neither MySQL nor MariaDB runs the PostgreSQL statements, as today, and is not refused. |
| 3 | Confirmed | A skip creates the row when it is missing with a first write, then reads it locked. A skip that waited for the aggregate's first event records that event's mark as the mark before, where PostgreSQL records none. |
| 4 | Confirmed | The first schema version on MySQL is 3, that of the PostgreSQL schema it mirrors, so a number means the same on both. |
| 5 | Confirmed | The seam lands first, with PostgreSQL alone and its suites unchanged. |
| 6 | Confirmed | The guarded form of the write, used by tests and the benchmark, stays on PostgreSQL only. |
| 7 | Confirmed | The write reports whether it created the row through `LAST_INSERT_ID(x)`, so the first event of an aggregate costs one statement, as a later one. The token stays, for the answer that lost it. The price is a changed `LAST_INSERT_ID()` in the session. |
