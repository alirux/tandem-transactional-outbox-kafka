# Tandem Inbox: Admin API LLD

**Version:** 0.1 (draft)  
**Modules:** `tandem-inbox-admin` · package `com.codingful.tandem.inbox.admin`;
`tandem-inbox-admin-server` · package `com.codingful.tandem.inbox.admin.server`; additions to
`tandem-inbox-core`, `tandem-inbox-jdbc`, `tandem-inbox-test`  
**Depends on:** `tandem-inbox-admin`: `tandem-inbox-spring` (api), Spring Web MVC and
`jackson-annotations` `compileOnly`. `tandem-inbox-admin-server`: `tandem-inbox-admin`, Spring Boot,
the PostgreSQL driver.  
**Increment:** 12 ([HLD §6.1](HLD.md#61-roadmap-after-the-first-release))  
**Implements:** [HLD-admin §1 to §4](HLD-admin.md), the contract [admin-api.openapi.yaml](admin-api.openapi.yaml)

Decisions only; the reasoning is in [background.md §26](background.md#26-the-admin-api-and-the-cli). The CLI
is in [LLD-cli](LLD-cli.md).

## 1. The Java API grows by the reads the contract needs

The contract reads three things the Java API of increment 3 does not: the audit trail, the summary of a consumer name (§1.5) and the time of the
latest write to a selection of marks.

### 1.1 Values, in `core`

```java
public enum OperationKind { SKIP, RESET, DELETE }

public record Operation(long id, OperationKind kind, String consumer, String source, String stream,
        String aggregateId, Long eventId, Long markBefore, Long markAfter, long marksChanged,
        String operator, String reason, Instant performedAt) { }
```

`Operation` is the row of `tandem_inbox_operation` ([LLD-jdbc §10.3](LLD-jdbc.md#103-the-operation-record)):
`kind`, `consumer`, `operator`, `reason` and `performedAt` not null, `marksChanged` not negative; the
others `null` where the row has `NULL`. A kind this version does not know, written by a later one sharing
the database, is not readable as an `OperationKind`: the store skips the row (§1.3).

### 1.2 `InboxAdmin` (provided) and `MarkAdminStore` (SPI)

```java
// InboxAdmin, implemented by MarkAdmin
List<Operation> operations(String consumer, long beforeId, int limit);
Optional<Instant> lastWrite(MarkSelector selector);
Optional<Instant> lastWrite(String consumer);

// MarkAdminStore, the same three methods
```

| Method | Returns |
|---|---|
| `operations` | The operations of the consumer name with an id below `beforeId`, newest first, at most `limit` (1 to 1000; the contract's page is at most 500, the extra row of §3.4 always fits). `Long.MAX_VALUE` for the first page. |
| `lastWrite(selector)` | The latest `updatedAt` among the selected marks; empty when none is selected. |
| `lastWrite(consumer)` | The same over every mark of the consumer name. |

- In the caller's transaction, as every method of increment 3: `IllegalStateException` with none, a
  `MarkStoreException` when the store fails. Not logged: they are reads.
- Abstract methods on both interfaces: nothing is released yet, so the rule of `default` methods on an SPI
  ([HLD-api-stability §2](HLD-api-stability.md#2-interfaces-and-evolution)) does not apply to them.

### 1.3 On PostgreSQL

```sql
SELECT id, kind, consumer, source, stream, aggregate_id, event_id, mark_before, mark_after, marks_changed,
       operator, reason, performed_at
  FROM tandem_inbox_operation WHERE consumer = ? AND id < ? ORDER BY id DESC LIMIT ?

SELECT max(updated_at) FROM tandem_inbox_mark WHERE consumer = ? [AND source = ? [AND stream = ? [AND aggregate_id = ?]]]
```

- No new index: the operation table grows by one row per operation, and the mark query filters on the
  leading columns of the mark's primary key, as the dry runs already do.
- A row of an unknown kind is skipped with a `WARN`: a page may then hold fewer rows than asked, and the
  next page starts below the last row returned, so nothing is lost.

### 1.4 In memory and the contract

`InMemoryMarkStore` keeps its operations in a list and implements the three methods;
`MarkAdminStoreContract` gains their cases (§6).

### 1.5 The summary of a consumer name

`InboxAdmin.summary(consumer)` and `MarkAdminStore.summary(consumer)` return a `MarkSummary` (core): the
count of the marks, how many were written in the minute before the read (`MarkSummary.RECENT`), the latest
write, per source and stream the same with the highest offset kept on each partition, and `readAt`, the
store's clock. A store reads one group per source, stream and partition and builds the value with
`MarkSummary.of`, so the arithmetic is the same on every store.

```sql
SELECT c.at, g.source, g.stream, g.last_partition, g.marks, g.recent, g.last_write, g.highest_offset
  FROM (SELECT now() AS at) c
  LEFT JOIN (SELECT source, stream, last_partition, count(*) AS marks,
                    count(*) FILTER (WHERE updated_at > now() - make_interval(secs => ?)) AS recent,
                    max(updated_at) AS last_write, max(last_offset) AS highest_offset
               FROM tandem_inbox_mark WHERE consumer = ?
              GROUP BY source, stream, last_partition) g ON true
```

- **One pass over the consumer name's marks, no new index**: about 0.26 s per million marks of the consumer
  name on PostgreSQL 16 (a parallel scan of three workers, measured on a laptop with a table of two million).
  An index on `updated_at` would make every write of the consumer pay for a read an operator makes; a
  dashboard polls every few seconds, so the CLI's default interval for it is `5s` ([LLD-cli §2.2](LLD-cli.md#22-marks-summary-and-its-dashboard)).
- **The store's clock** for the window and for `readAt`: ages and rates computed by a client never depend on
  its own clock.
- **The highest offset** is the highest `last_offset` among the marks of a partition: while the consumer runs,
  about the offset of the latest record it applied there. A reset clears the positions it lowers, and a
  duplicate does not move a position, so it is a gauge of progress, not a committed offset. Kafka's lag needs
  the broker, which the API never reads.
- **The latest write per partition** (`lastWriteAt` of a partition) is the `max(updated_at)` of the same group
  over the marks whose latest write is not a skip: about when the consumer last applied a record there. A
  partition behind the others of its stream is held by a record retried in place, and the skip that passes over
  that record must not make it look recent before it moves. A mark's latest write is a skip when its
  `updated_at` equals the `performed_at` of a skip of its aggregate in the trail: both are the `now()` of the
  skip's transaction. The trail of a consumer name is read once per summary, without an index on it: operations
  are few. When every mark of a partition was last written by a skip, the plain `max(updated_at)` stands. Added
  within `/v1`, required in the answer.

## 2. `tandem-inbox-admin`

### 2.1 Build

As the Spring modules ([LLD-spring §1](LLD-spring.md#1-build)): one artifact for Boot 3 and 4, Spring
`compileOnly` (`spring-web`, `spring-webmvc`, `spring-boot-autoconfigure`, `jakarta.servlet-api`), the matrix
`test`, `bootLatestThreeTest`, `bootFourTest`. Of Jackson, `jackson-annotations` only, the one artifact
Jackson 2 and 3 share; a fourth task, `jacksonThreeTest`, runs a source set of its own on a stock Boot 4
classpath (Jackson 3, no Jackson 2 databind, asserted absent) and serves one request of each operation.

### 2.2 Types

| Type | Kind | Content |
|---|---|---|
| `TandemInboxAdminAutoConfiguration` | Public autoconfiguration, the module's one public type | §2.3. |
| `internal.*` | Not part of the API | Controllers, wire records, problems, error handling, `AdminEnabled`, `AdminTransactions`. |

The two properties, `tandem.inbox.admin.enabled` (default `false`) and `tandem.inbox.admin.base-path` (default
`/tandem-inbox/admin`), are read from the environment, with no properties class: their metadata is written in
`additional-spring-configuration-metadata.json`, and `ConfigurationReferenceTest` renders them into a block of
their own in `guide/configuration.md`.

### 2.3 Autoconfiguration

```java
@AutoConfiguration(afterName = {"com.codingful.tandem.inbox.spring.TandemInboxAutoConfiguration",
        /* the transaction and DataSource transaction manager autoconfigurations, Boot 3 and 4 names */})
@ConditionalOnWebApplication(type = SERVLET)
@ConditionalOnClass(name = "org.springframework.web.servlet.DispatcherServlet")
@Conditional(AdminEnabled.class)
@ConditionalOnBean(InboxAdmin.class)
```

- `AdminEnabled` reads `tandem.inbox.admin.enabled` as the text `true`, ignoring case, and nothing else;
  every class that needs to know whether the API is served asks `AdminEnabled.isEnabled(Environment)`.
- Beans: the two controllers, the exception handler, the path resolver, and `AdminTransactions` on the
  application's `PlatformTransactionManager` (`@ConditionalOnMissingBean`): a `TransactionTemplate` per request
  kind, read only for the reads, default for the writes. The tests replace it with one over
  `InMemoryTransactions`.
- At startup, one `INFO` line: the API is served at the base path, with no authentication of its own.
- The base path is a placeholder in each controller's `@RequestMapping`
  (`${tandem.inbox.admin.base-path:/tandem-inbox/admin}/v1/...`), so the host's paths are untouched. A base path
  that does not start with `/`, or ends with `/`, stops the context with a message naming the property.

### 2.4 Controllers

`MarksController` and `OperationsController`, in `internal`, one method per `operationId`:

| Operation | Calls |
|---|---|
| `getMark` | `admin.mark(consumer, key)` in a read only transaction; empty is `404 not-found`. |
| `getMarksSummary` | `admin.summary(consumer)` and `admin.operations(consumer, MAX_VALUE, 1)` in one read only transaction; at most 100 sources and streams: beyond 100, the 100 with the most writes in the last minute (ties by name), still ordered by source and stream, and `streamsTruncated`. |
| `skipEvent` | `admin.skip(...)` in a write transaction. |
| `resetMarks` | `admin.lastWrite(selector)`, then `resetDryRun` or `reset`, in one transaction. |
| `deleteMarks` | `admin.lastWrite(consumer)`, then `deleteMarksDryRun` or `deleteMarks`, in one transaction. |
| `listOperations` | `admin.operations(consumer, beforeId, limit + 1)`; the extra row says whether a next page exists. |

- The wire records (`MarkView`, `MarksSummary`, `StreamMarks`, `PartitionOffset`, `SkipRequest`, `ResetRequest`, `DeleteRequest`, `MarksResult`,
  `OperationView`, `OperationPage`) are Java records with `@JsonInclude(NON_NULL)` and `@JsonFormat` on the
  instants (ISO 8601, UTC). No databind type anywhere in the module.
- Validation in the controller, before any transaction, into `InvalidParameterException` with a `detail`
  naming the field: required fields present, names not blank and at most 255 code points, a reason not
  blank and at most 1000, `aggregateId` only with `stream`, `fromId` above `Long.MIN_VALUE`, `limit` 1 to
  500, a cursor that is a positive decimal `long`. The rules are the core's (`MarkKey`, `MarkSelector`,
  `Audit`), checked again by their constructors.
- Not a dry run and `acknowledgeConsumerStopped` not `true`: `ConsumerStopNotAcknowledgedException`, before
  any transaction.
- The operator: `request.getUserPrincipal()`, its name when present and not blank, cut to 255 code points;
  otherwise `unauthenticated`.

### 2.5 Errors

| Problem slug | Status | Raised by |
|---|---|---|
| `invalid-parameter` | 400 | The controller's validation; Spring's own: a missing or unparsable parameter, an unreadable body. |
| `consumer-stop-not-acknowledged` | 400 | A reset or a delete without the acknowledgement. |
| `not-found` | 404 | No mark; a path under the base path no controller maps. |
| `method-not-allowed` | 405 | A method the path does not define, with `Allow`. |
| `not-acceptable` | 406 | An `Accept` that admits neither `application/json` nor `application/problem+json`. |
| `unsupported-media-type` | 415 | A body with another `Content-Type` than JSON. |
| `internal-error` | 500 | Anything else; logged at `ERROR` with the stack, the body says nothing of it. |
| `store-unavailable` | 503 | `MarkStoreException`, `DataAccessException`, `TransactionException`; logged at `WARN`. |

- `AdminExceptionHandler`: `@RestControllerAdvice(basePackageClasses = ...)` on its own package, so it never
  sees the host's controllers, and ordered first, so a host's unscoped advice never renders the API's errors.
  The framework's exceptions are matched as `Exception` and tested by type, so no handler signature names a
  Servlet type. Each problem is the enum `Problems`: `type` `https://tandem.codingful.com/inbox/problems/{slug}`,
  `title`, `status` and a `detail` always present, no `instance`, sent as `application/problem+json` with the
  content type set on the response, so an `Accept` without JSON does not stop it. The `detail` of a `400` names
  the field; the others carry no exception message.
- `AdminPathExceptionResolver`: a `HandlerExceptionResolver` ordered first, acting only on requests whose
  path starts with the base path, for what is raised before a controller is chosen (`NoHandlerFoundException`
  and `NoResourceFoundException` as 404, `HttpRequestMethodNotSupportedException` as 405 with `Allow`,
  `HttpMediaTypeNotSupportedException` as 415, `HttpMediaTypeNotAcceptableException` as 406). Spring
  Framework 6.1, the floor of Boot 3.3, raises an unknown path as `NoHandlerFoundException` or
  `NoResourceFoundException` by default, so the module adds no handler mapping of its own.

### 2.6 Logs

The Java API logs each write at `INFO` with the operator and the reason
([LLD-core §12.2](LLD-core.md#122-inboxadmin-provided)); the module adds nothing for a success. Logger
`com.codingful.tandem.inbox.admin`.

## 3. Wire details

### 3.1 Ids

Every event id and mark is a JSON integer (`int64`); clients in languages without 64 bit integers read them
as strings at their own risk, as Tandem's ids.

### 3.2 Times

`updatedAt`, `lastWriteAt`, `performedAt`: ISO 8601 with offset `Z`, to the microsecond PostgreSQL keeps.

### 3.3 Absent fields

A `null` is never sent: an absent field means no value (`position` of a mark with none, `lastWriteAt` with no
selected mark, the optional columns of an operation).

### 3.4 The cursor

The decimal id of the last operation of the page, opaque to clients. The controller asks the store for
`limit + 1` rows: `nextCursor` is present only when the extra row came back.

## 4. `tandem-inbox-admin-server`

Under `apps/`, not on Maven Central, out of the BOM and of the javadoc convention, as the examples.

- A Spring Boot application, `TandemInboxAdminServer`, with `tandem-inbox-admin`, `spring-boot-starter-web`,
  `spring-boot-starter-jdbc`, `spring-boot-starter-actuator` and the PostgreSQL driver; Java 25 toolchain.
  No Kafka on its classpath.
- `application.properties`: `tandem.inbox.admin.enabled=true`; the datasource from `SPRING_DATASOURCE_*`;
  the API on 8080, the actuator's health probes on 8081 (`/actuator/health/liveness`, `/readiness`).
- It applies no schema: the database is the consumer's, migrated by the consumer's deployment. Without the
  schema at version 2 or later it does not start ([LLD-spring §8.1](LLD-spring.md#81-the-inboxadmin-bean)).
- The executable jar (`bootJar`) and an image built from it (`apps/tandem-inbox-admin-server/Dockerfile`):
  layered, non root user 10001, `JAVA_TOOL_OPTIONS=-XX:MaxRAMPercentage=75`, the licence in `/licenses`.
- Version: the library's (`VERSION`); released by `release.yml` on the library's tag, image
  `ghcr.io/alirux/tandem-inbox-admin-server:<version>`, jar attached to the GitHub release.
- Security: none of its own, as the module. The guide shows the two common setups: an internal network, or
  Spring Security added in a derived image.

## 5. The contract's gate

Tandem's OpenAPI gate, ported into `buildSrc` (`../tandem/docs/LLD-api-stability.md` §6):

- `checkOpenApi`, part of `check` of `tandem-inbox-admin`: `oasdiff validate` on the document, then
  `oasdiff breaking` against the document of the baseline tag, with Tandem's severity policy
  (`gradle/oasdiff-severity-levels.txt`), and the comparison of problem slugs and server URLs. With an empty
  baseline only the validation runs. oasdiff runs from the image the catalog pins by digest; Docker is
  already needed by the integration tests.
- A declared break goes in `gradle/accepted-breaks.txt`, as the other gates.
- Tandem's acceptance cases for the gate (`checkOpenApiCases`) are ported with it.

## 6. Tests

| Class | Covers |
|---|---|
| `MarkAdminTest` (core) | The reads: no transaction refused; the bounds of `limit`; delegation to the store. |
| `MarkSummaryTest` (core) | The groups summed per source and stream and in total, ordered, partitions without a position left out. |
| `MarkAdminStoreContract` (test) | `operations`: newest first, below `beforeId`, at most `limit`, one consumer only; `lastWrite` over each selector shape, empty with no mark; `summary` per source, stream and partition, a mark without a position counted but in no partition, another consumer name left out. |
| `JdbcMarkAdminStoreContractIT` (jdbc) | The contract on PostgreSQL; a row of an unknown kind skipped. |
| `MarksApiTest`, `OperationsApiTest` | Each operation on MockMvc over `MarkAdmin` and `InMemoryMarkStore`: success, every `400`, the acknowledgement, `404`, `503`, the operator from the principal or `unauthenticated`, paging; every response validated against the contract. |
| `ErrorsTest` | `404` on an unknown path, `405` with `Allow`, `406`, `415`, an unreadable body, `500`, each a problem; a problem whatever the `Accept`; a host controller keeps its own errors. |
| `AutoConfigurationTest` | Off by default; on with `true` only, ignoring case and blanks (`yes`, `on`, `1` refused); not served without an `InboxAdmin` or outside a servlet application; the base path applied and validated. |
| `ConfigurationReferenceTest` | The two properties rendered in `guide/configuration.md`. |
| `ProblemTypePagesTest` | Every slug in the contract has a page in `site-section/inbox/problems/`, and every page a slug. |
| `JacksonFootprintTest` | No class of the module references a databind type. |
| `AdminIT` | The six operations on PostgreSQL through MockMvc and the real `JdbcMarkAdminStore`, the audit rows written with the operator. |
| `StockBootFourTest` (`jacksonThreeTest` source set) | Jackson 2 databind absent, Jackson 3 present; one request of each operation. |
| `TandemInboxAdminServerIT` (server) | The application starts on PostgreSQL with the schema, answers a `getMark` and a problem for an unknown path, exposes the probes on the management port only. |

- One web setup shared by every web test (`AdminWeb`): a real servlet context with `@EnableWebMvc` and the
  autoconfiguration, so the advice and the resolver run in their real order.
- Requests are built by a small `RequestBuilder` of the tests (`Req`) on `MockHttpServletRequest`: Spring
  Framework 7 changed the return types of `MockHttpServletRequestBuilder`, so test code compiled on the Boot 3
  baseline would not link on the Boot 4 line.
- Responses are validated with `swagger-request-validator` against the document, as Tandem's.

## 7. Decisions to confirm

Taken during the LLD of increment 12 without the user's confirmation:

1. Selectors as query parameters and body fields, never path segments (`GET /marks/aggregate`,
   `POST /marks/skip|reset|delete`).
2. A reason required in the contract on every write; `acknowledgeConsumerStopped` required on a reset and a
   delete that are not dry runs; no check of the consumer, its latest write shown instead (`lastWriteAt`).
3. The operator from the principal, else `unauthenticated`; never a field of the request.
4. `503 store-unavailable` for a failure of the store, `415` for a body that is not JSON (Tandem answers it
   `400`).
5. Problem types under `https://tandem.codingful.com/inbox/problems/`, their pages in the site section.
6. Base path `/tandem-inbox/admin`, property `tandem.inbox.admin.base-path`.
7. Three reads added to `InboxAdmin` and `MarkAdminStore` as abstract methods, since nothing is released.
8. No index on `tandem_inbox_operation` for the audit trail.
9. A standalone server under a new `apps/` directory, versioned and released with the library, image on
   GHCR; Java 25 as Tandem's relay.
10. Tandem's OpenAPI gate ported whole, with its severity policy and its acceptance cases.
11. No change to the Spring example: the Admin API is not an integration tier
    ([HLD-examples §2](HLD-examples.md#2-the-modules)), and the example's story stays as it is. The standalone
    server and the CLI's end to end test are the runnable demonstration.
12. `AdminTransactions`, an interface of the module's internals, between the controllers and Spring's
    transactions, so the web tests run on the in memory store.
13. `415` and `406` raised around the choice of a handler are rendered by the path resolver, as `404` and
    `405`; the problem's content type is set on the response, so an `Accept` without JSON still gets it.
14. `GET /marks/summary`, the inbox's counterpart of Tandem's outbox summary, added after the
    first cut ("as in the outbox"): totals, per source and stream, the highest offset per partition and the
    latest operation; a window of one minute, fixed; at most 100 sources and streams, the most active, listed
    by name; no new index, its
    cost documented instead (§1.5).
