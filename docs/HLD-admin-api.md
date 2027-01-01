# Tandem: Admin API (Design Note)

**Status:** Implemented. `tandem-admin` serves the `/v1` contract, and `tandem-cli` is its command-line client.  
**Companion to:** HLD §7.2 (Admin API)  
**Contract:** [admin-api.openapi.yaml](admin-api.openapi.yaml)

A REST operations layer over the outbox (the *sends*), plus operational control of the
relay. Built **API-first**: the OpenAPI document is the source of truth and is defined and
reviewed *before* the implementation.

---

## 1. API-first approach

The contract leads, the code follows:

1. **The OpenAPI document is authored and reviewed first** ([admin-api.openapi.yaml](admin-api.openapi.yaml)).
2. **The implementation conforms to it** — controllers/DTOs are generated from or validated
   against the spec; the spec is not back-derived from the code.
3. **Every API change starts in the spec** — modify the OpenAPI, review it, then implement.
   A breaking change to the contract is a breaking change to the library (semver).
4. **The contract is the shared artifact** — the future Admin Web UI and any CLI
   or third-party tooling consume this same contract; nothing depends on implementation
   internals.

This approach is recorded as a project convention in [AGENTS.md](../AGENTS.md) and applies
to any future external API Tandem exposes, not only the Admin API.

**CI contract validation.** The OpenAPI document is validated on every build, independent of
any editor, so real spec problems are caught at build time: `oasdiff validate` checks
[admin-api.openapi.yaml](admin-api.openapi.yaml) against the OpenAPI specification and fails on
any finding ([LLD-api-stability.md](LLD-api-stability.md) §6.1). A dedicated linter
(`redocly lint`) remains *optional* for style and governance rules (naming, descriptions,
examples). See §5 for the full testing strategy.

**Backward *and* forward compatibility.** Two distinct, equally important promises:

- **Backward compatibility (provider side).** Within a major version (`/v1`), changes are
  **additive only**: new optional fields, new endpoints/operations, never a removal, rename,
  type change, newly-required field, narrowed range, or changed error `type` slug. Breaking
  changes go to `/v2`. The compatibility gate of [LLD-api-stability.md](LLD-api-stability.md)
  §6 enforces this against the previous release.
- **Forward compatibility (consumer side).** Older consumers must keep working against a
  newer provider, so consumers must be **tolerant readers** — ignore unknown response fields
  and unknown enum values, never reject a payload for extra properties. Response schemas are
  deliberately **open** (no `additionalProperties: false`). **Over-strict JSON validation is a
  forward-compatibility hazard**: a client (or a validation layer) configured to reject
  unknown fields breaks the moment the provider adds an additive field — which is exactly why
  we do *not* lock request/response bodies to `additionalProperties: false`.

---

## 2. Operations covered

| Area | Operations |
|---|---|
| **Outbox — read** | health summary (counts per status, lag count/age); search messages (by status / aggregate / type / time / **correlation id**); get one message with full payload + headers |
| **Outbox — act** | replay one message; bulk replay by criteria (with `dryRun` preview); discard a FAILED message (explicit ordering-break acknowledgement required) |
| **Relay** | status (state, bucket coverage, worker count); pause / resume (whole relay or a single bucket); **per-bucket ownership + lag**, listed or one at a time (spot uncovered/hot buckets); **active workers**; **force-release a bucket** for reassignment (zombie owner recovery) |

Replay builds on the per-aggregate `ReplayService` (§6.2).

**Search by correlation id is the incident-time entry point**, not just one filter among the
others. The correlation id typically originates *outside* the application (an inbound request
header, a consumed message) and is what an operator actually holds when an investigation starts —
from a log line, an alert, or a customer ticket — whereas the aggregate id the other filters are
built around is usually not known yet. Since production database access is normally forbidden (§1),
this API is the only place the question can be asked at all. It is backed by its own indexed column
rather than a scan over the `headers` JSONB (HLD-tracing §4.1), and it returns **many** rows —
one correlation id groups the whole business operation, typically across several aggregates — so it
is paginated like any other search and usually combined with `status`.

The Admin API exposes no attempt-level forensic history (a timeline of every delivery attempt
per message). It is **designed but not built**, and its two operations were removed from this
contract rather than published unimplemented — [HLD-attempt-archive.md](HLD-attempt-archive.md)
§8 holds the endpoint and schema definitions, so restoring them is an additive `/v1` change.

---

## 3. Opt-in and security (Pareto, §1.1)

- **Off by default.** The Admin API is an attack surface; it is not exposed unless explicitly
  enabled (`tandem.admin.enabled=true`). When off there is no endpoint, no controller bean,
  and no cost.
- **Isolated in embedded mode.** Every `@RestControllerAdvice` in `tandem-admin` is scoped with
  `basePackages` to its own package tree, never left unscoped. An unscoped advice applies to
  every controller in the whole `ApplicationContext` — in embedded mode that includes the host
  application's own controllers, which have nothing to do with Tandem; an unrelated exception
  from the host's own endpoint would otherwise be rendered as one of this module's RFC 9457
  problems. Scoping keeps the Admin API's error handling from ever touching the host's.
- **Security is the host's responsibility.** Tandem ships the endpoints, *not* the
  authentication. The OpenAPI declares `bearerAuth` / `apiKeyAuth` security schemes as the
  expected shape, but wiring real authentication/authorization (e.g. Spring Security) is the
  application's job. Tandem documents this prominently and does not ship an open-by-default
  management surface.
- **Write operations are audit-logged, including the caller when the host authenticates one.**
  Every mutating endpoint (replay, bulk replay, discard, pause, resume, release) logs at `INFO`
  once it succeeds, with the affected identifiers and an `actor` field. `actor` is read from the
  servlet `java.security.Principal` Spring MVC binds automatically on the controller method —
  populated by *whatever* mechanism the host installs (Basic auth, an OAuth2 resource server, a
  custom filter), never a hard dependency on Spring Security specifically. When the host runs no
  authentication, `actor` is absent from the log rather than an invented value — consistent with
  "security is the host's responsibility" above. Reads are not logged: an operator's own
  dashboard polling `GET /relay/status` every few seconds would otherwise flood the log with
  traffic that never mutates anything.
  **Replay additionally leaves its trace on the row**, via the `replays` counter the reset
  increments and `OutboxEntry.replays` exposes. The log alone was not enough for this one
  operation: it lives in a different process from the database an operator inspects, and rotates —
  so a row that had been replayed was indistinguishable from one that never was, which is exactly
  what the audit-trail argument for this API rules out. The field is deliberately **not** `required`
  in the contract, so an admin instance older than it simply omits it during a mixed-version rollout.
  The counter covers the **lifetime** of the row, where `attempts` is only the budget of the current
  delivery round and must reset; it is counted rather than flagged because "replayed twice" is a
  materially different story from "replayed once" when reconstructing an incident. It is additive and
  `NOT NULL DEFAULT 0`, so existing rows read as never-replayed with no backfill, and the relay's claim
  query does not select it, so a relay older than the column keeps working against a migrated database
  (HLD §1.4). The relay's ordering detector also reads it (HLD-seq §6.2).
- **Configurable base path + versioned** — a configurable base (default `/tandem/admin`)
  plus a fixed major-version segment `/v1`, so the effective default is `/tandem/admin/v1`.
  A breaking change ships under `/v2` alongside `/v1` (matching the semver release rule in
  AGENTS.md).
- **Errors are RFC 9457 Problem Details** — every 4xx/5xx returns
  `application/problem+json` with the standard `type` / `title` / `status` / `detail` /
  `instance` fields (extension members allowed), per the `ProblemDetail` schema in the contract.
  The **`type` is always a canonical `https://tandem.codingful.com/problems/{slug}` URL**
  (never `about:blank`). The `{slug}` (kebab-case) is the **stable machine identifier** consumers
  match on; it never changes once published. Each URL is also **dereferenceable**: it resolves to a
  human-readable page under `site/problems/`, published to `tandem.codingful.com`, so a new problem
  type ships together with its page (the reason for a URL over `about:blank` or a URN: the
  identifier and its documentation are the same string). Current slugs: `unauthorized`,
  `not-found`, `internal-error`, `invalid-parameter`, `message-not-replayable`, `ordering-break-not-acknowledged`,
  `replay-no-selector`, `message-not-discardable`, `relay-coordination-unsupported`,
  `method-not-allowed`, `not-acceptable`.

  **Every response under `{base-path}/v1` is a problem, including the ones no controller sees.** Spring
  rejects an unknown path (404) and a method the path does not define (405) before choosing a handler,
  so the advices, scoped to Tandem's packages to leave the host's controllers alone, never apply to
  them. A resolver scoped by **path** instead renders both (`not-found`, and `method-not-allowed`
  with `Allow`), on the Servlet stack, and leaves every other path to the host. An `Accept` header no
  operation can satisfy (406, `not-acceptable`) does reach a controller and is handled by the generic
  advice like any other error.

---

## 4. Architecture (Hexagonal, §1.2)

The admin operations are framework-agnostic **use cases** over core ports (`OutboxQuery`,
`RelayQuery`, `ReplayService`, `DiscardService`, `RelayControl`); REST is a **driving adapter**
implementing the OpenAPI on top of them, through two internal use cases in `tandem-admin`
(`OutboxAdminService`, `RelayAdminService`). This keeps the operations
testable without HTTP and lets the future Admin Web UI reuse the same REST contract rather
than the internals.

**Reuse is partial — the read side is a new persistence path.** Write-side and act-side
operations do delegate to existing core ports: replay is `ReplayService` (already
implemented as `JdbcReplayService`), and the lag figures in `OutboxSummary` come from
`OutboxStore.lag()`. **The reads do not.** `OutboxRepository` is insert-only, and
`OutboxStore` is relay-shaped — its `claimBatch` is bucket-scoped and *mutates* rows to
`IN_FLIGHT`. Nothing exposes read-one-by-id, search-by-criteria, or count-per-status. Those
arrive as a new core port (`OutboxQuery`) with a `tandem-jdbc` adapter, implemented by
`InMemoryOutbox` as well so the use cases stay unit-testable without a database. Discard
(`FAILED` → `DISCARDED`) is likewise a genuinely new verb with no existing code path: it gets
its own core port, `DiscardService` (a single `discard(id, reason)` method), following the same
shape as `ReplayService` rather than being folded into `OutboxStore` — the admin-only ops never
belong in the relay's claim/mark/cleanup contract every adapter must implement (the same
reasoning that kept `OutboxQuery` out of `OutboxStore`, IMPLEMENTATION-PLAN-admin-api.md §3.3).
A discarded row also records the operator's reason in a new, additive `discard_reason` column —
kept separate from `last_error` so discarding a `FAILED` row does not erase why it failed in the
first place.
See [IMPLEMENTATION-PLAN-admin-api.md](IMPLEMENTATION-PLAN-admin-api.md) §1.

**Three independent models, on purpose.** The read port does **not** return the write/relay
model, and the REST layer does **not** serialize core types:

| Model | Owner | Job |
|---|---|---|
| `OutboxMessage` / `OutboxRecord` | `tandem-core` | The row being **written and delivered** (`payload` mandatory — a message without one cannot be published). |
| The read model behind `OutboxQuery` | `tandem-core` | The row being **read**; the list shape deliberately carries no payload. |
| The REST DTOs | `tandem-admin` | The row **on the wire**, evolving with the OpenAPI. |

Each split answers a different rigidity. Read/write independence stops a read-side need from
pushing a change into the type the relay depends on — and it is what lets the list view avoid
reading the `payload` column at all, rather than loading it and discarding it. API/core
independence keeps two **separately published, separately frozen** contracts — the OpenAPI,
consumed by REST clients Tandem never sees, and the Java surface an adopter compiles against —
from forcing changes on each other, and keeps serialization concerns out of a module whose
defining property is having no dependencies.

The contract's names are kept **deliberately distinct** from the library's for the same reason:
the API schema is `OutboxEntry` (paginated as `OutboxEntryPage`), not `OutboxMessage`, which is
the core's *write* model. Sharing a name would make two independently-evolving types read as one.

**The DTOs name no JSON binding at all.** Spring Boot 3 carries Jackson 2 and Spring Boot 4 — from
4.0.0, not 4.1 — carries Jackson 3 under a different package, so a module embedded in either kind
of application may use only what the two generations share: the annotations. `payload` therefore
travels as a **JSON text fragment** written verbatim through `@JsonRawValue`, not as a parsed tree,
with the "are these bytes JSON?" verdict made in the module itself (it cannot be assumed: the
baseline schema documents storing a binary serializer's output in that column). Timestamps are
pinned with `@JsonFormat`, so the contract's `date-time` rendering does not depend on how the host
application happens to have configured its mapper. Naming a binding type here is what previously
reached a `@Bean` signature and stopped the module from starting on every Boot 4 line —
[LLD-spring-config §1.3](LLD-spring-config.md) has the measurements and the two gates that now
prevent it.

- **Module:** `tandem-admin` (optional). Contains the use-case logic and the Spring-based
  REST adapter that realises [admin-api.openapi.yaml](admin-api.openapi.yaml). It depends
  only on `tandem-core` (ports/models) and `tandem-jdbc` (DB access) — **never on the client
  application's domain code**.
- **Enablement:** Spring autoconfiguration gated by `tandem.admin.enabled` and the module's
  presence on the classpath.

### 4.1 Deployment models — embedded or fully standalone

Because **the database is Tandem's coordination point**, the Admin API needs nothing from
the client service at runtime except access to its outbox database. It supports two models:

- **Embedded** — added as a module inside the client Spring application; same process,
  simplest setup. When that application also runs the relay, the Admin API uses the relay's
  `OutboxStore` instead of contributing one: its autoconfiguration is ordered after the relay's, so
  the store built from `tandem.relay.max-attempts` is the only one in the context.
- **Standalone (fully independent)** — its own deployable Spring Boot service, pointed at the
  client application's datasource. **No runtime dependency on the client service**:
  independent lifecycle, independent scaling, and a separate security boundary (the
  management surface can be isolated on an internal network instead of being exposed from the
  client app). It needs only DB credentials.

**Why this works — the operations split cleanly:**

| Operation group | How it acts | Standalone-safe? |
|---|---|---|
| Reads (summary, search, detail) | DB queries | ✅ DB-only |
| Replay (single / bulk) | `UPDATE` rows back to `PENDING`; the client's relay picks them up on its next poll | ✅ DB-only |
| Discard | `UPDATE` the FAILED row to `DISCARDED`, which the head-of-chain check skips (HLD §5.3) | ✅ DB-only |
| Bucket ownership / lag / workers (read) | Query the `tandem_bucket_lease` table + outbox lag per bucket | ✅ DB-only |
| Force-release a bucket | `UPDATE tandem_bucket_lease` to clear the lease → reassigned next cycle | ✅ DB-only |
| **Relay control (pause / resume / status)** | Runtime state of the relay *process* | ⚠️ needs DB mediation (below) |

**The control tables (concrete).** Relay control and observability are mediated through tables the
schema already has — **no `tandem_relay_control` table was added** (decision, §6.1):

- **`tandem_meta`** (`key`, `value`, `updated_at`) — the existing generic key/value table (it already
  carries `bucket_count`, LLD-bucket-count-guard §5) holds the **whole-relay** desired state under a
  `relay_paused` key. Every relay instance re-reads it on its control-refresh tick and honours it;
  `POST /relay/pause|resume` without a bucket selector writes it. This is the only control path that
  works in **both** coordination modes, which is why it lives in a core table rather than a
  LEASE-only one.
- **`tandem_bucket_lease`** (`bucket`, `owner`, `lease_until`, `paused`, `updated_at`) — written by the
  relay as workers claim/renew bucket leases. The admin reads it for `GET /relay/status` (covered vs
  uncovered) and `GET /relay/buckets` (owner + lag per bucket), and writes its **additive `paused`
  column** for a per-bucket pause. `POST /relay/buckets/{bucket}/release` clears a row's lease.
- **`tandem_relay_member`** (`owner`, `lease_until`, `updated_at`) — the presence table the fair-share
  divisor already maintains (LLD-jdbc §3.2), read by `GET /relay/workers`.

**Coordination mode changes what these endpoints can answer (decision, §6.1).**
`tandem_bucket_lease` and `tandem_relay_member` are **`LEASE`-only** — under `SINGLE` the relay owns
every bucket in-process and never reads or writes either table, by design (that is what makes
`SINGLE` the zero-cost default). The admin therefore **must know the mode before it queries**, which
is why the relay records it (below):

| Endpoint | `SINGLE` | `LEASE` |
|---|---|---|
| `pause`/`resume`, **no** bucket selector | ✅ works (via `tandem_meta`) | ✅ works |
| `pause`/`resume`, **naming a bucket** | `409 relay-coordination-unsupported` | ✅ works (`404` outside `[0, B)`) |
| `GET /relay/buckets` | `409` | ✅ works |
| `GET /relay/buckets/{bucket}` | `409` | ✅ works (`404` outside `[0, B)`) |
| `GET /relay/workers` | `409` | ✅ works |
| `POST /relay/buckets/{bucket}/release` | `409` | ✅ works (`404` outside `[0, B)`) |
| `GET /relay/status` | ✅ works — `workers` and `uncoveredBuckets` are `0` by definition, `state` covers `DOWN` too (below) | ✅ works |

**`409`, not an empty list or a `404`**, because the lease tables' *presence* says nothing about
whether the relay maintains them. Under `SINGLE` those tables are either absent (any query is then a
`500`) or present-but-unused, in which case a bucket listing shows every bucket unowned — a healthy
relay rendered as a total coverage stall — and a per-bucket `pause` updates a seeded row and returns
`200` for something the relay will never act on. `409` cannot be mistaken for data.

**The relay records its mode in `tandem_meta` under a `coordination` key**, written once on every
`WorkerPool.start()` — the one entry point every assembly (Spring, plain Java, benchmark) goes
through — because the admin cannot infer it: coordination is the *relay's* configuration and a
standalone admin has its own. Absent key — no relay of this version has started here — is treated
as `SINGLE`, since nothing is known to be maintaining the coordination state. A value this version
has no constant for, written by a newer relay sharing the database (HLD §1.4, [HLD-api-stability.md](HLD-api-stability.md) §7), is read as `UNKNOWN`
and treated like `SINGLE` in the table above, for the same reason: `GET /relay/status` answers with
`0` lease fields, and every per-bucket operation is a `409` whose detail names `UNKNOWN`.

**The same `coordination` row doubles as a heartbeat, so `RelayStatus.state` can say `DOWN`.**
Before this, liveness only existed under `LEASE` (`tandem_relay_member`'s per-instance
heartbeats) — under `SINGLE`, the default mode, `coordination` was written once and never
touched again, so "the relay died an hour ago" and "the relay never died" were indistinguishable
from the data (`docs/open-questions-lld.md` Q30). Every relay instance's `WorkerPool` now
re-touches `coordination.updated_at` on the same cadence it already re-reads pause state
(`reclaimInterval`, via `RelayControlSource.heartbeat()`), under **both** coordination modes —
one shared code path, not "check `tandem_relay_member` under `LEASE`, something else under
`SINGLE`". The relay also publishes its own heartbeat cadence once at startup
(`relay_heartbeat_interval_seconds`), so the admin computes staleness (missing more than **3×**
that interval) without guessing a threshold that might not match the deployment's actual
configuration. It judges that age on the database's clock, the one the heartbeat is stamped with, so a
skew between the admin's host and the database never reads as a missed heartbeat. `state` reports `DOWN` whenever this staleness check fails — taking priority over
`PAUSED`, since "is anything running at all" matters more than the desired-state flag once
nothing is heartbeating.

Everything else stays DB-only and works across multiple relay instances and admin restarts, and
behaves identically embedded or standalone.

### 4.2 What the independence does and does not imply

- **No runtime service dependency** on the client — the admin service never calls the client,
  and the client never calls the admin service.
- **There is a schema-level contract.** The admin service operates on the same
  `outbox` / relay-control tables, so it must be **schema-compatible** with the client's
  Tandem version. This is a shared *DB contract*, not a runtime coupling — treat schema
  changes as a versioned contract between the two.
- **It has direct DB write access** (replay/discard mutate the outbox), so the standalone
  service is a privileged surface: isolate it (internal network) and secure it (§3). Security
  remains the host's responsibility.

---

## 5. Contract testing strategy

Contract testing here is **provider-side conformance to this OpenAPI document — never
consumer-driven.** The OpenAPI is the authoritative, *published* contract (API-first, §1);
Tandem is a library exposing a management API to **unknown/external** consumers (ops teams,
the future Admin Web UI, third-party tooling), not a service in a closed mesh of known
consumers. Consumer-driven contracts (Pact-style) assume you control and co-evolve with the
consumers and let them *shape* the contract — the opposite of a stable published contract.
They are therefore **out of scope by design**.

Tools:

- **swagger-request-validator (Atlassian)** — *primary*. Validates that the real HTTP
  interactions in the Spring MockMvc / REST Assured integration tests conform to
  [admin-api.openapi.yaml](admin-api.openapi.yaml). Each endpoint test doubles as a
  conformance test; the OpenAPI stays the single source of truth. Fits the no-mocks,
  Testcontainers-based approach in [AGENTS.md](../AGENTS.md).
- **oasdiff**: the document's own gate. It validates the document against the OpenAPI
  specification on every build, and compares it with the document of the previous release,
  directly enforcing the "breaking contract change = breaking library change (semver)" rule.
  Its severities enforce additive evolution and stable defaults, including changes upstream
  considers compatible such as removing optional response fields. A new value in a response
  enum remains compatible, since readers are tolerant (§1). A separate comparison protects
  problem slugs and the document's server URLs, including variable defaults and allowed values.
  It runs from a pinned container image and is never shipped. Design and acceptance cases in
  [LLD-api-stability.md](LLD-api-stability.md) §6.

The two are complementary: `swagger-request-validator` checks the implementation against the
current document, inside the hand-written behavior tests (no-mocks style); oasdiff checks the
document itself and how it evolves. A dedicated linter (`redocly lint`) stays *optional*, only
for style/governance rules.

**Not used for validation or compatibility: Specmatic.** It is a contract-testing tool: its
comparison accepts a document without `info` or with an unknown schema `type`, and treats a new
response enum value as breaking, against the tolerant-reader rule above. Generative conformance
testing, the job it is built for, is not wired.

**Explicitly not used:** Pact / Spring Cloud Contract or any other consumer-driven tooling —
architecturally mismatched for a published, provider-authoritative contract. (oasdiff compares
two versions of the provider's own document, so it is consistent with this stance.)

## 6. Decisions

### 6.1 Resolved

- **Pagination — cursor, not page/offset.** The contract keeps `cursor`/`nextCursor`
  (`afterId`-based). The outbox is written continuously by the client and the relay while an
  operator pages through it; `OFFSET N` both degrades linearly with
  `N` on a large table and can skip or duplicate rows as the underlying set shifts between
  page fetches. `WHERE id > :cursor ORDER BY id LIMIT :n` stays O(1) per page regardless of
  depth and is stable under concurrent writes. The tradeoff accepted: no jump-to-arbitrary-page
  and no free "page X of Y" — acceptable, since operators page forward through time/status/
  aggregate, not to a specific page number.
- **Discard semantics — hard skip only, no tombstone.** `POST
  /outbox/messages/{id}/discard` marks the row `DISCARDED` and publishes nothing in its
  place; it does not emit a compensating/tombstone event. A tombstone would need a new
  public, permanently-versioned event type/schema (a new contract surface under the
  additive-compatibility rules, §1) purely to serve an already-rare operator action, and
  every consumer would still need to tolerate it as an unknown type if unhandled — a
  minority-case cost against the common path (Pareto, §1.1). If real operational need for a
  compensating signal emerges later, add it as an explicit opt-in (e.g. an `emitTombstone`
  flag on `DiscardRequest`) rather than changing the default behaviour.
- **Relay pause scope — whole relay and per-bucket, both in scope.** The contract already
  allows both via the optional `bucket` field on `BucketSelector`. Pause is DB-mediated (storage
  and latency below), so its effect lags by one control-refresh tick — an acceptable, documented
  latency for an admin action, not a hard requirement to take effect mid-cycle. Per-bucket pause
  needs `LEASE` coordination. During a bucket pause the owning worker **keeps renewing its lease**
  and simply skips dispatching sends for that bucket; pause is orthogonal to release (the
  existing zombie-recovery endpoint), so a paused bucket is never involuntarily reassigned.
  `BucketStatus` carries a `paused` flag so a deliberately-idle bucket is distinguishable from a
  stalled one — without it, a paused bucket's growing `pendingCount`/`lagAgeSeconds` reads as a
  real problem on `GET /relay/buckets`.
- **Spec ↔ code binding — hand-write and validate in CI, no codegen.** Server-stub
  generation from the OpenAPI document is rejected in favour of hand-written controllers/DTOs
  verified by swagger-request-validator (§5), which catches spec drift at test time regardless
  of how the implementation was authored. Generated code would fight this project's specific
  conventions — the javadoc rules (AGENTS.md), the ban on inline comments, and especially the
  logging rule that every `toString()` reachable from a log statement (`OutboxMessage`,
  `OutboxRecord`, …) must never print `payload`/`headers` values, each backed by a dedicated unit
  test. Getting a generator to honour that would need custom templates that become their own
  artifact to maintain, for a problem (drift) the CI conformance gate already solves. No other
  Tandem module uses codegen; hand-writing keeps `tandem-admin` consistent with the rest of the codebase.
- **Discard on a non-`FAILED` row — `409 message-not-discardable`,** mirroring `replayMessage`'s
  `409 message-not-replayable`. An operator discards only a `FAILED` row (LLD-core §1.2), and an
  attempt from any other state is worth surfacing. Rejected: a silent no-op (hides a state the
  operator would want to see) and forcing the transition regardless (breaks the precondition).
- **Relay control storage — reuse `tandem_meta`, no `tandem_relay_control` table.** `tandem_meta` is
  already a generic `key`/`value` table serving exactly this purpose for `bucket_count`, and is a
  **core** table present in every deployment — which whole-relay pause must be, unlike
  `tandem_bucket_lease`, which only `LEASE` maintains. A dedicated flag table would add a migration
  and a schema surface for no capability the first one lacks (Pareto, §1.1). Per-bucket pause is an
  additive `paused` column on the `tandem_bucket_lease` row it naturally belongs to, rather than a
  second place to look for one bucket's state.
- **Coordination mode limits what relay endpoints can answer.** Under `SINGLE` (the zero-cost
  default) the relay owns all buckets in-process and never touches
  `tandem_bucket_lease`/`tandem_relay_member`, so per-bucket and per-worker endpoints have nothing
  truthful to report and return **`409 relay-coordination-unsupported`** there. Whole-relay
  pause/resume and `GET /relay/status` work in both modes, their state being in `tandem_meta` —
  requiring `LEASE` for pause/resume would deny the incident lever to the most common deployment.
  The relay publishes its mode in `tandem_meta` so the admin can tell the two apart; §4.1 has the
  mechanics and the per-endpoint table. Rejected: probing `information_schema` for the lease tables
  (answers whether they exist, not whether anything maintains them), and making `SINGLE` write them
  purely for observability (a DB dependency on the path whose defining property is not having one).
- **Pause latency — one control-refresh tick (`reclaimInterval`, 5 s by default), not one poll
  cycle.** Per-cycle re-reading is not affordable: `pollInterval` defaults to 100 ms and a busy
  worker loops faster still, so it would put a query on the hot path. The relay refreshes the
  desired state on its existing maintenance cadence into an in-memory flag the workers read for
  free.
- **Discard reason storage — additive `discard_reason` column.** `DiscardRequest.reason` is
  documented as "recorded for audit," so it must actually be persisted somewhere durable to
  keep that promise. Overwriting `last_error` was rejected: it would erase the original
  delivery-failure reason the moment a row is discarded, which is exactly the context an
  operator most wants preserved. A new nullable `discard_reason` column keeps the two
  independent, mirrors the additive-only schema-evolution rule (§1), and is exposed as an
  optional field on `OutboxEntry`/the core read model, visible via `getOutboxMessage`. A replay
  clears it, so it is set on a `DISCARDED` row only.
- **A discarded message can be replayed, only by name.** Its row is whole until the retention deletes
  it, so a discard made by mistake can be undone, under the rules and with the risk of a replay of a
  `DONE` one: it reaches the consumer after later events. The replay of that single message takes it, and
  so does a bulk replay that lists `DISCARDED` among its `statuses`. A bulk replay without statuses takes
  `DONE` and `FAILED` only, and `ReplayService` follows the same rule for Java callers, even when the id
  range holds a single row, so no existing script starts resending discarded events.
- **`last_error` survives a replay.** Every other field a replay resets is needed for delivery:
  `attempts = 0` restores the retry budget (without it a row at `maxAttempts` returns to `FAILED` on
  its first retriable failure), and `next_attempt_at` and the lease columns make the row claimable
  again. `last_error` is required by nothing: no functional path branches on it, the relay writes it
  and only the Admin API reads it, i.e. the operator. Clearing it would delete the answer to "why did
  this fail?" for the very person who just replayed the row to fix it, and for good if the replay
  succeeds. A `PENDING` row carrying a `last_error` is not a new state shape either: it is exactly
  what a retriable failure already produces ([LLD-jdbc.md](LLD-jdbc.md) §3.4).

### 6.2 Replay: the reset and why it is safe

Replay resets DONE or FAILED rows back to PENDING, and DISCARDED ones when they are named (§6.1),
causing the relay to re-process and re-publish them (the per-aggregate `ReplayService`, defined in
`tandem-core`, implemented by `tandem-jdbc`; it wraps the queries below with parameter validation, and
the replay endpoints call it). It is safe because:

1. The event itself is immutable: replay rewrites only *delivery* state (`status`, `attempts`, the
   lease, the retry schedule); `payload`, `headers`, `seq` and the aggregate identity are never
   touched, and a row is deleted only by the retention cleanup (HLD §4.7).
2. The row keeps its bucket, so its aggregate is still handled by one worker at a time and the
   head-of-chain claim preserves order. That claim waits only on *earlier* rows, so a row with a
   later row of its aggregate still `IN_FLIGHT` is not replayed: it would reach the broker after
   that successor. It is skipped and not counted (a single-message replay answers `409
   message-not-replayable`), and can be replayed once the successor has settled. A claim that runs at
   the same time as the replay is kept from taking such a successor (below).
3. Consumers must be idempotent on the event identity `(ce_source, ce_id)`, which a replay keeps
   unchanged: replay is an expected, documented scenario.

```sql
-- Replay a specific aggregate, optional ID range
UPDATE tandem_outbox
   SET status = 0, attempts = 0, replays = replays + 1,
       next_attempt_at = NULL, locked_by = NULL, locked_until = NULL, discard_reason = NULL
 WHERE aggregate_id = ?
   AND id BETWEEN :from_id AND :to_id
   AND status IN (2, 3)    -- DONE or FAILED; 4, DISCARDED, only when the request lists it
   AND NOT EXISTS (SELECT 1 FROM tandem_outbox f   -- no later row of the aggregate in flight
                    WHERE f.aggregate_id = tandem_outbox.aggregate_id
                      AND f.status = 1 AND f.id > tandem_outbox.id);

-- Replay all FAILED rows for an aggregate type
UPDATE tandem_outbox
   SET status = 0, attempts = 0, replays = replays + 1,
       next_attempt_at = NULL, locked_by = NULL, locked_until = NULL, discard_reason = NULL
 WHERE aggregate_type = ?
   AND status = 3
   AND NOT EXISTS (...);   -- the same in-flight guard
```

**A replay and a claim at the same time.** The in-flight guard sees only committed claims, and a claim
sees only committed replays, so the reset alone would let a claim take a successor while the replay
reopens the row before it. The replay closes this for the successors already waiting, on its side and in one
transaction, because it is the rare operation and the claim is the frequent one:

1. **It locks the `PENDING` rows of the aggregates concerned**, in `id` order. A claim that already holds
   one is waited for, a matter of milliseconds; a later claim skips the locked head, and its aggregate with it.
2. **It runs the reset** as a second statement, whose snapshot shows the claims the first one waited for.
3. **It moves the due time of each aggregate's first waiting row to one second later**, unless it is
   already later. A claim that read the outbox before the replay committed can reach that row after it, find
   the lock released and know nothing of the replayed row. PostgreSQL checks its conditions again on a row that
   changed, and the row is not due for a claim that old. The second is the margin for the commit: one that takes
   longer leaves that claim free to take the row.

```sql
SELECT min(held.id) FROM (                     -- 1, the first waiting row of each aggregate
    SELECT w.id, w.aggregate_id FROM tandem_outbox w
     WHERE w.status = 0
       AND w.aggregate_id IN (SELECT aggregate_id FROM tandem_outbox WHERE ...)   -- the rows to replay
     ORDER BY w.id FOR UPDATE) held
 GROUP BY held.aggregate_id;

UPDATE tandem_outbox                           -- 3, the last statement before the commit
   SET next_attempt_at = GREATEST(next_attempt_at, clock_timestamp() + interval '1 second')
 WHERE id = ANY(:first_waiting);
```

- **What it costs.** The waiting events of those aggregates are not claimed while the replay runs, and for up
  to a second after it: unnoticeable for one message or one aggregate, as long as the reset itself for a bulk
  replay of many `DONE` rows. Other aggregates go on.
- **The relay drains more slowly after a bulk replay.** A row moved one second on looks like one put off for a
  stopped destination (LLD-jdbc), so every worker uses the claim that tells the two kinds apart until those rows
  are sent. Measured with one worker, 2,000 aggregates and 30,000 rows to send: 11.8 s instead of about 5 s, in
  the same order. After the replay of one aggregate it lasts about a second.
- **A replay of `FAILED` rows alone does none of this**: no claim goes past a `FAILED` row, so its successors
  cannot be taken while it is reopened.
- **Rows in flight are never locked**, so the relay's acks and retries do not wait for a replay.
- **What it does not cover.** A successor that is inserted, or that returns from `IN_FLIGHT` to `PENDING`, while
  the replay is open: claimed before the replay commits, it is published before the replayed rows or together
  with them. A consumer that keeps the last event it received then ends on an older state. For one message the
  window is milliseconds; for a bulk replay of `DONE` rows it is the whole reset, seconds long, and on
  aggregates that keep receiving events it is likely to happen.

**A bulk replay of `DONE` or `DISCARDED` rows runs with the relay paused.** With no claim running, nothing can
go ahead of the replayed rows, and new events wait behind them:

1. Pause the relay, or the bucket under `LEASE` coordination (§4.1).
2. Wait longer than one control-refresh tick (`reclaimInterval`, 5 s by default): until then a worker may not
   have read the pause, and an outbox with nothing in flight proves nothing.
3. Wait until no row of the aggregates to replay is `IN_FLIGHT`.
4. Replay, then resume.

The pause is one flag without an owner: a second operator's resume ends it for both, and it lasts until somebody
resumes. Splitting a replay by id range is safe only under the pause: otherwise a successor can be published
between two parts of its aggregate. Rejected, since the pause already gives the guarantee:

- **Committing a bulk replay in groups of aggregates**: shortens the window without closing it, and a failure
  halfway leaves a part replayed.
- **Checking for new successors before the commit, and retrying**: misses an insert not committed yet, and may
  never end on a busy aggregate.
- **A lock shared by claims and replays**: a cost on every claim, and the whole relay waits for each replay.
- **Reopening one row per aggregate first, as a barrier**: a crash or a barrier that expires leaves a partial
  replay, out of order.

`last_error` survives the reset (§6.1); `replays` counts operator replays for the lifetime of the
row, as an audit trail on the row itself (§3), and lets the relay's ordering detector tell a replay
from a write-side violation ([HLD-seq.md](HLD-seq.md) §6.2).
