# AGENTS.md

Conventions for anyone (human or AI agent) working in this repository. These are
project-wide and committed on purpose — follow them for every change.

Tandem is a Java library implementing the Transactional Outbox Pattern: reliable,
causally-ordered event delivery from PostgreSQL to Apache Kafka without CDC
infrastructure. See [docs/HLD.md](docs/HLD.md) for the architecture and design
decisions. Its consumer side, Tandem Inbox, lives under `inbox/` as a separate build
(see "The inbox" below); unless a section says otherwise, this file describes the outbox.

## Design philosophy — Pareto's Law

Tandem must be **useful and simple for at least 80% of use cases** — a service on
PostgreSQL + Kafka needing reliable, ordered event delivery. Apply this decision
rule to every change: **if a feature makes the common case harder, slower, or more
confusing in order to serve a minority case, it does not belong in the core path** — make
it opt-in, a separate adapter/optional module, or out of scope. Prefer sensible defaults
over configuration, keep `tandem-core` dependency-free and the common API minimal, and
integrate with specialised tools (Flink, Kafka Streams) for the hard 20% rather than
reinventing them. See [docs/HLD.md](docs/HLD.md) §1.1.

## Architecture — Hexagonal (Ports & Adapters)

When a component has a clear functional core with at least one port and one adapter,
structure it as **Ports & Adapters**: the core holds pure logic and *defines* the ports
(interfaces); technology-specific code is an *adapter* implementing a port. Invariant:
**adapters depend on the core; the core never depends on an adapter** — `tandem-core`
stays dependency-free. The in-memory adapter (`InMemoryOutbox`) is what lets the core be
tested without a database. Do not impose this ceremony where there is no swappable
boundary (Pareto, §1.1). See [docs/HLD.md](docs/HLD.md) §1.2.

## API-first

Any external API Tandem exposes (starting with the Admin API) is built **contract-first**:
the OpenAPI document is the source of truth, authored and reviewed **before** the
implementation. The implementation must conform to the committed contract — generate stubs
from it or validate against it in CI; never back-derive the spec from the code. **Every API
change starts in the spec**: edit and review the OpenAPI, then implement; a breaking
contract change is a breaking library change (semver). The Admin API contract lives at
[docs/admin-api.openapi.yaml](docs/admin-api.openapi.yaml). See [docs/HLD-admin-api.md](docs/HLD-admin-api.md).

**Validate every API contract in CI** so spec problems are caught at build time,
independent of any editor. The Admin API's OpenAPI document goes through `oasdiff validate` on
every build, and `oasdiff breaking` compares it with the previous release under Tandem's own
severity rules (docs/LLD-api-stability.md §6). A comparison between two documents is not a
validation: both can agree and both be invalid. `redocly lint` stays optional for
style/governance rules only.

**Design for backward *and* forward compatibility — for *every* contract, not just the REST
API.** This covers the **DB schema** (`tandem_*` tables) and the **published Kafka messages**
(CloudEvents envelope + headers) as much as the API, because the split topology runs
client/relay/admin at possibly-different versions on the same DB and event stream (HLD §1.4).
Evolve **additively only** (new optional columns/fields/endpoints/extensions; never remove,
rename, retype, make-required, narrow ranges, or change an identifier like an error `type`
slug or an event `type`); breaking changes go to a new major version (`/v2`; DB: versioned
migration). And keep readers **forward-compatible / tolerant**: in SQL select **named columns,
never `SELECT *`** and tolerate extra columns; for Kafka ignore unknown headers/extension
attributes; for REST ignore unknown fields and enum values and keep schemas **open** (no
`additionalProperties: false`). **Over-strict validation breaks readers the moment the
contract grows.**

**Error responses follow RFC 9457** (Problem Details, `application/problem+json`) for any
external API Tandem exposes — `type` / `title` / `status` / `detail` / `instance`, extensions
allowed. Not a bespoke error shape. The `type` is always a canonical
`https://tandem.codingful.com/problems/{slug}` URL (never `about:blank`); the kebab-case
`{slug}` is the stable identifier and must never change once published. **Those URLs are
dereferenceable and must stay that way**: each one resolves to a page under [`site/problems/`](site/),
published to `tandem.codingful.com`. Adding a problem type to the contract therefore means adding
its page in the same change — a `type` URL that 404s is a broken contract, not a missing nicety.

**Contract testing is provider-side spec conformance, never consumer-driven.** Tandem
publishes its API contract (OpenAPI) to unknown/external consumers, so the provider stays
authoritative — verify the implementation against the spec (swagger-request-validator in the
integration tests), and the spec against its previous release (oasdiff, above). Do **not**
introduce Pact / Spring Cloud Contract or any consumer-driven contract tooling. See
[docs/HLD-admin-api.md](docs/HLD-admin-api.md) §5.

## Minimal client footprint

The part of Tandem the **client app imports** — the write-side (the outbox INSERT) — must
carry the **minimum external dependencies, ideally none**. `tandem-core` stays
zero-dependency; the write-side must not pull in the Kafka client, the CloudEvents SDK,
tracing libraries, a mandatory JSON binding, or Spring (unless the user opts into a Spring
tier). Anything needing an external dependency belongs on the relay/optional side, never on
the client path. Where the write-side needs a library, prefer the client's existing one
(`provided`/optional) or a pluggable SPI with no forced default. See [docs/HLD.md](docs/HLD.md) §1.3.

When you change a **redistributed compile/runtime dependency** — add or remove an `api`/
`implementation` dependency, or bump the version of one, in any published module (`tandem-core`,
`tandem-jdbc`, `tandem-kafka`) — update [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) in the same
change: keep its per-module table, dependency list (name, version, license), and license-text
sections in sync. Test-only and benchmark-only dependencies are excluded and need no update.

`tandem-relay` is the exception, because its jar and its container image **bundle** their whole runtime
classpath: its list in THIRD-PARTY-NOTICES.md is **generated** from the pinned jar's `BOOT-INF/lib`, never
edited by hand (LLD-relay §10). After any change that reaches that jar (a dependency of the module, the
`tandemPin`, the application's Spring Boot version), run `./gradlew :tandem-relay:updateThirdPartyNotices`
and commit the result: `checkThirdPartyNotices`, part of `check`, fails until you do. A license the image
has not carried before fails the generator until it is mapped to its SPDX id in
`apps/tandem-relay/build.gradle.kts` and its text section is added to THIRD-PARTY-NOTICES.md.

## Logging

**Logging API is per-module, tied to the minimal-client-footprint boundary (§1.3), not a
blanket "use SLF4J" rule.** `tandem-core` and `tandem-jdbc` carry the client write-side in the
same jar as the relay engine, so both must log via the JDK's dependency-free
**`java.lang.System.Logger`** — never add SLF4J/Log4j2 there, it would land on the client's
classpath. `tandem-kafka` is relay-only and already pulls `slf4j-api` transitively via
`kafka-clients`, so it logs via **SLF4J** at no extra footprint cost. `tandem-sample` and
`tandem-benchmark` are leaf apps, not libraries — they may take a concrete logging backend, and
both use `slf4j-simple` (zero-config; their real output is `System.out` report text, so a
configurable backend would be weight for nothing). `tandem-relay` is a leaf app too, and the one whose
output *is* its log: it logs via SLF4J on the Logback that Spring Boot's starter brings, which an
operator configures the usual Spring way. The library **ships no logging configuration** (no `logback.xml`/`log4j2.xml`) —
routing logs is the consuming application's job, same reasoning as every other unopinionated
default (§1.1). See [docs/HLD-logging.md](docs/HLD-logging.md).

1. **Always pass the `Throwable` to the logger**, never just `exception.getMessage()`
   concatenated into the string — that silently discards the stack trace and is the single
   most common way to make an `ERROR` log undebuggable.
2. **Every `ERROR`/`WARN` includes the identifiers needed to find the affected record**
   without re-running the failing operation: bucket id, worker index, aggregate id, Kafka
   topic/partition, outbox row id. A bare message with no id is close to useless once more
   than one relay instance or worker is running.
3. **Fixed message text, then a flat `name:value` tail — never interleave data mid-sentence.**
   `"Relay worker died; restarting workerIndex:3"`, not `"Relay worker 3 died; restarting"`.
   The message stays a constant string (greppable, aggregatable across occurrences); every
   variable goes after it as `name:value` pairs separated by `, `, always in the same order.
   Applies equally to SLF4J `{}` placeholders and `System.Logger` string concatenation — only
   *how* the value is inserted differs, never *where*. No brackets, no `=`, just `name:value`.
4. **Level by frequency, not by importance**: once per relay lifecycle or coordination event →
   `INFO`; once per poll/claim/dispatch cycle → `DEBUG`; once per row → `TRACE` (never `DEBUG`
   — a busy outbox would flood it). `FATAL` is not used — an unrecoverable failure is an
   `ERROR` plus the exception that stops the process.
5. **Never log payload/event bodies, credentials, tokens, JDBC URLs with embedded passwords,
   or bound SQL parameter values.** Structural identifiers, counts, timings, and the opaque
   `correlation-id`/`trace_id` values are safe to log; the business data they point to is not.
   **This applies to `toString()` too** — every `tandem-core` type reachable from a log
   statement (`OutboxRecord`, `OutboxMessage`, …) must keep the same rule: never print
   `payload`/`headers` values (print `payloadBytes=<length>`/`headerNames=<keySet()>` instead),
   only the structural identifiers. **Every such `toString()` gets a unit test** that builds
   the type with a fake-sensitive payload/header/error value and asserts the rendered string
   `doesNotContain(...)` it — a plain "does it compile" check is not enough, the whole point is
   to catch a future field addition that accidentally starts printing something it shouldn't
   (see `OutboxMessageTest`/`OutboxRecordTest` for the pattern).
6. **CLI/report output is not logging.** `tandem-benchmark`'s scenario results and
   `tandem-sample`'s walkthrough narration are the tool's product, meant to be read or piped —
   keep them as `System.out`. Reserve the logger for genuine diagnostics an operator would
   filter by level.
7. **Every log message starts with a capital letter** — a style rule, applied regardless of
   level or logging API (`System.Logger` or SLF4J).

## Javadoc

Applies to every published module (`tandem-core`, `tandem-jdbc`, `tandem-kafka`,
`tandem-test`, `tandem-spring-producer`, `tandem-spring-relay`, `tandem-micrometer`,
`tandem-admin`, …) — their javadoc jar is generated automatically by the
`com.vanniktech.maven.publish` plugin and is the first thing an external consumer sees
in their IDE. Package-private classes (e.g. `RelayWorker`, `MiniJson`,
`OutboxRowMapper`, `CloudEventEncoder`) are out of scope — they never reach the
published javadoc. So are the public types of an `internal` package (e.g.
`com.codingful.tandem.admin.internal`): they reach it, but carry no promise, and the
package's `package-info` says so once (HLD-api-stability §3).

1. **Every public class/interface gets a javadoc comment** — what it is and, where
   relevant, a pointer to the HLD/LLD section it implements (e.g.
   `(LLD-jdbc §3.3–§3.7)`).
2. **No javadoc on self-explanatory members.** Skip getters/setters/`toString`/
   `equals`/`hashCode` whose name already says everything, and any default-interface
   method whose behaviour is obvious from its name. Same rule as inline code comments:
   document the *why*, not the *what* — never restate the method name in prose.
3. **Public constructors are always documented**: what each parameter represents, and
   `@throws IllegalArgumentException`/`@throws NullPointerException` for any validated
   constraint (e.g. `bucketCount` must be positive). A constructor is the contract a
   consumer hits first — it never gets a free pass.
4. **Builder/fluent setters get one line only when the default or a constraint isn't
   obvious from the name** (e.g. `RelayConfig.Builder.rowLease` must be `>
   deliveryTimeoutMs`, with the default value stated). A setter whose name is fully
   self-describing (`aggregateType(String)`) stays undocumented — ten near-identical
   one-liners are noise, not signal.
5. **Public interface (port) methods always get `@param`/`@return`/`@throws`** —
   ports are the hexagonal architecture's contract surface, so their methods must be
   fully specified even when the interface-level javadoc already explains the port's
   purpose.
6. **Don't chase doclint to zero.** The Java 17 javadoc linter flags any method with a
   partial doc comment (missing `@return` on a fluent setter, for instance) as a
   warning. That's expected here — rules 2 and 4 deliberately favor terse, accurate
   javadoc over exhaustively tagged boilerplate. Do not add `@return this` or similar
   filler just to silence the linter.
7. **Every public interface states its kind, and every public enum asks for a `default`
   branch** (HLD-api-stability §4.1, §4.2): an **SPI** (the application implements it, so
   a new method is always `default`) or **provided** (Tandem implements it, so a minor
   may add abstract methods). Copy the closing paragraph of an existing one
   (`TopicRouter`, `OutboxStore`, `OutboxStatus`), and add the type to the table of
   HLD-api-stability §4.1 or the enum list of §4.2.

## Testing

**Framework:** JUnit 6 + AssertJ. Run with `./gradlew test` (coverage report at
`build/reports/jacoco/test/jacocoTestReport.xml`).

1. **BDD method names**, literal form `GIVEN_..._WHEN_..._THEN_...` — the markers
   `GIVEN`/`WHEN`/`THEN` in uppercase, the descriptive parts in snake_case, e.g.
   `GIVEN_a_pending_message_WHEN_relay_publishes_THEN_status_is_done`.
   Long, non-idiomatic-for-Java names are fine; readability of the scenario wins.
   **Describe the scenario in the use case's business terms, never with Java method
   or class names.** A test name states the *behaviour* (`WHEN_the_relay_claims_work`,
   `WHEN_a_lease_expires`), not the API call that happens to implement it today
   (`WHEN_claimBatch_called`, `WHEN_reclaimExpiredLeases_called`). Names that embed a
   method or type are fragile: renaming the method or refactoring the seam forces a
   rename of every test that still passes, and the name no longer tells the reader
   *why* the behaviour matters. If you cannot phrase the scenario without naming a Java
   symbol, the test is probably pinned to the implementation rather than the behaviour.

2. **Classical / Detroit school — no mocks of any kind.** Use real domain objects
   and real collaborators:
   - **Unit tests:** use `InMemoryOutbox` from `tandem-test` as the real outbox
     collaborator — no database required.
   - **Integration tests:** use `TandemTestContainer` from `tandem-test`, which
     wires up a real PostgreSQL and a real Kafka broker via Testcontainers.
   - **The schema compatibility test** (`schemaCompatTest`, `tandem-jdbc`) is the one test that uses
     neither: it compiles against the previous release from Maven Central, so no project of the build,
     `tandem-test` included, may reach its classpath, and it starts its `PostgreSQLContainer` itself
     (LLD-api-stability §5.2).
   Refactoring the production code under test to make it testable without mocks is
   explicitly allowed — extract a pure function, change visibility, split a class,
   introduce a seam. Prefer a behaviour-preserving refactor over reaching for a mock.

3. **Test behaviours, not coverage.** Aim for assertions that would fail under
   mutation: cover empty *and* populated inputs, single *and* multiple items,
   ordering, per-aggregate isolation, and failure/retry paths. 100% line coverage
   is not the goal — pinned behaviour is. If a surviving mutant has no possible
   killing input, that signals redundant/dead code to remove, not a test to add.
   **A useless test is a wrong test — don't write it, and delete it if it exists.**
   Useless means it tests the obvious, merely restates the implementation
   (tautology), or exists only to push the coverage number up.

4. **Avoid fragile hardcoded strings**, in three tiers:
   - **Format field names** (JSON/Kafka header names) → use typed constants or
     deserialize into typed records so each name is declared once.
   - **Pass-through values** where the output must equal an input → assert against
     the input object, never repeat the literal.
   - **Test-data strings reused as both input and lookup key** → extract a named
     constant so input and assertion cannot drift.
   Keep a literal only for a genuine *transform output* (e.g. topic routing:
   `router.topicFor(record(aggregateType="OrderLine")) == "order-line-topic"`) —
   deriving it via production code would be tautological.
   **One exception: reference files** (`src/test/resources/reference/`, LLD-api-stability §8). They pin a
   contract on the wire, so they write header and other wire names as literals and their test compares
   against the file, never against the constants: built from the constants, the file could not notice a
   constant whose value changed. Regenerate one with `./gradlew test -PupdateReferenceFiles` and review its
   diff; a line changed or removed is a breaking change, except a default that only tunes performance or that
   broke a documented guarantee (HLD-api-stability §2).

### Integration tests and Docker

Integration tests in `tandem-test` require Docker (Testcontainers). They run
automatically in CI (GitHub Actions ubuntu-latest has Docker available). Locally,
Docker Desktop or Colima must be running. Integration tests are tagged
`@Tag("integration")` and run as part of `./gradlew check`; skip them with
`./gradlew test -x integrationTest` if Docker is unavailable. `check` needs Docker for two more things:
the OpenAPI gate (`checkOpenApi`, `checkOpenApiCases`), which runs oasdiff from a pinned image, and the
schema compatibility test once a baseline is set (LLD-api-stability §5.2, §6).

**At most three Docker-bound test tasks run at a time**, whatever the build's parallelism: the root build
makes them share a build service (`dockerSlots`), because one broker per module starting together is more
than a developer machine's Docker reliably starts. The tasks are matched **by name**
(`dockerBoundTestTasks` in the root `build.gradle.kts`), so a Docker-bound test task under a new name
must be added to that set. Nothing fails if it is not: it just starts its containers outside the limit.

**In CI, Docker Hub images come through `mirror.gcr.io`.** Anonymous pulls from Docker Hub on a hosted
runner fail with 429/504 often enough to break a green build, so the local action
`.github/actions/docker-hub-mirror` points the runner's Docker daemon at Google's public cache, falling back
to Docker Hub for an image the cache does not hold. A workflow job that starts containers (Testcontainers,
`docker compose`, `docker build`) runs that action before its first such step. Nothing fails if it does not:
the job pulls from Docker Hub again, and fails whenever Docker Hub does.

### Spring modules — the dual-generation gate

`tandem-spring-producer` and `tandem-spring-relay` ship **one artifact serving both Spring Boot 3.x and
4.x**, compiled against the 3.x baseline with Spring `compileOnly`. Each therefore has a **`bootFourTest`**
task that re-runs its unit tests with Spring swapped to the latest 4.x on the runtime classpath
(LLD-spring-config §1.2). It is wired into `check`, so CI covers it — but **`./gradlew test` does not run
it**. When you touch a Spring module, the pre-commit gate is **`./gradlew check`** (or at minimum
`./gradlew :<module>:bootFourTest` alongside `test`); a green `test` alone can hide a 4.x regression until
CI. Two rules keep one jar valid on both lines, and neither fails loudly if broken — see LLD-spring-config
§1.1: order autoconfigurations by **name** (`afterName`), never by class literal, and put class conditions
on **`@Bean` methods**, never on a nested `@Configuration`, naming the optional type there **as a string**
(`@ConditionalOnClass(name = …)`, `@ConditionalOnBean(type = …)`): a class literal works, and makes every
application without that library log a `WARN` at each start.

**`tandem-spring-modulith` is the exception: Boot 4 only**, because Spring Modulith 2.1 is
(HLD-spring-modulith §9). It compiles against the lowest supported Modulith line and the Boot line that one
requires, so it has no `bootFourTest`; its **`modulithLatestTest`** re-runs the unit tests against the latest
Modulith and its Boot line, and is wired into `check` the same way. When you bump either Modulith version in
`gradle/libs.versions.toml`, move the Boot version paired with it.

**An autoconfiguration conditional on a bean orders itself after whoever contributes that bean.** A bean
condition (`@ConditionalOnBean`, `@ConditionalOnSingleCandidate`, and `@ConditionalOnMissingBean` against
another autoconfiguration's bean) is evaluated when the class carrying it is processed, and unordered
autoconfigurations sort by class name, which puts `com.codingful…` ahead of everything in
`org.springframework…`. Left unordered, the condition sees nothing and the bean is silently absent. Each
class declares this for itself: being `before` another Tandem autoconfiguration does not inherit that
class's `afterName` entries. **The test that guards it must take the bean from Spring Boot's real
autoconfiguration** (`DataSourceAutoConfiguration`, the metrics autoconfigurations, …), resolved by name
so it runs on all three lines. A bean handed to the context runner with `withBean` exists before any
autoconfiguration is processed, so such a test passes whatever the ordering is. See LLD-spring-config §4.4.

**A module that renders JSON has a second axis, and it is not the Boot line.** Since Boot **4.0.0** a
stock `spring-boot-starter-web` brings **Jackson 3** (`tools.jackson`) and no Jackson 2 databind; a Boot 4
application may also opt back into Jackson 2 (`spring-boot-jackson2`), so which binding is present is a
property of the host's classpath, not of its Boot version. The rule: such a module may name Jackson's
**annotations** (`com.fasterxml.jackson.annotation.*`, shared by both generations) and **neither
generation's databind** — render raw JSON text through `@JsonRawValue` rather than a parsed tree, and pin
timestamps with `@JsonFormat` rather than a mapper you configure. `tandem-admin` enforces this with two
gates you must keep passing: `JacksonFootprintTest` (reads the compiled classes, fails on any databind
reference — the original defect lived in a `@Bean` *signature*, where a source read does not see it) and
the **`jacksonThreeTest` source set**, run on both 4.x lines with Jackson 2 excluded. Note that
`bootFourTest` deliberately keeps Jackson 2 on its classpath — it covers the opt-in cell, not a stock Boot
4 application. Full detail and the measurements: LLD-spring-config §1.3. **The exception is a module
whose job is to call the application's mapper**: `tandem-spring-producer`'s default `PayloadSerializer`
names both generations' databind, each in a class of its own loaded only once that generation is present,
never in a bean signature, and has gates of the same shape (`jacksonThreeTest` on the stock classpath,
`jacksonBothTest` with both generations; LLD-spring-producer §2.1).

## Adding a module — the registration checklist

A module is not wired in by existing there: several **explicit lists** must name it, and each omission
fails *silently* (nothing breaks the build; the module is simply absent from a report, a BOM, or a
release). When you add a module, walk the whole list in the same change:

| Register it in | Why, and what breaks if you forget |
|---|---|
| `settings.gradle.kts`, under its role's directory in `modulesByDirectory` (`libs/` published, `apps/` deployable, `examples/` sample, `tools/` build tooling); `sdks/` (write-side SDKs, one directory per language) is outside the Gradle build | Gradle ignores the directory entirely otherwise. The module's directory is `<role>/<module>`, and its project path stays flat (`:<module>`). |
| `libs/tandem-bom/build.gradle.kts` | **Published modules on the library's own version only.** The BOM's job is to let a consumer declare any Tandem module without a version; a module missing there cannot be used that way. An **independently versioned** module (see below) is deliberately excluded, and the omission is recorded as a comment there so nobody "fixes" it. |
| `tandem-coverage`'s `coveredProjects` | **Published, tested modules only.** Only the aggregated report attributes cross-module hits to the owning class, and it is the single report CI uploads to Codecov — a module missing there never reaches Codecov at all. |
| `unpublishedModules` in the root `build.gradle.kts` | **Only for modules that must NOT be published** (sample/benchmark/coverage). It also opts them out of the shared java-library/publishing convention, so they configure their own toolchain and tasks. |
| `dependency-graph-exclude-projects` in `.github/workflows/ci.yml` | **Only for modules whose dependencies reach nobody** (samples, benchmark, coverage). The dependency graph CI submits is scoped to the redistributed runtime footprint (LLD-base §1); an unpublished module missing from that regex puts its demo/benchmark dependencies back into the repository's Dependabot alerts. `tandem-relay` is unpublished and stays **out** of the regex on purpose: its runtime classpath ships to operators inside the container image, so its alerts are real (LLD-relay §10). |
| `README.md` API reference table (**published modules only** — each row links that module's javadoc on javadoc.io, which exists only for a published artifact) · `.github/CONTRIBUTING.md` project layout · `docs/LLD-base.md` (artifactId + package) | Three separate documented module lists — all three go stale independently, and a contributor reading one will not know the module exists. |
| `springMetadataModules` in the root `build.gradle.kts` | **Spring modules that ship configuration metadata only.** It gives the module `checkSpringMetadata` and a non-incremental `compileJava` (LLD-api-stability §7); a module missing there has no gate on its property keys. Such a module also needs an effective-defaults reference test (§8.3), which nothing registers for it. |
| `THIRD-PARTY-NOTICES.md` per-module table | **Every module whose artifact reaches someone**: the published modules, and a deployable that bundles its dependencies (today `tandem-relay`, whose image and jar redistribute the whole runtime; its section is generated from the jar, see Minimal client footprint). It documents what a consumer or an operator actually receives; a module absent from it makes the redistributed footprint unverifiable (state "none beyond …" when it adds no third-party dependency). |

**Independently versioned modules** are of four kinds today: a Maven artifact (`tandem-rabbitmq`), a Go
binary (`tandem-cli`), a container image with its jar (`tandem-relay`) and a Go module (`sdks/go`). Not
every one is a library on Maven Central, so the rules below are for the **published** kind; `tandem-relay` is an unpublished
application (in `unpublishedModules`, out of the BOM, out of coverage aggregation, released by its own
workflow, LLD-relay §10), and `tandem-cli` and `sdks/go` are outside the Gradle build altogether. The
published ones follow the same checklist with three changes, because their version is not the library's: they stay **out of `tandem-bom`**,
they stay **in `coveredProjects`** (they are built and tested in this repository like any other module), and
every place that documents them states their version explicitly instead of implying the BOM covers it. Such a
module also goes in `independentlyVersionedModules` in the root `build.gradle.kts`, which keeps it out of the
library's compatibility gates (LLD-api-stability §1). Until such a module's own release workflow exists it also
belongs in `notYetPublishedModules` in the root `build.gradle.kts`, which removes its publishing tasks so a
library `v*` tag cannot publish it by accident,
and it stays out of the README's API reference table, whose rows link a javadoc.io page that exists only for
a published artifact. The change that adds that workflow takes it out of the set, excludes it from
`release.yml` (`-x :<module>:publishToMavenCentral`), and gives it a version variable of its own with a guard
that refuses to publish while it is unset (see `libs/tandem-rabbitmq/build.gradle.kts`).

**The compatibility gates need no list.** A published library module gets `checkJavaApi` and
`checkInterfaceKinds` from the root convention, and its baseline gates skip it as new until the baseline
release contains it (LLD-api-stability §2.4). A new task type that compares with the baseline implements
`BaselineGate`, whose registration adds it to `check` and `checkCompatibility` (§9.1).

Unpublished leaf apps (`tandem-sample*`, `tandem-benchmark`) stay out of the BOM and out of coverage
aggregation on purpose: no meaningful coverage, and no `integrationTest` phase for the aggregated report
to depend on.

## The inbox (`inbox/`)

Tandem Inbox, the consumer side, lives under `inbox/` as a **complete Gradle build of its own** (settings,
wrapper, `buildSrc`, catalog, docs, guide): run `./gradlew` from `inbox/`, and read `inbox/AGENTS.md` before
changing anything there. Everything in this file applies to it too, except where `inbox/AGENTS.md` is more
specific. See docs/HLD-monorepo.md.

- **The only contract between the two sides is the published message.** The inbox depends on the outbox
  **as released** on Maven Central (the `tandem` version of its catalog), never on the working tree; the
  `inbox-early-warning.yml` workflow tries the working tree on every change of the outbox, as a warning only.
- **Never change both sides of the message in one commit that assumes they deploy together**: producers and
  consumers upgrade at different times.
- **Separate releases**: `inbox-v*` (libraries, `tandem-inbox-bom`, the admin server image) and
  `inbox-cli-v*`, each with its own workflow and checklist (`inbox/docs/release-checklist.md`). No library
  `v*` tag publishes anything of the inbox, and an inbox release never takes the "Latest" badge.
- **None of the registration lists above applies to an inbox module**: the inbox has its own
  `settings.gradle.kts`, BOM and gates.
- Design documents stay in `inbox/docs/`; ten of their names exist in `docs/` too, so a citation across the
  two sides names the side ("inbox LLD-cli §9").

## Commit messages

- **The subject follows Conventional Commits, with a mandatory scope:**
  `<type>(<scope>): <description>`, e.g. `fix(jdbc): run the relay's cleanup on a thread of its own`.
  - **type**, one of a closed set: `feat` (new capability), `fix` (behaviour that broke a promise),
    `docs`, `test`, `refactor`, `perf`, `build` (Gradle, dependencies, release/baseline mechanics),
    `ci` (workflows and actions). No `chore`, no others.
  - **scope** is the component the change is about: the module name without `tandem-` (`core`, `jdbc`,
    `kafka`, `cloudevents`, `admin`, `micrometer`, `tracing-otel`, `rabbitmq`, `spring-producer`,
    `spring-relay`, `spring-modulith`, `test`, `bom`, `cli`, `relay`, `sample`, `sample-spring`, `sample-jpa`, `sample-modulith`, `benchmark`, `coverage`), `sdk-go` for `sdks/go/`, or,
    for what lives outside a module, one of `schema`, `site`, `guide`, `deps`, `repo` (README, AGENTS,
    CONTRIBUTING, licensing and other repository-wide files). `relay` is the `apps/tandem-relay` image;
    the relay engine is `jdbc`. A change spanning modules takes the scope of the one that carries it; a
    design doc takes the scope of the component it describes (`docs(jdbc): …` for LLD-jdbc). The inbox
    (`inbox/`) takes `inbox` for the whole and its module names without `tandem-` (`inbox-core`,
    `inbox-jdbc`, `inbox-cli`, …), so `git log --grep '^[a-z]*(inbox'` finds every commit of that side.
  - **description**: imperative, no trailing period, the resulting behaviour (the rules below), and the
    whole subject **at most 100 characters**. **Case follows commitlint's `config-conventional`**:
    `type-case` and `scope-case` lower-case; `subject-case` never sentence-case, start-case, pascal-case
    or upper-case, so the description starts with a lowercase letter while proper nouns inside it keep
    their own case (`fix(admin): answer a body not sent as JSON with 400`).
  - **breaking change**: `!` before the colon (`feat(jdbc)!: …`). It is what the tag's **Breaking**
    section is built from (Releases), so it is never omitted when a published contract breaks.
  - Why: the independent release schemes (library, `cli-v*`, `rabbitmq-v*`, `relay-v*`, `sdks/go/v*`) collect their
    notes from the log, and the scope is how a component's commits are found
    (`git log --grep '^[a-z]*(cli)'`).
  - **Enforced in CI** by `.github/workflows/commitlint.yml` against `commitlint.config.mjs`, which holds
    the type and scope lists: a new module or area scope goes there in the same change as this list. A
    pull request is checked on its title (the squash-merge subject) and, when it has one commit, on that
    commit; a push to `main` on every commit it brings. Check locally before pushing with the command in
    the config file's header.
- **Describe what changed and why — nothing else.** Three kinds of content stay
  out, and all three are easy to write without noticing:
  - **Implementation detail** — *how* it was done. The diff already says that.
  - **Chronicle** — bugs hit, dead ends tried, debugging steps, what an earlier
    version of the code or doc used to say, which earlier decision this revises.
    That belongs in `docs/IMPLEMENTATION-PLAN-*.md` or a PR
    description.
  - **Commentary** — judging the previous state ("this was wrong", "the earlier
    assessment overreached"), or narrating the reasoning that produced the
    change. State the resulting design as if it had always been so.
- **Write the end result, not the journey, and write it compactly.** A subject
  line, and a body of a few lines at most — often none. The body reports the
  change; it does not justify it, re-state context, or show how the conclusion
  was reached.
- Do **not** add a `Co-Authored-By` trailer.
- **Before every commit, run the full test suite and make sure it is green**
  (`./gradlew test`, or `./gradlew check` to include the coverage gate). Never
  commit with failing or unrun tests.
- **Before every commit, evaluate the coverage of the new or changed code** (JaCoCo —
  e.g. `./gradlew :<module>:jacocoMergedReport`) and read *which* lines and branches
  are uncovered, not just the percentage. Separate **genuine gaps** — untested real
  behaviours: failure/exception paths, reachable edge cases, a branch that has a
  killing input — from **acceptable ones**: defensive guards on framework or
  impossible inputs, and branches no input can kill (per Testing §3, those signal
  code to leave or remove, never a filler test). **Close the trivial genuine gaps
  yourself in the same commit; for the non-trivial ones, surface them to the user
  and ask whether to close them before moving on.** The point is pinned behaviour,
  not a coverage number.
- **Before every commit, check that the docs (`docs/`, `README.md`, `AGENTS.md`,
  …) are consistent with what is being committed** — update them in the same change
  if the code, conventions, structure, or commands they describe have moved. Treat
  stale docs as part of the diff, not a follow-up.

## Releases

### Release lines

The model, its reasons and the steps after a library minor are in
[docs/HLD-release-lines.md](docs/HLD-release-lines.md). What every change must respect:

- **`main` is the development line of every component**, always green, and holds code not released yet.
  Minors are tagged on it; a released line is patched on its maintenance branch (`1.0.x`).
- **A fix lands on `main` first**, then goes to the maintenance branch with `git cherry-pick -x`. A patch
  never changes the schema.
- **Mark what the next minor adds**: **Since 1.1** in the guide and the READMEs, `@since 1.1` in the
  Javadoc of a new public type or member. A changed default states the new value and since when.
- **The site describes the last released minor**, although it is deployed from `main`: content about the
  next one, including the images it copies from `docs/`, waits in a pull request until that minor is on
  Maven Central. Problem-type pages and the `sdks/` pages `go get` reads are the exception
  (HLD-release-lines §6).
- **The guide of a maintenance branch is frozen**, except for corrections and for what a component
  release changes for its users while that line is the latest.

### Library releases

Tags follow `v<semver>` and pushing one publishes all library modules to Maven Central
(every published module except the independently versioned `tandem-rabbitmq`, below).
Before creating a release tag:

1. **Check for breaking changes** since the previous release: the compatibility gates do it
   (LLD-api-stability). `./gradlew check` green, with `tandemBaseline` in `gradle.properties` set to
   the previous release, means every break they see is declared. The breaks of the release are:
   - the entries of `gradle/accepted-breaks.txt`;
   - every line changed or removed in a reference file since the baseline tag
     (`git diff v<baseline> -- '*/src/test/resources/reference/*'`), except a default HLD-api-stability §2
     lets a minor version change: that one goes under **New**, with the old value, the new one and how to
     keep the old;
   - every case changed or removed in a write-side vector file since the baseline tag
     (`git diff v<baseline> -- schema/write-side/`), as LLD-write-side-vectors §7 reads it;
   - every released interface whose `<b>SPI:</b>` paragraph was removed since then
     (`git diff v<baseline> -- '*.java' | grep '^-.*<b>SPI:</b>'`);
   - any change to the names review guards (HLD-api-stability §2), such as the
     `Automatic-Module-Name`.
2. If there are breaking changes, **verify the requested version is bumped per
   semantic versioning** (a breaking change requires a major bump; in `0.x`, a
   minor bump conventionally signals it).
3. If the requested version does **not** match what semver requires, do not tag
   silently — ask the user to choose between:
   1. proceed with the version as given,
   2. use the semver-correct version you propose, or
   3. cancel.

The annotated tag's message body becomes the GitHub release notes (the workflow
reads `%(contents:body)`), so write the notes once, in the tag — never by hand on
the release page afterwards. The tag must therefore be **annotated**, never
lightweight. Structure the message:

- **First line** — `tandem v<x.y.z> — <short summary>`. This is the release title;
  everything below it is the body.
- Then only the sections that apply, in this order, each a heading followed by
  `-` bullets: **New**, **Fixes**, **Breaking**, **Known limitations**. Drop a
  section that has nothing in it (an early tag can be title-only).
- **Breaking** is the one never to omit when it applies — name the changed public
  API and what a caller must do. For this library that means the published ports
  and types, the `tandem_*` schema, and the CloudEvents envelope alike (§1.4
  compatibility applies to every contract, not just the API).

Keep the notes short and factual: what changed and why, not how (same rule as
commit messages). Wrap at ~80 columns. Any link must be an **absolute URL** —
release notes render outside the repository, so a relative path does not resolve.
Do not create or push a tag without the user asking in that turn; pushing one
publishes the release and stages the Maven Central deployment.

**A major version goes through release candidates** (`v1.0.0-rc.1`, `-rc.2`, …). During the RC
window the library takes only fixes and the contract changes its reviewers ask for; each contract
change (anything a compatibility gate or a reference file sees, or a name the review guards) ships
as a new `rc.N+1`. The final release is tagged on the last RC's commit, and no earlier than **3
weeks after `rc.1` and 2 weeks after the last RC that changed a contract**: a change to a contract
deserves a review period of its own, while an RC carrying fixes only restarts nothing.

**After a library release reaches Maven Central, move the compatibility baseline.** One commit sets
`tandemBaseline` in `gradle.properties` to the new release and empties `gradle/accepted-breaks.txt`,
setting its `baseline` line to the same value: declarations are bound to the baseline they were written
against (LLD-api-stability §2.1, §3).

**After a release reaches Maven Central, run `tools/javadoc-io-sync.sh`** (library or
`tandem-rabbitmq` release alike). javadoc.io no longer picks up new releases by itself: its
`latest` link, version dropdown and badge only move to a version that was synced and uploaded
from its versions page, and the README's API reference links `latest`. The script does that
for the latest release of every published module and waits until the docs are served; it is
idempotent, and `DRY_RUN=1` only reports the status. It skips a release candidate, so `latest`
stays on the last final release; `INCLUDE_PRERELEASE=1` syncs one for its reviewers. For the
same reason a library tag with a suffix (`v1.0.0-rc.1`) becomes a GitHub pre-release, never
"Latest".

**After a library release reaches Maven Central, consider the relay image too.** The image contains one
library release, resolved from Maven Central, so it can only follow a release, never accompany one: move
`tandemPin` in `apps/tandem-relay/build.gradle.kts`, regenerate its notices, and tag a `relay-v*` release
(below). Skipping it breaks nothing; the image stays on the previous library release.

### `tandem-cli` releases — a separate scheme, not a variant of the above

`tandem-cli` (Go, `apps/tandem-cli/`) is versioned and released **independently of the
library**: tags follow `cli-v<semver>` (e.g. `cli-v0.1.0`), never `v<semver>` — pushing
one runs `.github/workflows/cli-release.yml` (`goreleaser`, cross-compiled binaries
attached to a GitHub Release), not the Maven Central workflow above. `cli-v*` does not
match the library workflow's `v*` trigger and `v*` does not match `cli-v*`, so the two
release paths never fire on each other's tags — no coordination needed between them.

**Why separate:** the CLI's compatibility contract is the Admin API's major version
(`/v1`), not the library's version — a library release that leaves the OpenAPI contract
untouched cannot break the CLI, and the CLI can gain flags or fix bugs with zero library
change. A shared version number would assert a coupling that does not exist
(LLD-cli.md §9.1).

Same annotated-tag-as-release-notes convention applies (first line = title, body =
notes), and the same "ask before tagging" rule. Before tagging a `cli-v*` release, the
breaking-change check is scoped to the CLI's own contract (LLD-cli.md §9.1): command/
subcommand/flag names and semantics, and exit codes — **not** `--output json` payloads
or `human`-mode rendering, which are explicitly outside the CLI's own semver promise.

### `tandem-rabbitmq` releases — the third scheme

`tandem-rabbitmq` is a Java module published to Maven Central like the library, but
versioned independently of it (LLD-rabbitmq §9): tags follow `rabbitmq-v<semver>`
(e.g. `rabbitmq-v0.1.0`), and pushing one runs `.github/workflows/rabbitmq-release.yml`,
which verifies the declared floor (`floorTest`), then stages a deployment of this module
alone. Its version comes from `RABBITMQ_VERSION`, never from the library's `VERSION`, and
the build refuses to publish it while that variable is unset; `release.yml` excludes it.
As with the library, the final "Publish" on the Central Portal is manual.

**The floor is part of its contract.** The module depends on `tandem-core` and
`tandem-cloudevents` by published coordinate at the version in `tandemFloor`
(`libs/tandem-rabbitmq/build.gradle.kts`), substituted by the working tree during development.
`floorTest`, wired into `check`, runs the module's tests against that version resolved
from Maven Central. Raising the floor is a minor bump of the connector, never a patch,
and the release notes must state the floor, since nothing in the version number implies
it. A connector change that needs a new core API waits for the library release that
ships it.

Before tagging, the breaking-change check is scoped to the connector's own contract
(LLD-rabbitmq §9): its public types, its default route, the headers and properties it
puts on the wire, and the declared floor. Same annotated-tag-as-release-notes convention
and the same "ask before tagging" rule.

### `tandem-relay` releases: the fourth scheme

`tandem-relay` is an application, not a library: nothing of it goes to Maven Central. It is released as
a container image on GHCR (`ghcr.io/alirux/tandem-relay`) and an executable jar attached to a GitHub
Release, versioned independently of the library (LLD-relay §7.3): tags follow `relay-v<semver>` (e.g.
`relay-v0.1.0`), and pushing one runs `.github/workflows/relay-release.yml`. Its version comes from
`RELAY_VERSION`, never from the library's `VERSION`; outside a release the variable is unset and the
build is a snapshot.

**The workflow is fully automatic**, because nothing in it is irreversible the way a Maven Central
publication is: it runs `pinnedTest` and the notices check on the tagged commit, builds the pinned jar,
pushes the `linux/amd64` + `linux/arm64` image under the version, and under `latest` only when the
version has no pre-release suffix, then creates the GitHub Release with the jar attached and
`--latest=false`. A version tag is never moved: a run repeated after a failure leaves an image already
pushed as it is, and a rebuild (a patched base image, say) is a new patch tag, on the same commit if
nothing else changed. The GHCR package is linked to this repository by the image's source label and is
public with it.

**The pin is part of its contract.** The module depends on Tandem by published coordinate through
`tandem-bom` at the version in `tandemPin` (`apps/tandem-relay/build.gradle.kts`), substituted by the working
tree during development. `pinnedTest`, wired into `check`, runs the application's integration test on the
jar built from that release resolved from Maven Central, which is the jar the image ships. A relay change
that needs a library change waits for the library release that ships it, then moves the pin. The release
notes must state the library version the image contains, since nothing in the image's version implies it.

Before tagging, the breaking-change check is scoped to the image's own contract (LLD-relay §7.3): the
image name, the two default ports and what each serves, the probe paths, the default role, the user id it
runs as, and being configured by the library's `tandem.*` keys and Spring's own. The Spring Boot, JDK and
base image versions, the exact health details, the layout inside the container and the rendering of log
lines are **not** part of it. Bump rules, with the usual `0.x` reading where a minor signals a break:
a rebuild, a dependency or base image patch, a fix in the module, or the pin moving to a library patch is
a patch; the pin moving to a library minor, or a new capability of the module, is a minor and never a
patch; a change to the contract above, or a pinned library release that itself asks something of an
operator (a schema migration to apply first, a change in the published envelope), is breaking. Same
annotated-tag-as-release-notes convention (first line = title, body = notes) and the same "ask before
tagging" rule.

### `sdks/go` releases: the fifth scheme

The Go write-side SDK (`tandem.codingful.com/sdks/go`) is versioned independently of the library
(LLD-go-sdk §12): tags follow `sdks/go/v<semver>`, the form Go requires for a module in a subdirectory.

**The tag is the publication, and cannot be taken back**: the module proxy and the checksum database keep a
version from the first request. Never move or delete one; a broken version is followed by a patch whose
`go.mod` retracts it. `.github/workflows/sdk-go-release.yml` only completes the release: it repeats the tests
without a database, resolves the module through the site, asks the proxy for it and creates the GitHub Release.
Everything else is checked before tagging:

1. `ci.yml` green on the commit, the job `sdk-go` included;
2. the exported API compared with the previous tag (`gorelease`), and the version bumped to match. The
   breaking-change check is scoped to the SDK's own contract (LLD-go-sdk §12.1): exported names and
   signatures, which condition gives which sentinel, the values of `Field`, the schema floor, the Go version
   and the promised drivers, **not** the text of an error. Raising the floor or the Go version is a minor,
   never a patch;
3. the pages `go get` reads online: `/`, `/sdks/go/` and `/sdks/go/tandem/` of `tandem.codingful.com`, with
   the same `go-import` tag (`tools/check-go-import.sh`). They are part of the contract and stay reachable.

The release notes state the schema floor. Native `pgx` support is a module of its own,
`tandem.codingful.com/sdks/go/pgx`, tagged `sdks/go/pgx/v<semver>`, and `v1.0.0` of the SDK waits for it
(LLD-go-sdk §3.2). A major from 2 needs the `/v2` suffix in the module path. Same
annotated-tag-as-release-notes convention (first line = title, body = notes) and the same "ask before
tagging" rule.
