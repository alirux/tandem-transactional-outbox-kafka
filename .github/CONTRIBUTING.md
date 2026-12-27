# Contributing to Tandem

Thanks for your interest in Tandem. This document covers what you need to build, test, and
propose changes. Tandem has two sides, each with its own build: this document is about the outbox, at
the root of the repository, and its rules for proposing a change hold for the
[inbox](../inbox/README.md) too.

## Before you start

Tandem is developed spec-first: the [HLD](../docs/HLD.md) and the per-module `docs/LLD-*.md`
documents are the source of truth for design decisions. For anything beyond a small fix, please
open an issue to discuss the change before writing code — it avoids wasted work on a design that
doesn't fit the project's principles (per-aggregate ordering, backward/forward compatibility of
every contract, minimal footprint on the client's write path, opt-in complexity for the
non-default cases).

To work on an open issue, comment on it before you start, and check that nobody has asked for it
already. The issue is then assigned to you, which GitHub allows only once you have commented, and
other contributors can see it is taken. Starting without that comment risks doing the same work as
someone else.

Issues labelled `good first issue` are assigned one at a time per contributor, so that newcomers
always find one free: comment only on the one you want to work on, and take the next once its pull
request is merged.

## Prerequisites

- **JDK 17** (the Gradle toolchain plugin auto-provisions it if not already installed).
  `tandem-benchmark` and `tandem-relay` additionally require JDK 25, provisioned the same way.
- **Docker**, running and reachable — most integration/e2e tests use
  [Testcontainers](https://testcontainers.com) to spin up real PostgreSQL and Kafka instances.
  There are no mocks standing in for the database or the broker in this project. The build runs at
  most three container-backed test tasks at a time, so a full `check` does not start a broker per
  module at once.
- **Go 1.25+**, only for [`tandem-cli`](../apps/tandem-cli/) and the [Go SDK](../sdks/go/): a separate
  toolchain and builds, not part of `./gradlew check` (see below).

## Building and testing

```bash
./gradlew check
```

This compiles every module, runs unit tests, runs the Testcontainers-backed
integration/e2e tests, and builds the javadoc jar of every published module (a javadoc error fails
it, warnings do not). It's the same command CI runs, so a green `check` locally is the bar for
a pull request.

While you work, run less. A module's unit tests need no Docker and finish in seconds, and a single
test class is quicker still:

```bash
./gradlew :tandem-core:test
./gradlew :tandem-core:test --tests '*TopicRouterTest'
```

`test` runs only the unit tests. `check` adds the rest of each module: `integrationTest`, which runs
the tests tagged `integration` against real containers and so needs Docker, and, in the Spring
modules (`tandem-spring-producer`, `tandem-spring-relay`, `tandem-admin`), the same unit tests run
again on other Spring Boot releases (`bootLatestThreeTest`, `bootFourTest`). A green `test` in a
Spring module can therefore hide a failure on Boot 4. Whatever you ran while working, `./gradlew
check` remains the bar for the pull request.

To also produce the aggregated coverage report CI publishes to Codecov:

```bash
./gradlew check :tandem-coverage:aggregatedCoverageReport
```

It lands in `tools/tandem-coverage/build/reports/jacoco/aggregated/` (HTML and XML), and credits each line to
the module that owns it, whichever module's test ran it.

Mutation testing with [PIT](https://pitest.org/) is an occasional audit, not part of `check` or CI.
Run it when you write or rework pure logic in `tandem-core`, `tandem-jdbc` (the relay engine) or
`tandem-test`; the init script that applies it lives outside the build:

```bash
./gradlew --init-script tools/pitest.init.gradle.kts :tandem-core:pitest
```

The report lands in `build/reports/pitest/` of the module. A surviving mutant is a question, not a
verdict: many are equivalent (no input can tell them apart), so read the code and the tests covering
it before adding a test, and add one only for a behaviour worth pinning. PIT runs the module's own
unit tests only, so code that integration tests or other modules exercise shows as having no coverage.

The Testcontainers suites start `postgres:16-alpine` by default. To run them against another
PostgreSQL major (which is what the `postgres-majors` workflow does, and how the supported-version
claim stays verified rather than asserted):

```bash
TANDEM_TEST_POSTGRES_IMAGE=postgres:18-alpine ./gradlew integrationTest
```

The same variable, or the `tandem.test.postgres.image` system property, points the suites at any
image exposing PostgreSQL. See the
[database compatibility matrix](https://tandem-codingful.readthedocs.io/compatibility/).

`tandem-benchmark` is intentionally excluded from `check` (it's a load-testing harness, not a
published module). Run it explicitly if your change touches the relay's performance
characteristics:

```bash
./gradlew :tandem-benchmark:loadTest
```

The same module also carries a demo that prints the relay's lag gauges (backlog size, backlog age,
live workers) through a build-up, a drain and a steady-load phase. It measures nothing and gates
nothing — it exists so the *shape* of the signal can be judged by looking at it, which a passing
assertion cannot do. Run it when you change what the gauges report or how often they are read
([LLD-benchmark.md](../docs/LLD-benchmark.md) §6.2); it takes ~50s and needs Docker:

```bash
./gradlew :tandem-benchmark:lagGaugeDemo
```

Two more demos in the same module hold a live Grafana dashboard open instead of asserting on the
signal in a test. Run `metricsDashboardDemo` when you change what the relay's Micrometer metrics
report ([LLD-benchmark.md](../docs/LLD-benchmark.md) §6.3):

```bash
./gradlew :tandem-benchmark:metricsDashboardDemo
```

Run `tracingDashboardDemo` when you change trace propagation or the relay's publish span — it
exports one real trace, write through consume, to a Tempo container read on the same Grafana
([LLD-benchmark.md](../docs/LLD-benchmark.md) §6.4):

```bash
./gradlew :tandem-benchmark:tracingDashboardDemo
```

`tandem-relay` is also shipped as a container image, which `check` does not build (CI does, and runs it).
To build it for your machine and start the compose example the user guide describes
([The Relay Image](https://tandem-codingful.readthedocs.io/relay-image/)), with Docker running:

```bash
./gradlew :tandem-relay:pinnedBootJar
docker build $(./gradlew -q :tandem-relay:imageBuildArgs) --tag tandem-relay:local apps/tandem-relay
docker compose -f apps/tandem-relay/docker-compose.example.yml up --wait
docker compose -f apps/tandem-relay/docker-compose.example.yml down -v
```

The image bundles every library the relay runs on, and THIRD-PARTY-NOTICES.md lists them from the jar.
After a change that alters that list (a dependency of the module, the pinned library release, the
Spring Boot version), regenerate it with `./gradlew :tandem-relay:updateThirdPartyNotices`; `check`
fails until the committed list matches the jar.

`tandem-cli` is entirely outside the Gradle build (its own `go.mod`, LLD-cli.md §2) — `./gradlew
check` never touches it. Build and test it from `apps/tandem-cli/`:

```bash
cd apps/tandem-cli
make generate   # regenerate internal/client/generated.go after an OpenAPI contract change
make docs       # regenerate docs/cli/*.md after a command/flag/description change
make build
make test       # go test ./... -race -coverprofile=coverage.out -covermode=atomic
make lint       # golangci-lint (analysis + formatting), pinned in the Makefile
```

`make lint` and `make fmt` run golangci-lint on the Go version of `go.mod`'s `go` directive, the one
CI uses, whatever Go you have installed, so a clean local run means a clean CI run. If your Go differs,
the `go` command downloads that toolchain once.

While you work on one package, `go test` runs it alone (still from `apps/tandem-cli/`), and `-run`
narrows it to the tests whose name matches:

```bash
go test ./internal/auth/
go test ./internal/auth/ -run TestResolve_
```

To try `bin/tandem-cli` by hand without a real `tandem-admin` instance, `hack/fake-admin-api.py`
(stdlib-only, no dependencies) fakes just enough of the Admin API contract to exercise every
command:

```bash
python3 hack/fake-admin-api.py 8080   # stays in the foreground
# from a second terminal, also in apps/tandem-cli/:
./bin/tandem-cli --base-url http://127.0.0.1:8080 relay status
```

The Go write-side SDK is outside the Gradle build too. Build and test it from `sdks/go/`:

```bash
cd sdks/go
make lint          # golangci-lint on the SDK and on its conformance module
make fmt           # apply the formatting that make lint checks
make test          # the tests without a database, on the vectors of schema/write-side/
make check-module  # the SDK requires no module, and go.mod is tidy
make conformance   # the tests with PostgreSQL 14, 16 and 18, which it starts itself (needs Docker)
make e2e           # the tests with the relay image and Kafka (needs Docker)
```

`go get` resolves the SDK through three pages of the site, which must carry the same `go-import` tag. After a
change to one of them, run `tools/check-go-import.sh`; CI runs it too.

## Project layout

Modules are grouped by role: `libs/` holds the published library modules, `apps/` the two
deployables (`tandem-relay`, `tandem-cli`), `examples/` the sample applications, `tools/` the
benchmark, the coverage aggregation and the maintenance scripts, and `sdks/` the write-side SDKs for
other languages, outside the Gradle build. Gradle project paths stay flat
(`:tandem-core`, not `:libs:tandem-core`), so a task is addressed by module name whatever its
directory.

| Module | Purpose |
|---|---|
| `tandem-bom` | Bill of Materials — version constraints for every published module, no code. |
| `tandem-core` | Ports and domain types — no I/O, no external dependencies. |
| `tandem-jdbc` | Write-side outbox INSERT, relay polling/claiming, PostgreSQL adapter. |
| `tandem-cloudevents` | The CloudEvents envelope for a stored row, with no transport binding of its own. |
| `tandem-kafka` | CloudEvents publication to Kafka. |
| `tandem-rabbitmq` | CloudEvents publication to RabbitMQ over AMQP 0.9.1. Versioned and released independently of the library (`rabbitmq-v*`), so it is not in `tandem-bom`. |
| `tandem-test` | Test helpers (`InMemoryOutbox`, `RecordingDispatcher`, `TandemTestContainer`). |
| `tandem-spring-producer` | Spring Boot autoconfiguration for the write side, plus its usage tiers. Never pulls Kafka. |
| `tandem-spring-relay` | Spring Boot autoconfiguration for the relay, started with the application. |
| `tandem-spring-modulith` | Spring Modulith integration, Boot 4 only: writes the events Spring Modulith externalizes as outbox rows. |
| `tandem-micrometer` | `TandemMetrics` backed by a Micrometer `MeterRegistry`, autoconfigured by `tandem-spring-relay`. |
| `tandem-tracing-otel` | Trace propagation and relay publish spans over the OpenTelemetry SDK directly, for applications outside Spring. |
| `tandem-admin` | Optional REST Admin API over the outbox and the relay (API-first, off by default). Reads, replay/discard, and relay control (status, pause/resume, per-bucket/per-worker observability, force-release) are all implemented — the contract is fully implemented; see [IMPLEMENTATION-PLAN-admin-api.md](../docs/IMPLEMENTATION-PLAN-admin-api.md). |
| `tandem-relay` | The standalone relay application: a Spring Boot application that hosts the relay and, optionally, the Admin API, shipped as a container image and an executable jar. Not published to Maven Central, and versioned independently of the library (`relay-v*`). |
| `tandem-sample` | Example application (plain Java), not published. |
| `tandem-sample-spring` | Example Spring Boot application, not published. Also hosts the end-to-end Spring smoke test. |
| `tandem-sample-jpa` | Spring Boot 4 JPA tutorial with concurrent writers and end-to-end Kafka verification, not published. |
| `tandem-sample-modulith` | Spring Boot 4 tutorial with Tandem behind Spring Modulith's event externalization, not published. Also hosts the end-to-end Spring Modulith smoke test. |
| `tandem-benchmark` | Load-testing harness, not published. |
| `tandem-coverage` | Aggregates JaCoCo coverage across modules for CI. |
| [`site`](../site/) | **Not a Gradle module** — the source of [tandem.codingful.com](https://tandem.codingful.com): the landing page, the pages of the outbox and the inbox (the latter copied from `inbox/site-section/`), and the dereferenceable RFC 9457 problem-type pages the Admin API's error `type` URLs resolve to. Plain HTML/CSS, assembled by `site/build.sh` and deployed by `.github/workflows/pages.yml`; see [site/README.md](../site/README.md). |
| [`tandem-cli`](../apps/tandem-cli/) | **Go**, not a Gradle module — a command-line frontend over the Admin API. Its own `go.mod`, own tests (`go test ./...`), own release cadence (`cli-v<semver>`, not the library's `v<semver>`); see [LLD-cli.md](../docs/LLD-cli.md). |
| [`sdks/go`](../sdks/go/) | **Go**, not a Gradle module: the write-side SDK, which writes an event to the outbox inside the application's `database/sql` transaction. Its own `go.mod`, with no dependency, own tests and own release cadence (`sdks/go/v<semver>`); see [LLD-go-sdk.md](../docs/write-side-sdks/LLD-go-sdk.md). |

[`inbox/`](../inbox/) holds Tandem Inbox, the consumer side: a complete Gradle build of its own, with its
modules, its Go command line `tandem-inbox-cli`, its design documents and its guide. Run `./gradlew` from
`inbox/`; it depends on the outbox only as released on Maven Central, and is released with its own tags
(`inbox-v*`, `inbox-cli-v*`). See [HLD-monorepo.md](../docs/HLD-monorepo.md) and
[inbox/AGENTS.md](../inbox/AGENTS.md).

The Spring modules are compiled against Spring Boot 3.x with Spring `compileOnly`, and one artifact
serves both Boot 3.x and 4.x; `./gradlew check` runs their tests against both lines. If you change them,
read the dual-generation rules in [AGENTS.md](../AGENTS.md) first — breaking them fails silently.

The project follows a hexagonal (ports & adapters) style: `tandem-core` defines the ports,
adapter modules depend on `tandem-core`, never the reverse. See
[docs/HLD.md](../docs/HLD.md) for the full architecture.

## Design documents

| Document | Contents |
|---|---|
| [HLD.md](../docs/HLD.md) | High-Level Design — architecture, decisions, data model, flow |
| [HLD-relay-engine.md](../docs/HLD-relay-engine.md) | The relay engine in detail: deployment topology and coordination modes, bucket sharding, the claim loop end to end, lease failover |
| [HLD-monitoring.md](../docs/HLD-monitoring.md) | The relay's metrics in detail: what each one measures, the limits of order-violation detection, alerting rules, and telling apart the causes of a growing backlog |
| [HLD-api-stability.md](../docs/HLD-api-stability.md) | What 1.0 freezes: the five contracts, which Java types are API, how interfaces, records and enums may grow, and the build gates that check each contract. Accepted; the rules are applied, the gates are not built yet |
| [LLD-api-stability.md](../docs/LLD-api-stability.md) | The compatibility gates: the baseline release, declared breaks, japicmp, the schema gates, oasdiff, the Spring metadata diff and the reference files. Under review, not built |
| [LLD-base.md](../docs/LLD-base.md) | Shared build/package conventions |
| [HLD-cloudevents.md](../docs/HLD-cloudevents.md) | CloudEvents publication format |
| [HLD-alternative-envelope.md](../docs/HLD-alternative-envelope.md) · [alternative-envelope-candidates.md](../docs/alternative-envelope-candidates.md) | Publishing an envelope other than CloudEvents: the existing seam, the invariants, the gaps, and a survey of candidate formats |
| [LLD-alternative-envelope.md](../docs/LLD-alternative-envelope.md) | Alternative envelope implementation: the raw passthrough encoder, the encoder contract kit, the worked example and its end-to-end tests |
| [HLD-tracing.md](../docs/HLD-tracing.md) | Trace & correlation propagation |
| [HLD-attempt-archive.md](../docs/HLD-attempt-archive.md) | Forensic per-attempt archive — designed, not implemented |
| [tracing-concepts.md](../docs/tracing-concepts.md) | Distributed tracing vocabulary — span, trace, `traceparent`, span link (reference, not Tandem-specific) |
| [LLD-micrometer.md](../docs/LLD-micrometer.md) | Micrometer metrics adapter — meter mapping, gauge registration mechanics, Spring autoconfiguration |
| [HLD-logging.md](../docs/HLD-logging.md) | Logging posture — per-module logging API, level policy, what is never logged |
| [LLD-spring-config.md](../docs/LLD-spring-config.md) | Spring modules & configuration contract — module split, property contract, autoconfiguration (not the write-side ergonomics) |
| [LLD-spring-producer.md](../docs/LLD-spring-producer.md) | Spring write-side ergonomics — the Template, `@TransactionalOutbox`, and Spring-events tiers, plus optional payload serialization |
| [LLD-bucket-count-guard.md](../docs/LLD-bucket-count-guard.md) | Guard against a divergent bucket count between write-side and relay (core strategy + port, JDBC adapter) |
| [HLD-admin-api.md](../docs/HLD-admin-api.md) · [admin-api.openapi.yaml](../docs/admin-api.openapi.yaml) | Admin API design + OpenAPI contract. Every error `type` it returns resolves to a [problem-type page](https://tandem.codingful.com/problems/). |
| [LLD-cli.md](../docs/LLD-cli.md) | `tandem-cli` — the Go command-line frontend over the Admin API |
| [LLD-relay.md](../docs/LLD-relay.md) | `tandem-relay`: the prebuilt standalone relay deployable (image + jar) |
| [HLD-load-testing.md](../docs/HLD-load-testing.md) · [LLD-benchmark.md](../docs/LLD-benchmark.md) | Throughput/latency verification plan + the `tandem-benchmark` harness that implements it |
| [virtual-threads-decision.md](../docs/virtual-threads-decision.md) | Why the relay's workers stay platform threads, measured rather than argued, and what an application running on virtual threads needs to know (nothing) |
| [HLD-causal-ordering.md](../docs/HLD-causal-ordering.md) | Cross-aggregate causal ordering (deep-dive) |
| [HLD-seq.md](../docs/HLD-seq.md) | The two per-message `seq` modes, `seq(long)` (the aggregate's number for the event) and `unsequenced()` (no number at all): what each one costs and detects, how to choose, and why Tandem never assigns the number itself. Also the opt-in write-side advisory lock that serializes concurrent writers (`lockedWrite()`), independent of the mode |
| [HLD-write-side-sdks.md](../docs/write-side-sdks/HLD-write-side-sdks.md) | Writing to the outbox from languages other than Java: the write contract, the conformance vectors that pin it, the SDKs that implement it (Go, then Python and C#), and how any other language writes the row itself. The vectors, the guide page and the Go SDK exist, the Python and C# SDKs do not yet |
| [LLD-write-side-vectors.md](../docs/write-side-sdks/LLD-write-side-vectors.md) | The write contract's test vectors: the files under `schema/write-side/`, their JSON format, how the Java build generates and verifies them, and how an SDK reads them. Implemented, except the Python and C# SDKs that read them |
| [LLD-go-sdk.md](../docs/write-side-sdks/LLD-go-sdk.md) | The Go write-side SDK: module and import path, public API, validation, what an insert runs, errors, tests on the vectors, CI and releases. Implemented, not released |
| [HLD-quarkus.md](../docs/HLD-quarkus.md) | The write-side Quarkus extension on Quarkiverse: the transactional guarantee and its scope, startup ordering, the tiers on CDI and JTA and the order they ship in, the shared `tandem.*` keys, native mode, independent versioning with a floor, and the supported Quarkus lines. Designed and prototyped, not released |
| [LLD-quarkus.md](../docs/LLD-quarkus.md) | The Quarkus extension's first release in detail: modules and POMs, the repository adapter, template and collector, build steps and startup sequence, configuration roots, serializer and tracing, exceptions and log lines, the test plan, CI, and releasing on Quarkiverse. Designed, not released |
| [HLD-monorepo.md](../docs/HLD-monorepo.md) | Where Tandem Inbox lives in this repository: a build of its own under `inbox/`, how its history entered, and its releases, CI, documentation and site |
| [HLD-release-lines.md](../docs/HLD-release-lines.md) | How the components are versioned, what `main` and the maintenance branches are for, and how the user guide follows the versions |
| [HLD-row-destination.md](../docs/HLD-row-destination.md) | A topic chosen per row by the writer: the `tandem-destination` header, how the relay is told to honour it, and what a wrong name does |
| [HLD-failure-handler.md](../docs/HLD-failure-handler.md) | What happens to an event that cannot be delivered: a handler that blocks its aggregate or discards the event, the filter on whose fault the failure is, and the guard, with hysteresis, that limits discards |
| [LLD-failure-handler.md](../docs/LLD-failure-handler.md) | The failure handler in detail: its API, the guard's algorithm, the relay's flow and stop, the replay of a discarded event, tests and order of the commits |
| [HLD-spring-modulith.md](../docs/HLD-spring-modulith.md) | Tandem as the outbox behind Spring Modulith's event externalization (`mode=outbox`): a recorder that writes the selected events as outbox rows, the target as the topic and the key as the aggregate, ordering with and without a key, coexistence with Modulith's registry and the application events tier, and the Boot 4 only module. Implemented, not released |
| [HLD-adoption-skill.md](../docs/HLD-adoption-skill.md) | An agent skill that integrates Tandem into a new or existing application: discovery, the adoption decisions, what it never does, and references generated from the user guide. Proposed, not implemented |
| [dispatch-latency.md](../docs/dispatch-latency.md) | Commit-to-publish latency: where it comes from, the adaptive idle backoff, and the opt-in post-commit wakeup |
| [comparison.md](../docs/comparison.md) | Comparison with Debezium, Eventuate Tram, Spring Modulith, a hand-rolled outbox, and the stream processors (Kafka Streams, Flink) |
| [open-questions-lld.md](../docs/open-questions-lld.md) | Tracked gaps to resolve before the LLDs |
| [IMPLEMENTATION-PLAN-basic-round.md](../docs/IMPLEMENTATION-PLAN-basic-round.md) | Execution plan, scope fence, and per-module done-ness for the first milestone |
| [IMPLEMENTATION-PLAN-embedded-lease.md](../docs/IMPLEMENTATION-PLAN-embedded-lease.md) | Plan for the `LEASE` multi-instance coordination opt-in (embedded-multi-replica or standalone) |
| [IMPLEMENTATION-PLAN-optional-seq.md](../docs/IMPLEMENTATION-PLAN-optional-seq.md) | Plan for making `seq` an explicit per-message mode, and for judging each row on the ordering it declares (its managed mode was later removed) |

## Making a change

1. Fork the repository and create a branch from `main`, the development line of every component. A
   fix for an already released line also starts there: the maintainer carries it to the maintenance
   branch (`1.0.x`) when that line needs it.
2. Make your change, keeping it scoped — unrelated cleanup makes a PR harder to review.
3. Add or update tests. New behavior needs test coverage; bug fixes should include a test that
   would have caught the bug.
4. If the change affects a documented contract (REST API, DB schema, Kafka message format),
   update the relevant HLD/LLD alongside the code — see
   [docs/HLD.md §1.4](../docs/HLD.md) for the compatibility rules any such change must satisfy.
   A **DB schema** change is made in the Liquibase changelog under `schema/postgres/changelog/`,
   never in `schema/postgres/tandem-baseline.sql` — that file is generated
   (`./gradlew generateBaselineSql`) and `check` fails if it drifts. A changeset that has shipped
   is immutable, so append a new one rather than editing it.
   Mark what a minor release adds with **Since 1.1** in the guide and `@since 1.1` in the Javadoc of
   a new public type or member, with the version it will ship in.
5. Run `./gradlew check` locally before opening the PR.
6. Open a pull request against `main` with a clear description of the change and why it's
   needed.

## Commit messages

The subject line follows [Conventional Commits](https://www.conventionalcommits.org/) with a
**mandatory scope**:

```
<type>(<scope>): <description>
```

- **type** is one of `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `build` (Gradle,
  dependencies, release mechanics) or `ci` (workflows).
- **scope** names the component the change is about: the module without its `tandem-` prefix
  (`core`, `jdbc`, `kafka`, `admin`, `rabbitmq`, `spring-relay`, `cli`, `relay`, …), `sdk-go` for the
  Go SDK, or `schema`, `site`, `guide`, `deps` or `repo` for what lives outside a module. The inbox,
  under `inbox/`, takes `inbox` or the name of one of its modules (`inbox-core`, `inbox-cli`, …). The
  full list is in
  [AGENTS.md](../AGENTS.md#commit-messages).
- **description** is imperative, with no trailing period, and states the resulting behaviour rather
  than how it was reached. Letter case follows the rules of commitlint's `config-conventional`: type
  and scope in lower case, and a description that starts with a lowercase letter (names such as Kafka
  or Admin API keep their own case). The whole subject stays within 100 characters.
- A change that breaks a published contract (an API, the `tandem_*` schema, the message format)
  adds `!` before the colon: `feat(jdbc)!: …`.

For example: `fix(admin): answer an unreadable request body with 400, not 500`. A body is optional
and short. Give your pull request a title in the same form: pull requests are squash-merged, and the
title becomes the commit subject.

The *Commit messages* workflow checks the pull request title (and the commit, when there is only
one) with [commitlint](https://commitlint.js.org/), against [`commitlint.config.mjs`](../commitlint.config.mjs).
To check your branch before pushing:

```bash
npx --yes -p @commitlint/cli@21.2.3 -p @commitlint/config-conventional@21.2.3 commitlint --from origin/main
```

## Code style

There's no auto-formatter enforced yet; match the style of the surrounding code. Keep comments
to the "why", not the "what" — well-named identifiers should make the "what" obvious.

Text files use LF line endings on every OS, Windows included: `.gitattributes` checks them out that
way whatever `core.autocrlf` says, so generated files compare the same everywhere. Batch scripts
are the exception and keep CRLF.

## Reporting bugs and proposing features

Use [GitHub Issues](https://github.com/alirux/tandem-transactional-outbox-kafka/issues). For bugs, include Tandem version,
database/Kafka versions, and a minimal repro if possible. For feature proposals, a short
description of the use case is more useful up front than a full design.

## License

By contributing, you agree that your contributions will be licensed under the
[Apache License 2.0](../LICENSE), the same license as the rest of the project. The one exception is
the user guide in `guide/`, which is published under [CC BY 4.0](../LICENSE-docs); contributions to
it are licensed under those terms.
