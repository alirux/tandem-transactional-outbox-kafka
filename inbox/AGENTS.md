# AGENTS.md

Tandem Inbox is the consumer side of Tandem: idempotent consumption with a per-aggregate high-water
mark on `ce_id`. Design: [docs/HLD.md](docs/HLD.md).

## Relationship with Tandem

- The outbox lives in the parent directory (`..`), a build of its own with its own rules (`../AGENTS.md`).
  Never change both sides of the message in one commit that assumes they deploy together.
- Tandem Inbox depends on Tandem's **published message format** (CloudEvents headers), not on its
  classes. Integration tests may use a released Tandem from Maven Central (`tandem` in
  `gradle/libs.versions.toml`) to produce real events.
- Follow Tandem's conventions (`../AGENTS.md`): Pareto's law, Ports & Adapters with a
  dependency-free core, design docs before code, additive-only evolution of every contract (DB schema
  included), tolerant readers, and its Javadoc rules (section "Javadoc" there).
- An increment is done only with its LLD, tests, Javadoc, user guide chapter and, when it touches the
  path of an event, a benchmark scenario, and when it adds an integration tier (Spring, RabbitMQ,
  Quarkus), its example under `examples/` (docs/HLD.md §6, docs/HLD-examples.md).

## Build

- Gradle Kotlin DSL, Java 17 toolchain, JUnit + AssertJ, Testcontainers for integration tests.
- Modules live under `libs/` (published), `examples/`, `tools/` and `apps/` (not on Maven Central) with flat
  project paths; root package `com.codingful.tandem.inbox.<module>`.
- Publishing uses `com.vanniktech.maven.publish` (docs/LLD-release.md §2): never `withSourcesJar` or
  `withJavadocJar` on a published module. The version comes from the tag (`VERSION`).
- Compatibility gates live in `buildSrc` (`checkCompatibility`, part of `check`). `tandemInboxBaseline` in
  `gradle.properties` moves in a commit of its own after each release, with `gradle/accepted-breaks.txt`
  emptied. Every top level public interface of a library states exactly one `<b>SPI:</b>` or
  `<b>Provided:</b>` paragraph (`checkInterfaceKinds`).
- `schemaCompatTest` (`tandem-inbox-jdbc`, Docker, part of `check`) runs the baseline release's adapter on a PostgreSQL
  database upgraded with the current changelog: no project of the build may reach its classpath (docs/LLD-release.md §3.1).
- Test only properties, inputs of every `Test` task: `-Ptandem.inbox.test.java`,
  `-Ptandem.inbox.test.kafka`, `-Ptandem.inbox.test.postgres.image`, `-Ptandem.inbox.test.mysql.image`,
  `-Ptandem.inbox.test.mysql=false` or `=only` (skips, or runs alone, the suites that start a MySQL, which carry
  `@Tag("mysql")`); `-Ptandem.inbox.updateReference=true` rewrites the reference files (`meters.txt`, `spans.txt`, `guide/configuration.md`).
- The adoption skill's `references/` are generated from the guide: after a change to a guide page it copies,
  run `./gradlew generateSkillReferences` (`checkSkillReferences` fails on drift). The skill's version in
  `plugin.json` equals the release's.
- Every module has a `README.md` in its folder: what it is, artifact and dependencies, what is inside
  (main types), how it is used (short, with links to the guide and its LLD), how to run its tests. A new
  module gets one in the same increment, and a change to a module's public types or dependencies
  updates it. No dash as sentence punctuation there either.
- No information twice across the READMEs: the root `README.md` is the overview (what the project is,
  modes, prerequisites, build, status) and an index of the modules with a few words each; a module's
  README holds only what is specific to that module and links to the root, to another module's README
  or to the guide for anything stated there. Usage walkthroughs live in the guide, not in a README.

## Module constraints

Constraints that are easy to break and not visible from the code. Keep each to a line or two; when a
module's entry outgrows about ten lines, or a module brings a world of its own (a framework adapter),
move it to an `AGENTS.md` in that module's folder.

- `tandem-inbox-core`: no runtime dependency, JDK only. Anything that needs a library belongs in an
  adapter module. Any path that raises a mark (apply, a new operation; a skip never does) must say what an id
  the producer never wrote does to it: bugs and human errors poison marks (docs/HLD.md §3.6).
- A decision taken without the user is put to them for confirmation, never recorded in a file of the repository. The LLD
  states the design only, with no history and no confirmation marks; a changed decision is applied there.
- `tandem-inbox-jdbc`: a released changeset under `schema/postgres/changelog` is immutable, evolution
  is a new additive changeset, with the same version number in `schema/mysql/changelog`, where a directive is
  `-- changeset`, with the space (MySQL reads no comment without it). After any change to a changelog run
  `./gradlew :tandem-inbox-jdbc:generateBaselineSql :tandem-inbox-jdbc:generateMysqlBaselineSql` and commit the
  baselines (`check` fails on drift). What differs on MySQL for a user goes in `guide/mysql.md`, not in the other pages.
  The JDBC driver is never a compile or runtime dependency.
- `tandem-inbox-kafka`: production code never uses Tandem's classes. Its tests produce events with a
  released Tandem from Maven Central, never with the outbox's working tree as a project or a local snapshot.
- `tandem-inbox-spring`, `tandem-inbox-spring-kafka`: one artifact for Boot 3 and 4, Spring always
  `compileOnly`; other-generation autoconfigurations named by `afterName`/`beforeName` with both
  coordinates; optional types named as strings on `@Bean` conditions. `check` reruns the unit tests on
  the three Boot lines of the catalog (`bootLatestThreeTest`, `bootFourTest`). Never replace an
  application's own `CommonErrorHandler`. After a change to `TandemInboxProperties` regenerate
  `guide/configuration.md` with `-Ptandem.inbox.updateReference=true`.
- `tandem-inbox-micrometer`, `tandem-inbox-tracing-otel`: no Spring, their library as `api`; the
  OpenTelemetry adapter depends on the API only, never the SDK. Metric names, span names and attribute
  keys are frozen contracts (`InboxSpanAttributes`, the constants of `MicrometerInboxMetrics`), held by
  the reference files `meters.txt` and `spans.txt`.
- `tandem-inbox-admin`: the OpenAPI contract `docs/admin-api.openapi.yaml` changes first, additively within
  `/v1`; `checkOpenApi` (oasdiff, Docker) gates it. Jackson annotations only, never a databind type
  (`JacksonFootprintTest`, `jacksonThreeTest`). Advice scoped to its package, errors under the base path always
  RFC 9457 problems; a new problem slug gets its page in `site-section/inbox/problems/` (`ProblemTypePagesTest`).
  Served only for `tandem.inbox.admin.enabled=true`, read by `AdminEnabled` alone.
- `apps/tandem-inbox-admin-server`: Java 25, Spring Boot 4, the library of the same commit; applies no schema.
  Its image is the server of the CLI's end to end test.
- `apps/tandem-inbox-cli`: Go, outside Gradle, aligned with `../apps/tandem-cli` (docs/LLD-cli.md). After a
  change of the contract `make generate`, after a change of a command `make docs` (writes `guide/cli-reference/`);
  CI fails on drift. Tags `inbox-cli-v*`, versioned on its own. Mistakes already made and their rules:
  `apps/tandem-inbox-cli/AGENTS.md`, read before any change there.
- `tandem-inbox-bom`: java-platform, a constraint per library module of `libs/`; a new module joins it in
  the same change (`checkBomModules` fails otherwise).
- `tandem-inbox-test`: test support only. No production module depends on it outside test scope.
- `examples/*` (`tandem-inbox-sample*`): not published, out of the BOM and of the libraries' publishing
  and javadoc conventions. The only place where Tandem's classes are used outside tests, always a
  released Tandem from Maven Central (catalog `tandem`), never the outbox's working tree. The consumer side package
  (`...sample.billing`) imports no `com.codingful.tandem.*` class outside `com.codingful.tandem.inbox`;
  a test of the module checks it. Every example keeps the story of docs/HLD-examples.md §3.
- `tools/tandem-inbox-benchmark`: not published, JDK 25 toolchain, a released Tandem only; its smoke run is
  part of `check` and asserts correctness, never a number. A published figure has its run archived in
  `docs/benchmark-results/` (docs/LLD-benchmark.md). Mistakes already made (runs withdrawn) and their rules:
  `tools/tandem-inbox-benchmark/AGENTS.md`, read before any run or change there.

## Lessons for any benchmark

Learned the hard way on Tandem, an earlier benchmark comparison and here; they hold for any project that publishes numbers.
Project details: `tools/tandem-inbox-benchmark/AGENTS.md`.

- Never trust the defaults of test infrastructure: containers made for tests trade safety for speed (a
  database without `fsync`). Set every setting that matters in production explicitly, read it back from the
  running system and fail if it differs. What the log prints comes from the system, not from the arguments.
- Prove the load generator is not the bottleneck: it sustains the offered rate (intended vs actual send
  time), its threads do not contend with each other, its memory stays bounded. Measure latency from the
  intended time, so a late send counts.
- Prove the component under test is the bottleneck, and prove it again after any change of environment.
- Every scenario starts from known state: reset, statistics refreshed after truncating or seeding, warm up.
- Run variants alternated (A B, B A, A B) with replicates; a figure is a range, and a difference within the
  spread of the replicates is not a finding.
- Prepare the host and record its state at the start and end of each run; a number from a laptop says so.
  Relative overhead and latency at a fixed rate travel between hosts, throughput does not.
- Large run to run variance or an absurd number is a bug to diagnose, not noise to average. Attribute a tail
  (per second probes of every stage) before publishing it.
- Count an effect where it is produced, not where a test client happens to observe it.
- Archive the raw run of every published number and quote the archive. A run found wrong stays archived,
  marked withdrawn with the reason; a fix to the harness invalidates every figure before it.
- The benchmark runs in the build as a smoke test that asserts correctness, never a number.

## Lessons for any command line tool

Project details: `apps/tandem-inbox-cli/AGENTS.md`.

- Unit tests that compare strings do not prove what a terminal shows. Anything drawn on a terminal is done
  only after running the built binary in a real terminal against a live system, narrow, wide and resized.
- Redrawing in place counts rows, so long lines must not wrap (turn line wrap off, or count rows from the
  width). Restore the terminal's state on every exit path, interrupts included.
- A loop against a server stays bounded: it gives up after a period of consecutive failures, says when and
  why, and exits with the error's code. A live view of unbounded data caps its rows in a stable order.
- Machine output (json) alone on stdout, everything else on stderr, errors included; JSON not HTML escaped;
  control characters coming from data escaped in human output.
- Honour the standard environment (proxy variables, `NO_COLOR`, `TERM`), and clear it in tests so a
  developer's shell never changes a result.
- Command and flag names, environment variables and exit codes are a contract: distinct exit codes per class
  of error, semver on the contract.
- A destructive command offers a dry run, confirms on a terminal and needs `--yes` when not interactive.
- Help and manual are generated from the code; the build fails on drift.
- Following a sibling tool is a default, not a reason to copy its flaws.

## Lessons for working with the user

- Implement what was asked. When a request seems better served by a different mechanism (a limit of another
  kind, another default), ask first.
- When the user finds a defect the tests missed: add the test that would have caught it, and a lesson here
  (general) or in the module's `AGENTS.md` (specific).

## Writing style

Human-facing text (docs, README, commit messages, code comments) uses no dash as sentence punctuation:
use a comma, colon, parentheses, semicolon or full stop instead.
