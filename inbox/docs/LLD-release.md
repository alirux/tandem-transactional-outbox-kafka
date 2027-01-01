# Tandem Inbox: release LLD

**Version:** 0.1 (draft)  
**Scope:** publishing and the BOM (`tandem-inbox-bom`), the compatibility gates, CI, the guide on Read the
Docs and its new chapters, the adoption skill, the site section, the changes proposed to Tandem  
**Increment:** 5 ([HLD §6](HLD.md#6-increments))  
**Implements:** [HLD-api-stability](HLD-api-stability.md), [HLD-documentation](HLD-documentation.md),
[HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem)

Decisions only; the reasoning is in [background.md §25](background.md#25-the-low-level-design-of-increment-5).
Modelled on Tandem's release (`../docs/LLD-api-stability.md`, `.github/workflows/release.yml`),
smaller where Tandem's covers contracts this project does not have yet (the Admin API, an independently
versioned connector). The other half of increment 5: [LLD-benchmark](LLD-benchmark.md).

## 1. Version

- The first release is **`0.1.0`**: the gates start with it ([HLD-api-stability §3](HLD-api-stability.md#3-gates)),
  and a 0.x leaves room for what the first users find. A break before 1.0.0 is declared as any other and
  raises the minor. What `1.0.0-rc.1` waits for is in [HLD-api-stability §1](HLD-api-stability.md#1-what-100-freezes).
- The version comes from the tag (`VERSION` environment variable), as today; locally the build is
  `0.1.0-SNAPSHOT`.

## 2. Publishing

- Plugin `com.vanniktech.maven.publish` 0.37.0 (Tandem's), applied to every published module: the
  libraries and the BOM. Maven Central through the Central Portal, every publication signed. POM metadata
  as Tandem's (Apache 2.0, developer `codingful`, the repository's URL).
- **`tandem-inbox-bom`** (`libs/`, `java-platform`): a constraint on every published library module,
  `tandem-inbox-test` included. The examples and the benchmark are absent.
- `.github/workflows/inbox-release.yml`, at the repository's root, on an `inbox-v*` tag: `./gradlew publishToMavenCentral` (a staged deployment,
  released by hand from the portal after inspection, as Tandem's), then a GitHub release with the tag
  message as notes, a pre-release when the version has a suffix. Before publishing it checks that the
  version of the skill (§6) equals the tag's.

## 3. Compatibility gates

`buildSrc` (Java), package `com.codingful.tandem.inbox.compatibility`, a reduced port of Tandem's.

- **Baseline**: the property `tandemInboxBaseline` in `gradle.properties`, the latest release on
  Maven Central, moved in a commit of its own after each one. Empty: every baseline gate is
  skipped with a log line; the gates that need no baseline still run. A module the baseline does not have
  is new, and its baseline gates are skipped.
- **Declared breaks**: `gradle/accepted-breaks.txt`, first line `baseline <version>`, then one line per
  break, `gate | module | item | release notes line`. Bound to the baseline (a mismatch fails), an entry
  that matches nothing fails. Moving the baseline empties the file.

| Gate | Task | Baseline | Fails on |
|---|---|---|---|
| Java API | `checkJavaApi` per library module, japicmp (`me.champeau.gradle.japicmp` 0.4.6) | yes | A binary incompatible change outside `*.internal*`, not declared (item: a japicmp class or method pattern). |
| Interface kinds | `checkInterfaceKinds` per library module | no | A public top level interface whose Javadoc carries neither or both of `<b>SPI:</b>` and `<b>Provided:</b>`. |
| Changesets | `checkShippedChangesets` in `tandem-inbox-jdbc`, `checkShippedMysqlChangesets` for MySQL, skipped while the baseline ships none | yes | A changeset of the baseline jar missing or changed; the baseline's includes not a prefix of the current master. No declaration accepts it. |
| Schema compatibility | `schemaCompatTest` in `tandem-inbox-jdbc`, PostgreSQL only (§3.1) | yes | The current changelog does not apply to a database the baseline populated, or the baseline does not work on it afterwards, not declared (item: the database, `postgres`). |
| Configuration | `checkSpringMetadata` in `tandem-inbox-spring` and `tandem-inbox-admin` | yes | A property of the baseline's `spring-configuration-metadata.json` removed, its type or default changed, not declared (item: the property). |
| BOM | `checkBomModules` in `tandem-inbox-bom` | no, and yes | A published library module missing from the BOM; a module of the baseline's BOM gone, not declared. |
| Names | reference file tests | no | A line of `meters.txt` (`tandem-inbox-micrometer`) or `spans.txt` (`tandem-inbox-core`) changed or removed. |
| Admin API | `checkOpenApi` in `tandem-inbox-admin`, oasdiff from a pinned image (increment 12, [LLD-admin §5](LLD-admin.md#5-the-contracts-gate)) | no, and yes | The document invalid; against the baseline's document, a break under Tandem's severity policy, a problem slug or a server URL gone, not declared (item: `finding <fingerprint>`, `problem-type <slug>`, `server <level> <template>`). `checkOpenApiCases` runs the gate's acceptance cases. |

- Each gate joins its module's `check` and the root `checkCompatibility`.
- **Reference files** live in `src/test/resources/reference/` of their module. `meters.txt`:
  `name type unit [tag keys]`, one line per meter; `spans.txt`: the span name, then one line per attribute
  key. A test builds the lines from the code (a `SimpleMeterRegistry` after one of each signal, the
  constants of `InboxSpanAttributes`) and compares. `-Ptandem.inbox.updateReference=true` rewrites them, the
  property that already rewrites `guide/configuration.md`. An added line is a minor change; the release
  checklist reads `git diff inbox-v<baseline> -- '*/reference/*'`.
- The SPI interfaces are held to binary compatibility only by the gate; a new abstract method on an SPI is
  binary compatible and is caught in review, by the rule of [HLD-api-stability §2](HLD-api-stability.md#2-interfaces-and-evolution).

### 3.1 Schema compatibility test

`schemaCompatTest` covers a rolling upgrade: the migration runs first, and the instances still on the previous
release work on the new schema until they are replaced.

- **Classpath**: the source set `src/schemaCompatTest/java` of `tandem-inbox-jdbc` holds the module at the baseline
  from Maven Central with the core it brings, Testcontainers, the driver, Liquibase, JUnit and AssertJ, and no
  project of the build. The scenario can therefore use only API the baseline has; when a moved baseline stops it
  compiling, the commit that moves it updates the scenario. It needs Docker and takes the image of
  `-Ptandem.inbox.test.postgres.image`. JaCoCo is off: the baseline's classes carry the names of the current ones.
- **Scenario**, on one database:
  1. the changelog of the baseline jar, applied by Liquibase at its published path;
  2. the baseline writes one mark per shape (window full, no position, an id skipped ahead, only skips, reset) and
     operations of every kind, a bulk one and a delete included;
  3. Liquibase applies the current changelog, read from the module's processed resources at the same path. Every
     changeset stays recorded and every row keeps its values in the columns the baseline knows;
  4. the baseline works on the upgraded schema: its version check, the marks and operations written before (read,
     advanced, skipped, reset, deleted), first events, skips, resets and their dry run by aggregate, stream and
     source, the operations by page, the last write and the summary.
- Ids, offsets and partitions are larger than a narrower type holds, and keys as long as the API accepts. Two
  consumers hold the same events, so a unique constraint without the consumer fails.
- Phases 1 and 2 are the setup of the test class, each step of phases 3 and 4 a test method. The declaration
  `schema-compatibility | tandem-inbox-jdbc | postgres` accepts failed steps only, never a failure of the setup, and
  is stale when no step failed. Steps skipped while none failed fail the gate. Its release notes line says what an operator does before upgrading. The item is the
  database, so a declared break on one never covers another.
- **Not covered**: rows the current release writes and the baseline then reads, such as a new kind of operation or a
  `NULL` in a column that had none, because both releases would share one classpath. The rule of tolerant readers and
  review cover them.
- **MySQL** has no scenario until the baseline is a release that ships its schema. It then gets a scenario and a
  database name of its own in the same gate.

## 4. CI

`.github/workflows/inbox-ci.yml`, on pushes and pull requests under `inbox/`:

| Job | Runs |
|---|---|
| `build` | `./gradlew check aggregatedCoverageReport` on JDK 17 (the libraries, the Boot matrix, the gates, the smoke of the benchmark on its own JDK 25 toolchain). |
| `java-latest` | The unit and integration tests of the libraries on JDK 25: `-Ptandem.inbox.test.java=25` sets the launcher of every `Test` task. |
| `postgres` | `./gradlew integrationTest` with `-Ptandem.inbox.test.postgres.image=` `postgres:14-alpine` and `postgres:18-alpine` (16 is the default of `build`), and `-Ptandem.inbox.test.mysql=false`, which leaves out the suites tagged `mysql`. |
| `mysql` | `./gradlew integrationTest` with `-Ptandem.inbox.test.mysql.image=mysql:9.7` (8.4 is the default of `build`) and `-Ptandem.inbox.test.mysql=only`, which runs the suites tagged `mysql` alone. |
| `kafka-latest` | The integration tests with `-Ptandem.inbox.test.kafka=4.2.2`: `kafka-clients` forced to the version Spring Boot 4 manages on the test runtime classpaths. |
| `guide` | `mkdocs build --strict` with `guide/requirements.txt`. |
| `cli` | Increment 12: the generated client and the guide's command reference regenerated without a difference, `make lint`, `make test` ([LLD-cli §10](LLD-cli.md#10-ci)). |
| `cli-e2e` | Increment 12: the standalone server's image built from its jar, then the CLI's end to end test against it. |

- The `-Ptandem.inbox.test.*` properties change only test tasks.
- Jobs that start containers run the repository's Docker Hub mirror action first.
- Coverage goes to Codecov from two jobs: `build` uploads one JaCoCo report of all the library modules and test
  phases (`gradle/coverage.gradle.kts`, flag `inbox-java`), `cli` its Go profile (flag `inbox-cli`). The server,
  the examples and the benchmark are not measured. `.github/codecov.yml` carries every flag forward, because
  the outbox and the inbox upload on different commits.
- `.github/workflows/inbox-early-warning.yml` runs the unit tests on the outbox's working tree when the outbox
  changes ([HLD-monorepo §7](../../docs/HLD-monorepo.md#7-continuous-integration)).

## 5. Guide

- **Read the Docs**: `.readthedocs.yaml` exists; the project is `tandem-inbox`
  (`https://tandem-inbox.readthedocs.io`), versioned by tag, `latest` following `main`.
- New chapters:

| Page | Holds |
|---|---|
| `troubleshooting.md` | By symptom: the consumer does not start (schema check, missing transaction, the startup check of the annotation), duplicates reach the handler, events are discarded as violations, a partition is stuck, an unrecorded skip, no metrics or spans. Each symptom: the signal, the cause, the page that fixes it. |
| `compatibility.md` | The matrix of [HLD-api-stability §4](HLD-api-stability.md#4-supported-versions) with what CI exercises, the range of Tandem versions, what 1.0.0 freezes and how a break is announced. |
| `performance.md` | The results of the benchmark: the host, the overhead against the baseline, the duplicate ratio and the form chosen, the growth of the marks against a processed table, the end to end latency; each figure linked to its archive. |
| `adoption.md` | The adoption skill: how to install it, what it inspects, the decisions it asks for, what it never does. |

- The note "Nothing is published yet" of the index becomes the coordinates of the BOM with the version
  of the release; the pages that carry a placeholder version use the BOM.

## 6. Adoption skill

- Layout, in the repository's one marketplace, named `tandem`, which later lists the outbox's skill too:
  - `.claude-plugin/marketplace.json` at the root, listing `tandem-inbox` without a version, which only the
    plugin's own manifest states;
  - `plugins/tandem-inbox/.claude-plugin/plugin.json`, version equal to the release;
  - `plugins/tandem-inbox/skills/tandem-inbox-adoption/SKILL.md`, by hand;
  - `plugins/tandem-inbox/skills/tandem-inbox-adoption/references/*.md`, generated.
- **SKILL.md**: frontmatter (`name`, `description`), the version it targets in its first lines, then five
  phases: discovery (build tool, framework and Boot line, listeners, transaction manager, store, existing
  deduplication, error handler, Tandem on the producer or not), classification (greenfield or brownfield),
  decisions (those of [HLD-documentation §4](HLD-documentation.md#4-adoption-skill), asked, never guessed),
  application (dependencies through the BOM, the schema through the application's migration tool, the
  listener or the call, the error handler), verification (a test that delivers the same events
  twice to the real entry point, which must fail with the inbox taken out, and one of the effect with `Redelivery`).
  Hard stops: no migration applied, no offset moved, no mark written, no connection to a database that is
  not a test container, no change to the application's own `CommonErrorHandler`. Every step points to a
  reference instead of restating it.
- **References**: the task `generateSkillReferences` (root build) copies the guide pages the skill needs
  (getting started, Spring, MySQL, prerequisites, handler contract, errors, testing, configuration,
  troubleshooting, recovery) with their relative links rewritten to absolute links on Read the Docs.
  `checkSkillReferences`, part of the root `check`, fails when the committed files differ from a fresh
  generation.
- No evaluation fixture in the repository: the skill is tried by hand on the two examples, with their
  Tandem Inbox code removed, before a release.

## 7. Site section

- `site-section/`: the inbox's part of Tandem's site, in the format of `../site` (static HTML on its
  `assets/style.css`, its top bar), copied by `../site/build.sh` and online from the first release on
  (HLD-monorepo §8):
  - `site-section/inbox/index.html`: the shop window (the problem, one number per aggregate, the price,
    operating it, links to the README, the guide, the performance page);
  - `site-section/inbox/problems/`: one page per problem type of the Admin API;
  - `site-section/assets/`: the panels and images. `inbox-flow.js`, `inbox-flow-3d.js` and
    `inbox-flow-views.js` animate the whole chain on the site's "How it works" page, with the failures a reader
    can trigger; `inbox-flow.svg` is the consumer side on a static diagram (record in, conditional write,
    handler, commit, offset; the duplicate branch).
  - `site-section/README.md`: what each file is, how to preview the section, and that it cites rather than
    documents.

## 8. Changes proposed to Tandem

- `docs/tandem-proposals.md`: for each row of [HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem),
  the file in Tandem, the text to add or change, ready to be applied. Sent by the maintainer once Tandem
  leaves its release candidate: Tandem's repository is not modified from here.

## 9. Release checklist

In `docs/release-checklist.md`, the steps a person runs: `check` green on CI; the benchmark run on the
reference host and its archive committed; the reference file diff read; `accepted-breaks.txt` turned into
the release notes; the versions of the skill set; the annotated tag; the staged deployment inspected and
published; the baseline moved; Read the Docs built for the tag.
