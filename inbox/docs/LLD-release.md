# Tandem Inbox: release LLD

**Version:** 0.1 (draft)  
**Scope:** publishing and the BOM (`tandem-inbox-bom`), the compatibility gates, CI, the guide on Read the
Docs and its new chapters, the adoption skill, the site section, the changes proposed to Tandem  
**Increment:** 5 ([HLD §6](HLD.md#6-increments))  
**Implements:** [HLD-api-stability](HLD-api-stability.md), [HLD-documentation](HLD-documentation.md),
[HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem)

Decisions only; the reasoning is in [background.md §25](background.md#25-the-low-level-design-of-increment-5).
Modelled on Tandem's release (`../tandem/docs/LLD-api-stability.md`, `.github/workflows/release.yml`),
smaller where Tandem's covers contracts this project does not have yet (the Admin API, an independently
versioned connector). The other half of increment 5: [LLD-benchmark](LLD-benchmark.md).

## 1. Version

- The first release is **`1.0.0-rc.1`**: the gates start with it ([HLD-api-stability §3](HLD-api-stability.md#3-gates)),
  and the release candidates leave room for what the first users find, as Tandem's did. `1.0.0` follows
  Tandem's `1.0.0`, the floor of the producer ([HLD-api-stability §4](HLD-api-stability.md#4-supported-versions)).
- The version comes from the tag (`VERSION` environment variable), as today; locally the build is
  `0.1.0-SNAPSHOT`.

## 2. Publishing

- Plugin `com.vanniktech.maven.publish` 0.37.0 (Tandem's), applied to every published module: the
  libraries and the BOM. Maven Central through the Central Portal, every publication signed. POM metadata
  as Tandem's (Apache 2.0, developer `codingful`, the repository's URL).
- **`tandem-inbox-bom`** (`libs/`, `java-platform`): a constraint on every published library module,
  `tandem-inbox-test` included. The examples and the benchmark are absent.
- `.github/workflows/release.yml` on a `v*` tag: `./gradlew publishToMavenCentral` (a staged deployment,
  released by hand from the portal after inspection, as Tandem's), then a GitHub release with the tag
  message as notes, a pre-release when the version has a suffix. Before publishing it checks that the
  version of the skill (§6) equals the tag's.

## 3. Compatibility gates

`buildSrc` (Java), package `com.codingful.tandem.inbox.compatibility`, a reduced port of Tandem's.

- **Baseline**: the property `tandemInboxBaseline` in `gradle.properties`, empty until `1.0.0-rc.1` is on
  Maven Central, then moved in a commit of its own after each release. Empty: every baseline gate is
  skipped with a log line; the gates that need no baseline still run. A module the baseline does not have
  is new, and its baseline gates are skipped.
- **Declared breaks**: `gradle/accepted-breaks.txt`, first line `baseline <version>`, then one line per
  break, `gate | module | item | release notes line`. Bound to the baseline (a mismatch fails), an entry
  that matches nothing fails. Moving the baseline empties the file.

| Gate | Task | Baseline | Fails on |
|---|---|---|---|
| Java API | `checkJavaApi` per library module, japicmp (`me.champeau.gradle.japicmp` 0.4.6) | yes | A binary incompatible change outside `*.internal*`, not declared (item: a japicmp class or method pattern). |
| Interface kinds | `checkInterfaceKinds` per library module | no | A public top level interface whose Javadoc carries neither or both of `<b>SPI:</b>` and `<b>Provided:</b>`. |
| Changesets | `checkShippedChangesets` in `tandem-inbox-jdbc` | yes | A changeset of the baseline jar missing or changed; the baseline's includes not a prefix of the current master. No declaration accepts it. |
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
  checklist reads `git diff v<baseline> -- '*/reference/*'`.
- The SPI interfaces are held to binary compatibility only by the gate; a new abstract method on an SPI is
  binary compatible and is caught in review, by the rule of [HLD-api-stability §2](HLD-api-stability.md#2-interfaces-and-evolution).

## 4. CI

`.github/workflows/ci.yml`, on pushes and pull requests:

| Job | Runs |
|---|---|
| `build` | `./gradlew check` on JDK 17 (the libraries, the Boot matrix, the gates, the smoke of the benchmark on its own JDK 25 toolchain). |
| `java-latest` | The unit and integration tests of the libraries on JDK 25: `-Ptandem.inbox.test.java=25` sets the launcher of every `Test` task. |
| `postgres` | `./gradlew integrationTest` with `-Ptandem.inbox.test.postgres.image=` `postgres:14-alpine` and `postgres:18-alpine` (16 is the default of `build`). |
| `kafka-latest` | The integration tests with `-Ptandem.inbox.test.kafka=4.1.1`: `kafka-clients` forced to that version on the test runtime classpaths. |
| `guide` | `mkdocs build --strict` with `guide/requirements.txt`. |
| `cli` | Increment 12: the generated client and the guide's command reference regenerated without a difference, `make lint`, `make test` ([LLD-cli §10](LLD-cli.md#10-ci)). |
| `cli-e2e` | Increment 12: the standalone server's image built from its jar, then the CLI's end to end test against it. |

- The two `-Ptandem.inbox.test.*` properties are new and change only test tasks.
- No Docker Hub mirror, no coverage upload: Tandem's are for its quotas and its badge.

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

- Layout, the repository being its own marketplace:
  - `.claude-plugin/marketplace.json` at the root, listing `tandem-inbox`;
  - `plugins/tandem-inbox/.claude-plugin/plugin.json`, version equal to the release;
  - `plugins/tandem-inbox/skills/tandem-inbox-adoption/SKILL.md`, by hand;
  - `plugins/tandem-inbox/skills/tandem-inbox-adoption/references/*.md`, generated.
- **SKILL.md**: frontmatter (`name`, `description`), the version it targets in its first lines, then five
  phases: discovery (build tool, framework and Boot line, listeners, transaction manager, store, existing
  deduplication, error handler, Tandem on the producer or not), classification (greenfield or brownfield),
  decisions (those of [HLD-documentation §4](HLD-documentation.md#4-adoption-skill), asked, never guessed),
  application (dependencies through the BOM, the schema through the application's migration tool, the
  listener or the call, the error handler), verification (a test with `Redelivery` or the contract kit).
  Hard stops: no migration applied, no offset moved, no mark written, no connection to a database that is
  not a test container, no change to the application's own `CommonErrorHandler`. Every step points to a
  reference instead of restating it.
- **References**: the task `generateSkillReferences` (root build) copies the guide pages the skill needs
  (getting started, Spring, prerequisites, handler contract, errors, testing, configuration,
  troubleshooting, recovery) with their relative links rewritten to absolute links on Read the Docs.
  `checkSkillReferences`, part of the root `check`, fails when the committed files differ from a fresh
  generation.
- No evaluation fixture in the repository: the skill is tried by hand on the two examples, with their
  Tandem Inbox code removed, before a release.

## 7. Site section

- `site-section/` at the root: the section prepared for Tandem's site, in the format of `../tandem/site`
  (static HTML on its `assets/style.css`, its top bar), to be copied into Tandem's `site/inbox/` once it
  leaves its release candidate:
  - `site-section/inbox/index.html`: the shop window (the problem, one number per aggregate, the price,
    links to the README, the guide, the performance page);
  - `site-section/inbox/how-it-works/index.html` with `site-section/assets/inbox-flow.js` and
    `site-section/assets/inbox-flow.svg`: the whole chain animated, with the failures a reader can
    trigger, then the consumer side on a static diagram (record in, conditional write, handler, commit,
    offset; the duplicate branch).
  - `site-section/README.md`: what goes where in Tandem's site, and that it cites rather than documents.
- Not built or deployed from here.

## 8. Changes proposed to Tandem

- `docs/tandem-proposals.md`: for each row of [HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem),
  the file in Tandem, the text to add or change, ready to be applied. Sent by the maintainer once Tandem
  leaves its release candidate: Tandem's repository is not modified from here.

## 9. Release checklist

In `docs/release-checklist.md`, the steps a person runs: `check` green on CI; the benchmark run on the
reference host and its archive committed; the reference file diff read; `accepted-breaks.txt` turned into
the release notes; the versions of the skill set; the annotated tag; the staged deployment inspected and
published; the baseline moved; Read the Docs built for the tag.

## 10. Decisions to confirm

Taken during the LLD of increment 5 without the user's confirmation:

1. The first version, `1.0.0-rc.1`.
2. The repository URL in the POM, `https://github.com/alirux/tandem-inbox`: the repository does not
   exist yet.
3. A reduced port of Tandem's gates: binary compatibility only for the Java API, no schema compatibility
   test against the baseline's adapter, no OpenAPI gate until the Admin API exists.
4. The Read the Docs project name, `tandem-inbox` (open question of [HLD-documentation §5](HLD-documentation.md#5-open-questions)).
5. One marketplace for the skill, this repository; joining Tandem's stays a proposal (§8).
6. The site section as static files with a static diagram, not an animated panel like Tandem's.
7. No evaluation fixture for the skill in the repository.
8. CI exercises Java 25, PostgreSQL 14 and 18, Kafka client 4.1.1 by properties on the test tasks.
