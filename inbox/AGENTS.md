# AGENTS.md

Tandem Inbox is the consumer side of Tandem: idempotent consumption with a per-aggregate high-water
mark on `ce_id`. Design: [docs/HLD.md](docs/HLD.md).

## Relationship with Tandem

- The Tandem repository (`../tandem`) is in its release-candidate phase: **never modify it**. Read it
  for reference only.
- Tandem Inbox depends on Tandem's **published message format** (CloudEvents headers), not on its
  classes. Integration tests may use a released Tandem from Maven Central (`tandem` in
  `gradle/libs.versions.toml`) to produce real events.
- Follow Tandem's conventions (`../tandem/AGENTS.md`): Pareto's law, Ports & Adapters with a
  dependency-free core, design docs before code, additive-only evolution of every contract (DB schema
  included), tolerant readers.

## Build

- Gradle Kotlin DSL, Java 17 toolchain, JUnit + AssertJ, Testcontainers for integration tests.
- Modules live under `libs/` with flat project paths; root package `com.codingful.tandem.inbox.<module>`.

## Writing style

Human-facing text (docs, README, commit messages, code comments) uses no dash as sentence punctuation:
use a comma, colon, parentheses, semicolon or full stop instead.
