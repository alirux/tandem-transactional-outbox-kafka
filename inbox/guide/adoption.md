# Adopting Tandem Inbox with an Agent

Tandem Inbox ships an **agent skill** for Claude Code: a procedure that reads your consumer, takes the
decisions this guide describes from what it finds, writes the integration and a test that proves it. This
page says how to install it, what it inspects, which decisions it asks you for, and what it never does.

!!! question "The question this page answers"
    **Can an agent add Tandem Inbox to my consumer, and what will it ask me and leave alone?**

The skill is a thin procedure over this guide. It holds no knowledge of its own: the pages it needs
([Getting Started](getting-started.md), [Getting Started with Spring](getting-started-spring.md),
[On MySQL](mysql.md), [Prerequisites](prerequisites.md), [The Handler Contract](handler-contract.md), [Errors](errors.md),
[Testing](testing.md), [Configuration](configuration.md), [Troubleshooting](troubleshooting.md) and
[Recovery](recovery.md)) are copied into it at each release, so it describes the version you install. The
producer side, adding Tandem to the service that writes the events, stays with Tandem's own skill.

## 1. Install it

The repository is its own plugin marketplace. In Claude Code:

```text
/plugin marketplace add alirux/tandem-transactional-outbox-kafka
/plugin install tandem-inbox@tandem
```

The plugin has the version of the library release it was tagged with. Install the one that matches the
version you are going to depend on: a skill of `0.1.0` writes code for `0.1.0`. Then, in the
repository of your consumer, ask for it in your own words ("add Tandem Inbox to this consumer") or name it:
`tandem-inbox-adoption`.

The skill is in the open Agent Skills format (a `SKILL.md` with its references), so another agent that
reads that format can use the directory
`plugins/tandem-inbox/skills/tandem-inbox-adoption/` of the repository.

## 2. What it does

Five phases, in order. Each ends with a short report, and nothing is written before you have confirmed the
decisions of the third.

| Phase | What happens |
|---|---|
| 1. Discovery | It reads the application and changes nothing. |
| 2. Classification | It says whether the consumer is **greenfield** (no deduplication yet) or **brownfield** (it already deduplicates, or already has a processed table), with its evidence. You can override it. |
| 3. Decisions | It lists the decisions below, with what it found for each, and waits for your answer. |
| 4. Application | It writes the integration in the idioms of your code. |
| 5. Verification | It adds a test, runs your suite, and ends with the checklist of [Prerequisites](prerequisites.md#5-checklist), each line marked done, not applicable, or left to you. |

### 2.1 What it inspects

| Fact | Why |
|---|---|
| Build tool (Gradle, Maven) | Where the BOM and the modules go. |
| Framework and Spring Boot line, if any | Plain Java or the Spring tiers; one artifact serves Boot 3 and 4. |
| Kafka listeners, and how they are written | The annotation tier, the plain tier, or the poll loop. |
| Transaction manager and `DataSource` | The mark must be written in the transaction of your effect, in the same database. |
| The store of the effect | PostgreSQL 14 or later or, **Since 0.2**, MySQL 8.4 or 9.7; any other is a stop ([Compatibility](compatibility.md)). |
| Migration tool (Liquibase, Flyway, none) | How the schema enters your own history. |
| Existing deduplication | A processed table, a unique constraint, an idempotency key: what the mark replaces. |
| The error handler | Spring Kafka's own default skips a record after a few attempts, which loses its effect. |
| Whether the producer is Tandem | The envelope reader, the `ce_source` the marks are keyed by. |

### 2.2 What it applies

- The dependencies, through the [BOM](index.md#adding-it-to-your-build), and only the modules the decisions need.
- The schema as a migration file in your own tool, ready for you to apply.
- The listener or the call to `apply`, and the handler adapted to the [contract](handler-contract.md).
- The error handler, kept as yours if you have one.
- A test that delivers the same events twice to [your real consumer](testing.md#6-testing-that-your-consumer-uses-the-inbox),
  and one that drives the effect alone with the [redelivery kit](testing.md#5-the-redelivery-kit).

## 3. The decisions it asks you for

It does not guess these. It states what it found, and asks.

| Decision | Why it is yours |
|---|---|
| Does the producer serialize its writers, and are its ids never reused? | Only the producer's team knows. The mark discards an event whose id goes back ([Prerequisites](prerequisites.md#1-serialized-writers-on-the-producer)). |
| What happens to a failed record: retry in place forever, or a recorded skip after a number of attempts? | Every framework default that skips, restarts or requeues silently loses an effect ([Errors](errors.md#9-spring-kafka)). |
| The consumer name, and the stream each topic is read under | They key every mark; changing one later starts over with no marks ([Getting Started with Spring](getting-started-spring.md#6-consumer-name-and-stream)). |
| The ordering policy: discard, or fail and stop the partition | Lose an event and alert, or stop and wait for a person ([Errors](errors.md#4-ordering-violations)). |
| For a brownfield consumer, the cutover from an existing processed table | The mark starts empty: events already applied but not yet seen again would be applied again. Whether to read from the start, keep the old table during an overlap, or seed the marks is a plan for your data. |

## 4. What it never does

These are hard stops, each one an action a test cannot undo:

- It **applies no migration**, and connects to no database but a test container.
- It **moves no offset** and writes no mark: the operations of [Recovery](recovery.md) are for a person.
- It **never replaces your own `CommonErrorHandler`**.
- It **removes no existing deduplication** in the same change: the old table stays until you have seen
  the marks work in production.
- It **decides no prerequisite it cannot see satisfied**: a producer it cannot inspect is a question to
  you, not an assumption.
- It writes **no payload and no credential** in a log line or a test fixture.

## 5. Keeping it honest

A change to this guide reaches the skill in the same change, and a build check fails when the copies are
stale, so the skill never describes a page that no longer says that. The skill does not read the network
while it runs, and is not a substitute for reading [Prerequisites](prerequisites.md): it asks about them,
and you are the one who answers.
