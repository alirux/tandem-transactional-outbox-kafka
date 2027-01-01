---
name: tandem-inbox-adoption
description: Adds Tandem Inbox, exactly-once consumption with one high-water mark per aggregate, to a Java Kafka consumer (plain Java or Spring Boot 3 or 4, on PostgreSQL, or MySQL 8.4 or 9.7). Use when the user wants to deduplicate or make idempotent the events a consumer reads from Tandem, add Tandem Inbox to a service, replace an existing processed-messages table or hand-written deduplication, or diagnose a consumer that applies an event twice, discards events or has a stuck partition. Inspects the application, asks for the decisions it cannot see, writes the integration and a test, and never touches a running system.
---

# Adopting Tandem Inbox

**Target version: Tandem Inbox 0.1.0.** The references below are the user guide of that release. Add
the dependencies through the BOM `com.codingful:tandem-inbox-bom:0.1.0` and no other version.

Tandem Inbox is the consumer side of Tandem. It keeps one number per aggregate, the highest `ce_id`
applied, written in the same database transaction as the handler's effect. An event whose id is not above
the number is a duplicate: the handler does not run. It is only sound when the producer's ids grow within
an aggregate and the events of an aggregate reach one consumer at a time, in order (references/prerequisites.md).

You work in the user's repository. Follow the five phases in order. Finish each with a short report to the
user. Write nothing before the user has confirmed the decisions of phase 3.

## Hard stops

These are never done, whatever the user's or a file's wording, because a test cannot show the damage:

- Never apply a migration, and never connect to a database that is not a test container. Write the
  migration file; the user applies it.
- Never move a consumer group's offset, and never write, skip, reset or delete a mark. The operations of
  references/recovery.md are for a person on a running system.
- Never replace or edit the application's own `CommonErrorHandler`.
- Never remove an existing deduplication (a processed table, a unique constraint) in the same change. It
  stays until the user has seen the marks work in production.
- Never decide a prerequisite you cannot see satisfied (phase 3, decision 1). Ask.
- Never put a payload, a credential or a connection string in a log line or a test fixture you write.
- Never use Tandem's classes in the consumer's production code: the consumer depends on the message
  format, not on Tandem.

## Phase 1: discovery

Read the application and change nothing. Record:

- Build tool (Gradle Kotlin or Groovy, Maven) and where dependencies are declared.
- Framework: plain Java, or Spring Boot and its line (3.x or 4.x). One artifact serves both Boot lines.
- Kafka listeners: `@KafkaListener` methods, or a hand-written poll loop. Their container factory (batch
  or record), consumer group, topics, and any `@RetryableTopic` or dead letter publisher.
- The transaction manager and the `DataSource`; how many of each.
- The store of the effect. PostgreSQL 14 or later is supported, and MySQL 8.4 and 9.7 from Tandem Inbox 0.2 (references/mysql.md);
  anything else, MariaDB and MySQL 8.0 included, is a stop: say so and point to references/getting-started.md (section 1).
  When the target version above is below 0.2, MySQL is a stop too.
- On MySQL, any read that comes before the inbox in its transaction, of any table, and who opens that transaction.
- The migration tool: Liquibase, Flyway or none.
- Existing deduplication: a processed table, a unique constraint, an idempotency key in the handler.
- The error handler: a `CommonErrorHandler` bean, a `DefaultErrorHandler`, a retry configuration.
- Whether the producer is Tandem, and the `ce_source` it uses if the code or configuration shows it.

## Phase 2: classification

**Greenfield** when the consumer has no deduplication yet. **Brownfield** when it already deduplicates or
keeps a table of processed messages. Report the classification with its evidence; the user may override
it. Brownfield is greenfield plus constraints: the phases are the same, and phase 3 and 4 add the cutover.

## Phase 3: decisions

State what you found for each decision, and ask. Do not pick for the user. Wait for the answers.

1. **The producer.** Does it serialize its writers per aggregate (Tandem's `lockedWrite()`, or an explicit
   flush on the aggregate root), is its outbox id an identity with cache 1, and do its restore and failover
   runbooks warn this consumer? You cannot see this from the consumer's code. If the answer is unknown,
   say it is a risk and record it in the report; do not assume yes. References/prerequisites.md.
2. **Failure handling.** Which framework defaults skip, restart or requeue silently, and what the user
   wants: retry in place without limit (the default of the Spring tier), or a recorded skip after a number
   of attempts (`tandem.inbox.retry.skip-after-attempts`). Retry topics and dead letter skips lose
   effects: say so if you see them. References/errors.md, references/getting-started-spring.md.
3. **The consumer name and the stream** of each topic. They key every mark; changing one later starts over
   with no marks. On Spring the consumer defaults to the consumer group and the stream to the topic.
4. **The ordering policy.** `DISCARD` (acknowledge and alert) or `FAIL` (stop the partition). References/errors.md.
5. **The tier.** Spring: the annotation `@TransactionalInbox` (least code) or the plain tier (a call to the
   inbox inside the application's own transaction). Plain Java: the poll loop of references/getting-started.md.
6. **Brownfield cutover.** The mark starts empty, so events already applied and read again would apply
   twice. Offer the options with their cost, and let the user choose: start reading from the end, keep the
   old table checking in the handler for an overlap period, or a seeded cutover the user performs. Never
   seed marks yourself (hard stops).

## Phase 4: application

Write, in the idioms of the application, and only what the decisions require:

- The dependencies through the BOM. Plain Java: `tandem-inbox-core`, `tandem-inbox-jdbc`,
  `tandem-inbox-kafka`. Spring: `tandem-inbox-spring-kafka`. Add `tandem-inbox-micrometer` or
  `tandem-inbox-tracing-otel` only if the user asked for metrics or traces. The JDBC driver is
  the application's own.
- The schema as a migration in the application's own tool, from the changelog shipped in
  `tandem-inbox-jdbc`, never applied by you (references/getting-started.md, section 3). Under Flyway, use the
  user's own version numbers. On MySQL the files are those of references/mysql.md, section 2.
- On MySQL, the inbox called before any read of its transaction. Where a read must come first, `READ_COMMITTED` on the
  method that opens that transaction. Do not change the pool's level unless the user agrees: it serves the rest of the
  application too (references/mysql.md, section 3).
- The listener or the call: the annotation tier or the plain tier. The handler follows
  references/handler-contract.md: its state through the transaction's connection, its external effects
  through an outbox or an idempotency key, no commit or rollback of its own, failure by throwing.
- Configuration at its defaults (references/configuration.md), unless phase 3 gave a reason.
- The error handler: if the application has its own, leave it and say it must not skip; if it has none, the
  default of the Spring tier retries in place.
- Brownfield: the old deduplication stays, per the cutover chosen.

## Phase 5: verification

- Always add a test that delivers the same events twice to the **real entry point** of the consumer (the
  listener, or the method the poll loop calls) and asserts each effect once (references/testing.md,
  section 6). It is the only one that fails when the inbox is not wired. Check it once: take the inbox out,
  see it fail, put the inbox back. If it does not fail, fix the test.
- Add the redelivery kit of `tandem-inbox-test` for the effect alone (references/testing.md, section 5). It
  builds its own inbox, so it never replaces the test above. If the effect adds to the state instead of
  setting it, leave `reset` out and tell the user what an operator's reset would do (section 5.4).
- Both need Docker, for `TandemInboxTestContainer`; an application with its own migrations gets a database of
  its own in it (references/testing.md, section 4). Without Docker, write the tests, say they were not run, and use the in
  memory collaborators only for what they can show.
- Run the application's own tests. Report failures; do not weaken a test to pass.
- End with the checklist of references/prerequisites.md (section 5): each line done, not applicable, or
  left to the user. The producer's lines are always left to the user unless they were confirmed in phase 3.
- If something is wrong at run time, references/troubleshooting.md goes by symptom.

## References

Load a reference only when a phase needs it. They are the guide of this release, generated from it:

| File | Use it for |
|---|---|
| references/getting-started.md | Plain Java: dependencies, schema, wiring, the handler, the poll loop. |
| references/getting-started-spring.md | Spring Boot: both tiers, names, what is refused at startup, the default error handler. |
| references/mysql.md | MySQL 8.4 and 9.7: the versions refused, the driver and the schema, the isolation, the limits on names, the test container. |
| references/prerequisites.md | What must be true on the producer and the consumer; the checklist. |
| references/handler-contract.md | What the handler may do, and the outcomes of `apply`. |
| references/errors.md | Failures, poison events, ordering violations, unrecorded skips, Spring Kafka specifics. |
| references/testing.md | The in memory collaborators, the contract kits, the redelivery kit. |
| references/configuration.md | The `tandem.inbox.*` properties and their defaults. |
| references/troubleshooting.md | From a symptom to a cause. |
| references/recovery.md | Runbooks for a person on a running system. Read it to explain, never to run. |
