# Tandem Inbox: Relationship with Tandem

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#15-relationship-with-tandem).

## 1. Boundaries

- Tandem Inbox depends on Tandem's published message contract, never on its classes. Tandem is a test
  dependency only, from Maven Central ([HLD-api-stability §5](HLD-api-stability.md#5-versioning)).
- Its names never collide with Tandem's: artifacts `tandem-inbox-*`, packages
  `com.codingful.tandem.inbox.*`, tables `tandem_inbox_*`, properties and metrics `tandem.inbox.*`.
- Tandem's repository is not modified while Tandem is in its release candidate. Changes Tandem Inbox
  needs there are collected in §3 and proposed afterwards.

## 2. The projection inbox of Tandem's design

Tandem's causal ordering design (`../docs/HLD-causal-ordering.md`, designed, not
implemented) describes a future `tandem-projection` module: a durable inbox table that stores events
on receipt, deduplicates on `(aggregate_id, seq)`, and drains them in Lamport order into a projection
in the same database.

- That component is Tandem Inbox's durable mode ([HLD-modes §3](HLD-modes.md#3-durable-opt-in-later))
  with an ordering strategy added. It is built here, not as a separate Tandem module.
- The durable mode is designed so that its drain order is a strategy: per aggregate by `ce_id` (the
  default), by `ce_seq` (reordering, the share group case of
  [HLD §3.4](HLD.md#34-prerequisite-one-consumer-at-a-time-per-aggregate)), or by Lamport clock across
  aggregates (Tandem's causal ordering, once its clock exists).
- The table is `tandem_inbox_message`, not `tandem_inbox`.

## 3. Changes to propose to Tandem

Collected here, proposed once Tandem leaves its release candidate; the status of each is in
[tandem-proposals.md](tandem-proposals.md):

| Change | In Tandem | Why |
|---|---|---|
| Point the causal ordering design's `tandem-projection` to Tandem Inbox | `docs/HLD-causal-ordering.md` | One consumer side inbox, not two (§2). |
| Link Tandem Inbox from the chapter on consuming events | `guide/consuming-events.md` | It is the answer to "remember the events you processed" ([HLD-documentation §3](HLD-documentation.md#3-site)). |
| Link the examples of Tandem Inbox from the list of samples in Getting Started | `guide/getting-started.md` | They are the runnable form of the whole chain ([HLD-examples](HLD-examples.md)). |
| A Tandem Inbox section on the site | `site/` | One family, one shop window. |
| **Applied** in Tandem `1.0.0-rc.4` (commit `4107423`): state and freeze, in the published message contract, that `ce_id` is numeric and increasing per aggregate under serialized writers | `docs/HLD-api-stability.md`, `docs/HLD-cloudevents.md`, `guide/consuming-events.md` | Tandem freezes the header names and stated that `ce_id` is stable and is the outbox row id, not that it grows; the mark relies on it ([HLD §2](HLD.md#2-event-identity)). |
| A header marking a replay from the relay, and one marking writers serialized with `lockedWrite()` | Relay, write side | Open questions of [HLD §7](HLD.md#7-open-questions); the replay header removes the last false positive of the diagnosis ([HLD §3.2](HLD.md#32-diagnosing-an-unserialized-producer)). |
| A proposal only: an additive header carrying the aggregate type, for example a CloudEvents extension attribute | Relay, `docs/HLD-cloudevents.md` | `ce_subject` carries the aggregate id without its type, so the key of the mark uses the stream instead; the header would allow the type in the key in the future ([HLD §3](HLD.md#3-high-water-mark-on-ce_id)). |
| **Applied**: one marketplace for the repository, named `tandem`, with the Tandem Inbox skill | `.claude-plugin` | The repository holds one marketplace file, and its name is part of the command users type. |
| A proposal to discuss: an event id the producer can sign, drawn before the insert | Write side, `docs/HLD-cloudevents.md` | A signature that covers the id is the only defense against a record the producer did not write ([HLD §3.6](HLD.md#36-limit-the-mark-trusts-the-ids-it-reads)); the row id is assigned by the insert, after a producer could sign. |
