# Changes proposed to Tandem

**Historical.** Written while the inbox lived in a repository of its own, beside Tandem's. Now that both
live in one repository, each proposal still wanted is a change here.

Status: 5 applied in Tandem (ships with `1.0.0-rc.4`); the others ready to apply once Tandem leaves its release
candidate. Tandem's repository
(`../tandem`) is not modified from here: this file holds, for each row of
[HLD-tandem §3](HLD-tandem.md#3-changes-to-propose-to-tandem), the file in Tandem, what it says today
(quoted briefly, as read in `../tandem` at `1.0.0-rc.3`), and the text to put in its place. The maintainer
applies them in one change to Tandem and may reword to Tandem's voice. See
[LLD-release §8](LLD-release.md#8-changes-proposed-to-tandem).

URLs below point at the guide on Read the Docs (`https://tandem-inbox.readthedocs.io/en/latest/`) and at
the repository (`https://github.com/alirux/tandem-inbox`); the repository does not exist yet at the time of
writing ([decisions, LLD-release §10](decisions.md#lld-release-10)), so check both before sending.

| # | Change | File in Tandem | Status |
|---|---|---|---|
| 1 | Point `tandem-projection` to Tandem Inbox | `docs/HLD-causal-ordering.md` | Open |
| 2 | Link Tandem Inbox from the chapter on consuming events | `guide/consuming-events.md` | Open |
| 3 | Link the examples from Getting Started | `guide/getting-started.md` | Open |
| 4 | A Tandem Inbox section on the site | `site/` | Open |
| 5 | State and freeze that `ce_id` is numeric and increasing per aggregate | `docs/HLD-api-stability.md`, `docs/HLD-cloudevents.md`, `guide/consuming-events.md` | Applied, Tandem `4107423` (`1.0.0-rc.4`) |
| 6 | A replay marker, and a `lockedWrite()` marker | `docs/HLD-cloudevents.md`, relay, write side | Open |
| 7 | An additive header carrying the aggregate type | `docs/HLD-cloudevents.md`, relay | Open |
| 8 | A Tandem Inbox skill in the same marketplace | `.claude-plugin/marketplace.json` | Open |
| 9 | The inbox's commands in `tandem-cli` | `apps/tandem-cli/`, `docs/LLD-cli.md` | Open |
| 10 | To discuss: an event id the producer can sign | Write side, `docs/HLD-cloudevents.md` | Open |

## 1. Point `tandem-projection` to Tandem Inbox

**File:** `docs/HLD-causal-ordering.md`, the heading *(c) `tandem-projection`* (about line 452).

**Today:**

> **(c) `tandem-projection`**, then the words "future development, backed by an inbox table."

and, a few lines below, "The durable version uses an `inbox` table, the symmetric counterpart of the
outbox".

**Proposed:** add this paragraph directly under the heading, and change the table name of the diagram
from `tandem_inbox` to `tandem_inbox_message` where it appears.

> **Where it is built.** This component is the durable mode of
> [Tandem Inbox](https://github.com/alirux/tandem-inbox), the consumer side of Tandem, with a drain order
> added: per aggregate by `ce_id` (its default), by `ce_seq`, or by Lamport clock once Tandem's clock
> exists ([HLD-tandem §2](https://github.com/alirux/tandem-inbox/blob/main/docs/HLD-tandem.md#2-the-projection-inbox-of-tandems-design)).
> It is built there, not as a module of this repository, so that the consumer side has one inbox, not
> two. Its table is `tandem_inbox_message`. The design below stays as the specification of the ordering
> it must provide.

## 2. Link Tandem Inbox from the chapter on consuming events

**File:** `guide/consuming-events.md`, section 4.2, *Remember the events you processed*, after the closing
paragraph ("Keep the identity as `(source, id)`, not `id` alone (§2).") and section 4.3.

**Today:** the section shows a hand written `processed_event` table with `INSERT ... ON CONFLICT DO
NOTHING`, and 4.3 says "you can keep the highest one applied per aggregate and **ignore any event that is
not higher**".

**Proposed:** add this note at the end of 4.2, and one sentence to 4.3.

```markdown
!!! tip "Do not write this yourself"
    [Tandem Inbox](https://tandem-inbox.readthedocs.io/) is this section as a library: it records the
    identity in the same transaction as your effect, for plain Java and Spring Boot on Kafka and
    PostgreSQL, and keeps one number per aggregate instead of a row per event, so its state does not
    grow with traffic. See [Tandem and Tandem Inbox
    together](https://tandem-inbox.readthedocs.io/en/latest/with-tandem/).
```

For 4.3, after "which the table above would not.":

```markdown
Tandem Inbox does this on `ce_id` rather than `ce_seq`, so it also works with `unsequenced()` writers; it
asks that the writers of an aggregate be serialized (see its
[prerequisites](https://tandem-inbox.readthedocs.io/en/latest/prerequisites/)).
```

## 3. Link the examples from Getting Started

**File:** `guide/getting-started.md`, the paragraph that lists the samples (about line 484).

**Today:**

> The `tandem-sample` and `tandem-sample-spring` modules in the repository are runnable versions of this
> page, one per column of the tabs above:

followed by the two `run.sh` lines, and, after them, the paragraph on `tandem-sample-jpa`.

**Proposed:** add this paragraph after the one on `tandem-sample-jpa`.

```markdown
Reading the events as well? The `tandem-inbox-sample` and `tandem-inbox-sample-spring` modules of
[Tandem Inbox](https://github.com/alirux/tandem-inbox) run the whole chain: an orders service that
writes with Tandem, a billing service that applies the events exactly once, and what happens when the
consumer restarts or reads the topic again. `./examples/tandem-inbox-sample/run.sh` in that repository.
```

## 4. A Tandem Inbox section on the site

**Files:** `site/`. The section is prepared in [`site-section/`](../site-section/README.md), whose README
says where each file goes. In short:

| From `site-section/` | To `site/` |
|---|---|
| `inbox/index.html` | `inbox/index.html` |
| `inbox/how-it-works/index.html` | `inbox/how-it-works/index.html` |
| `assets/inbox-flow.svg` | `assets/inbox-flow.svg`, and a line in `build.sh` if the SVG is single sourced from `docs/` like the others |
| `assets/inbox-social-preview.png` | `assets/inbox-social-preview.png` (rendered from `docs/tandem-inbox-social-preview.svg`) |
| `assets/inbox-flow.js` | `assets/inbox-flow.js` |
| `assets/inbox-flow-3d.js`, `assets/inbox-flow-views.js` | the same paths |
| `assets/vendor/three/` (Three.js r147 and its license) | `assets/vendor/three/` |

**Today:** the top bar of every page of Tandem's site (`index.html`, `how-it-works/index.html`,
`performance/index.html`, `problems/`, `privacy/`, `404.html`) lists *Quickstart, How it works,
Performance, Install, Design, Javadoc, GitHub*.

**Proposed:** one line in the `<nav>` of each of those pages, after *How it works*:

```html
<a href="/inbox/">Inbox</a>
```

and one row in the layout table of `site/README.md`:

```markdown
| `inbox/index.html`, `inbox/how-it-works/index.html` | The Tandem Inbox section: the consumer side, the whole chain animated in 2D and 3D (`assets/inbox-flow.js`, `assets/inbox-flow-3d.js` on the copy of Three.js in `assets/vendor/three/`, `assets/inbox-flow-views.js`) and a static diagram (`assets/inbox-flow.svg`). Copy, not documentation: it cites the Tandem Inbox guide. |
```

The privacy page says the site "runs no JavaScript at all". That is already not true with
`assets/message-flow.js`, and the section adds three scripts and a copy of Three.js, all served from the
site itself. Proposed: replace that sentence with *Its only JavaScript is the animated panels, served from
this domain; they store nothing and send nothing.* The rest of the page holds: no third party resource,
nothing stored on the device.

On the landing page of Tandem, one card in *Read on*:

```html
<div class="card">
  <h3><a href="/inbox/">Tandem Inbox</a></h3>
  <p>The consumer side: one number per aggregate turns at-least-once delivery into an effect applied exactly once.</p>
</div>
```

## 5. State and freeze `ce_id`

The mark relies on the `ce_id` of an aggregate being numeric and increasing in commit order, under
serialized writers ([HLD §2](HLD.md#2-event-identity)). Tandem states that `ce_id` is stable and is the
outbox row id; it does not say that it grows, and its attribute table says "globally unique" while its
guide says the identity is `(ce_source, ce_id)`. Three small edits.

**Applied** in Tandem's commit `4107423`, as proposed below; it ships with `1.0.0-rc.4`, not yet tagged. Tandem also
aligned the same "globally unique" wording in `docs/LLD-kafka.md` §6.

### 5.1 `docs/HLD-api-stability.md`

**Today:** section 2, the row *Published message*: "The CloudEvents envelope and the raw passthrough
envelope: record key, headers and their names, body".

**Proposed:** append to the row:

> ; for `ce_id` (and `tandem-id` on the raw envelope), that it is the outbox row id as a decimal integer
> and that, within one `ce_source`, the ids of one aggregate increase in commit order when its writers are
> serialized (`lockedWrite()`, a row lock, an explicit flush)

and, in the same section, one sentence among the delivery guarantees: "A change that makes the ids of an
aggregate stop increasing is breaking."

### 5.2 `docs/HLD-cloudevents.md`

**Today:** section 3, the row `id`: "required | outbox `id` | globally unique; supports consumer dedup".

**Proposed:**

> | `id` | required | outbox `id` | the outbox row id, a decimal integer. Unique within one `source`, not across sources: the identity of an event is `(source, id)`. Within an aggregate it increases in commit order when the writers are serialized. Supports consumer dedup, per event or as a high-water mark per aggregate |

### 5.3 `guide/consuming-events.md`

**Today:** section 2, *You can rely on*: "**`ce_id` is stable.** The same event carries the same `ce_id`
every time it is delivered, including after a relay restart and after an operator's replay."

**Proposed:** add a bullet:

```markdown
- **`ce_id` grows within an aggregate,** when the writes on that aggregate are serialized: with
  `lockedWrite()`, a row lock taken before the event is written, or an explicit flush on the aggregate
  root. Then a consumer can keep the highest `ce_id` it applied per aggregate and ignore any event that is
  not higher. If your writers are not serialized, do not rely on it: a later event can commit with a
  lower id.
```

Also a bullet under *Do not rely on*: "**`ce_id` surviving a restore.** After a restore of the database
from a backup, a failover that lost transactions, or a recreated outbox table, new events reuse ids.
Consumers that keep a mark per aggregate need to be told."

## 6. A replay marker, and a `lockedWrite()` marker

Both are open questions of [HLD §7](HLD.md#7-open-questions). They are additive headers; a consumer that
does not know them ignores them, which Tandem's rule of tolerant readers already requires.

**Files:** `docs/HLD-cloudevents.md` (the attribute mapping, section 3) and the relay's header mapping,
`docs/LLD-kafka.md` for the code that writes the `ce_*` headers; the replay counter is the `replays`
column of [Tandem's `HLD-admin-api.md`](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/docs/HLD-admin-api.md).

**Today:** the table lists `seq` (`ce_seq`, present only when the row carries a number) and the reserved
`logicalclock` and `causationid`; no attribute says that a row was replayed or that its writer was
serialized. A replay "leaves its trace on the row, via the `replays` counter", and a message built with
`lockedWrite()` makes the adapter take `pg_advisory_xact_lock` before its insert.

**Proposed rows**, following the naming of Tandem's other extensions (lowercase alphanumeric, `ce_`
prefix on the wire):

> | `replays` | extension (Tandem) | outbox `replays` counter | binary-mode header `ce_replays`. **Present only when the row was replayed at least once**, with the count as a decimal integer. Lets a consumer that keeps a high-water mark tell an operator's replay of an old event from a late event |
> | `lockedwrite` | extension (Tandem) | the write's `lockedWrite()` flag | binary-mode header `ce_lockedwrite`, value `true`. **Present only when the writer was serialized by Tandem's advisory lock.** Lets a consumer check the producer's precondition instead of taking it on trust |

The `lockedWrite()` flag has no column today; the marker needs one, nullable, in a new additive
changeset, or the flag stored in the existing row `headers`. That is the decision to take in Tandem; the
consumer only needs the header. The first row needs no schema change, the counter exists.

## 7. A header carrying the aggregate type

**Files:** `docs/HLD-cloudevents.md`, section 3 (attribute mapping), and the relay.

**Today:** `subject` is `aggregate_id`, "the entity the event is about", and `source` is "configured
(service/app URI), optionally per `aggregate_type`". The type of the aggregate is routed to a topic
(`TopicRouter`) but is not a header of the record.

**Why:** the key of a mark in Tandem Inbox is `(consumer, source, stream, aggregate_id)`, with the stream
(the topic) standing in for the type, since two aggregate types can share an id. A header would let the
type be part of the key regardless of the topic layout. This is a proposal only, with no use for it in
Tandem itself.

**Proposed row:**

> | `aggregatetype` | extension (Tandem) | outbox `aggregate_type` | binary-mode header `ce_aggregatetype`. The type of the aggregate `subject` identifies. Always present |

## 8. A Tandem Inbox skill in the same marketplace

**File:** `.claude-plugin/marketplace.json` of Tandem, once it exists
([`docs/HLD-adoption-skill.md`](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/docs/HLD-adoption-skill.md)
designs it, nothing is implemented yet).

**Today:** no such file; the adoption skill is designed as `plugins/tandem/`, with the repository as its own
marketplace.

**Proposed**, if decided ([decisions, LLD-release §10, item 5](decisions.md#lld-release-10) keeps Tandem
Inbox in its own marketplace until then): add a second entry to the `plugins` array that points at this
repository, with the entry's `source` in the form Claude Code's plugin documentation prescribes for a plugin that lives in a
subdirectory of another repository (a git source with a `path` of `plugins/tandem-inbox`). Check that form
against the documentation of the day before sending, since the plugin sits below the root of its repository.

```json
{
  "name": "tandem-inbox",
  "source": { "source": "git-subdir", "url": "https://github.com/alirux/tandem-inbox.git", "path": "plugins/tandem-inbox" },
  "description": "Adopt Tandem Inbox in a Kafka consumer: exactly-once effects with one high-water mark per aggregate.",
  "version": "1.0.0"
}
```

The version is pinned to a release of Tandem Inbox, and moved in the same change as each release of it. In
the documentation of the two projects, install commands then read `/plugin install tandem@<marketplace>`
and `/plugin install tandem-inbox@<marketplace>`. A shared marketplace also gives both skills a common
place to say which one handles the producer and which the consumer.

## 9. The inbox's commands in `tandem-cli`

**Files:** `apps/tandem-cli/` and `docs/LLD-cli.md` of Tandem.

**Today:** `tandem-cli` drives Tandem's Admin API only (`outbox`, `relay`); Tandem Inbox ships its own
`tandem-inbox-cli` ([HLD-admin §5](HLD-admin.md#5-the-cli)), built on the same layout, flags, output and exit codes,
because Tandem's repository is frozen during its release candidate.

**Proposed**, for when the projects share a repository (the monorepo of the recommendation in this project's
notes) or Tandem leaves its release candidate: an `inbox` resource in `tandem-cli`, with the commands of
`tandem-inbox-cli` under it (`tandem-cli inbox marks get`, ..., `tandem-cli inbox operations list`), a second
generated client from `admin-api.openapi.yaml` of Tandem Inbox, its base URL from `--inbox-base-url` or
`TANDEM_INBOX_ADMIN_URL`, and exit code 9 for `store-unavailable`. `tandem-inbox-cli` then stays for one minor
version, printing where its commands moved, and is retired. Until then nothing is shared but the conventions.

## 10. An id the producer can sign

To discuss with the maintainer before Tandem 1.0, not ready to apply: unlike the other sections, it changes
when an existing value is assigned, not only what is written about it.

**Files:** the write side (the insert of the outbox row, and `lockedWrite()`) and `docs/HLD-cloudevents.md`.

**Today:** `ce_id` is the outbox row id, an identity assigned by the insert. A producer that signs its events
(a signature carried as an extension, for example a detached JWS) signs before the insert, so the signature
cannot cover the id.

**Why:** a consumer that keeps a high-water mark trusts the id: a record with an id above the producer's
sequence, written by a bug, by hand or by another sender, raises the mark and makes every later event of
its aggregate look old ([HLD §3.6](HLD.md#36-limit-the-mark-trusts-the-ids-it-reads)). Only a signature
covering `(source, subject, id)` lets the consumer reject it before the mark is touched; a signature without
the id also lets a valid signed record be republished with a higher id and applied twice.

**Proposed:** an opt-in on the write side that draws the id from the outbox sequence before the insert
(`nextval`), inside the transaction and, for serialized writers, after the lock of `lockedWrite()`, then
writes the row with that id. The id stays numeric, increasing per aggregate under serialized writers, and
equal to the row id, so nothing changes on the wire or for the relay; a signing hook then sees the id. A
producer generated id of another form (a UUID, even version 7) would not serve: it is not increasing per
aggregate across producer instances.
