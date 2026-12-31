# Tandem Inbox: Documentation and Adoption

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#10-documentation-and-adoption).

Four channels, each with one job: Javadoc for the API, the user guide for tasks, the site as a shop
window, the skill for integrating. None of them repeats another; each links to the source.

## 1. Javadoc

- Published with every module, as Tandem does: the javadoc jar comes back as soon as a module has a
  public type, and a javadoc error fails `check`.
- Tandem's Javadoc rules apply unchanged (`../AGENTS.md`, section Javadoc): every public type
  documented, no javadoc on self explanatory members, public constructors always documented, the
  kind of every public interface stated (SPI or provided), a pointer to the HLD or LLD section it
  implements.
- The README links each published module to its javadoc on javadoc.io.

## 2. User guide

- MkDocs Material in `guide/`, published on Read the Docs, separate from the design documents in
  `docs/`: the guide says how to do things, the HLD says what was decided.
- Same build rules as Tandem's guide: `fail_on_warning`, broken links and anchors fail the build, the
  output directory is not `site/`.
- Versioned with the releases. Each increment ships its chapter: a feature without its chapter is not
  done.

| Chapter | Increment |
|---|---|
| Getting started: plain Java, then Spring, then Quarkus | 1, 2; Quarkus later |
| Tandem and Tandem Inbox together: the whole chain on the examples ([HLD-examples §5](HLD-examples.md#5-documentation)) | 1, 2 |
| Prerequisites: serialized writers and ids that never go back on the producer, no partitions added under lag, one consumer per aggregate on RabbitMQ | 1; RabbitMQ later |
| The handler contract | 1 |
| Errors, poison events and unrecorded skips | 1, 2 |
| Recovery runbooks: redelivery, restore of either database, rebuild, reprocess, skip | 3 |
| The Admin API, the command line and its reference, generated from the command tree | 12 |
| Observability: metrics, alerts, traces | 4 |
| Configuration reference, generated from the configuration metadata | 2 |
| Stores | 1, 7 |
| Modes, RabbitMQ, Quarkus | Later |
| Troubleshooting and compatibility | 5 |

## 3. Site

- No site of its own. Tandem's site (`tandem.codingful.com`) presents one product, from the outbox to the
  inbox: the inbox has its page, `/inbox/`, and shares "How it works" and "Performance" with the outbox
  (HLD-monorepo §8).
- The inbox's page, its problem pages and the panels live in `site-section/` and go online with the inbox's
  first release; until then the README is the landing page.
- Tandem's rule holds: the site cites, it does not re-document.
- The site's "How it works" page opens with the whole chain animated, event by event (producer,
  outbox, relay, Kafka, inbox, consumer), with the failures a reader can trigger: a republished
  duplicate, transient and permanent errors in the relay, a poison event in the consumer and what an
  operator does about each. A leader change and a network cut behave differently, as in Tandem: the first is
  absorbed by the Kafka producer and only delays the event, the second uses up the relay's attempts and, if long,
  ends in `FAILED` rows that wait for a replay. The inbox shows one row per partition, processed in parallel and each in
  order, as with a listener concurrency of three. It is a self-contained custom element, `<tandem-inbox-flow>` in
  `assets/inbox-flow.js`, on the model of Tandem's `<tandem-message-flow>`: shadow DOM, the site's dark
  palette, no library. The static diagram of one record, on the consumer side, stays below it.
- The same chain also exists in 3D, `<tandem-inbox-flow-3d>` in `assets/inbox-flow-3d.js`, behind a 2D / 3D
  switch (`<tandem-inbox-flow-views>`, `assets/inbox-flow-views.js`); 3D is the default, 2D on a
  phone and where WebGL is missing. Past the inbox each partition becomes a track numbered with `ce_id`s and the mark of its aggregate is a flag on it: an event
  that lands past the flag is applied and moves it, one that lands at or behind it is a duplicate. It
  offers the failures and the operator's answers of the 2D panel, plus a human error: a test
  message the handler accepts, with an id the producer never wrote, which sends the flag far beyond the end
  of the track ([HLD §3.6](HLD.md#36-limit-the-mark-trusts-the-ids-it-reads)).
- The 3D panel uses Three.js, the one library of the section: a pinned release served from the site
  itself (`assets/vendor/three/`, with its license), loaded only when the 3D view is first shown. No third
  party resource, so the site's privacy statement holds.
- The README carries the same chain as a plain animated SVG (`docs/tandem-flow.svg`): events flowing,
  the partitions consumed in parallel and one duplicate dropped, no failure and no control, because GitHub renders an SVG image but runs
  no script.
- In the same change, Tandem's guide chapter on consuming events links to Tandem Inbox where it
  describes remembering processed events.

## 4. Adoption skill

- One skill, `tandem-inbox-adoption`, on the model of Tandem's `tandem-adoption`: a thin procedure
  written by hand, over references generated from the guide and committed, with a build check that
  fails when they are stale.
- It inspects the consumer (framework, listeners, store, existing deduplication, error handling),
  takes the guide's decisions from what it finds, writes the integration and a test that proves it.
- Decisions it surfaces rather than guesses: whether the producer serializes its writers; the
  framework defaults that skip silently (Spring Kafka's error handler, Quarkus' `ignore`, a requeue
  on RabbitMQ); the consumer name and the streams it reads; for a brownfield consumer, the cutover from
  an existing processed table.
- It never acts on a running system: no migration applied, no offset moved, no mark written.
- Shipped from this repository as a Claude Code plugin, with the library's version, first against the
  first release (increment 5).
- The producer side stays with Tandem's skill.

## 5. Open questions

- Seeding the marks from an existing processed table during a brownfield cutover: a skill step, or a
  library operation.
