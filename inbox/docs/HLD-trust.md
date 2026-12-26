# Tandem Inbox: Trust and Personal Data

Status: draft. Direction only, not designed yet: each section becomes a design when its items of the
[backlog](backlog.md) are taken. Part of the [HLD](HLD.md).

What a consumer side library owes to applications whose events are signed or carry personal data. The
inbox never holds the payload ([HLD §4.1](HLD.md#41-the-api)): decrypting fields, checking schemas and
deciding what is personal stay with the application and its own libraries. The inbox answers for two
things only: the integrity of its own decision, and the personal data it stores itself.

## 1. Principles

- **Hooks in core, cryptography in adapters.** Core stays JDK only: it calls a port at the right point of
  `apply`; key management, JWS and the like live in an adapter module.
- **Nothing that weakens the mark is the default.** A rejection, a pseudonym or a redaction is opt-in or
  harmless to deduplication; deduplication only compares keys for equality and ids for order.
- **Bugs and human errors first.** The same defenses hold against a forgery, but the cases to design for are
  the misconfigured producer, the message written by hand and the mistyped operation.

## 2. What the inbox trusts

The mark trusts the ids it reads ([HLD §3.6](HLD.md#36-limit-the-mark-trusts-the-ids-it-reads)). Direction
for the verification of a producer's signature, after the cheaper defenses of the backlog (items 1, 2, 3, 5 and 6):

- **Verified before `advance`**, never after: a record that fails is rejected without touching the mark, and
  passed over like an unreadable record, never skipped (a skip writes in the marks, under a source nobody has verified).
- **The signature covers `(source, subject, id)`**, the identity and key of the mark. Without the id a signed
  record can be republished with a higher id and applied twice; Tandem's id is not signable today
  ([tandem-proposals §10](tandem-proposals.md#10-an-id-the-producer-can-sign)).
- **The key is chosen by `ce_source`**, so a producer cannot write marks under another's name.
- **The expected level comes from the consumer's configuration**, derived from the message's schema; a level
  carried in a header can raise it, never lower it. Otherwise removing the signature and declaring the level
  "unsigned" passes the check.
- **The outcome**: a rejection is counted, logged and optionally sent to a dead letter, with a policy like the
  one on ordering violations (`discard` or `fail`). Whether it is a new `Outcome` value or an exception of the
  envelope is a decision of [HLD-api-stability](HLD-api-stability.md).

## 3. Personal data the inbox holds

| Where | What may be personal | Retention today |
|---|---|---|
| `tandem_inbox_mark.aggregate_id` | The aggregate id, when the ordering key is a person, an email, a tax code | None: one row per aggregate ever seen |
| `tandem_inbox_operation` | The aggregate id, the operator's name, the free text reason | None |
| Logs, MDC, span attributes | The aggregate id; the exception's message in the failure log, which can quote the payload | The application's |
| Admin API, CLI, dashboard | The aggregate id | None |
| `tandem_inbox_message` (durable mode, increment 10) | The whole payload | To design |

The guide states this table for adopters, as Tandem's guide does for the outbox ([backlog](backlog.md),
item 7). Directions:

- **A keyed pseudonym of the aggregate id** in the marks and the operations: `HMAC-SHA256(secret, id)`, never a
  plain hash, which a dictionary of tax codes or emails reverses. Deduplication is unchanged; the mode and the
  key's id are recorded in `tandem_inbox_meta`, and a mismatch fails fast. The Admin API takes the id in clear
  and hashes it on the server. It is pseudonymization, not anonymization, while the secret exists. Encrypting
  the inbox's tables is not worth it: they hold metadata, and the database's encryption covers them.
- **The same pseudonym in observability**, a setting with `clear`, `hashed` and `omitted`; the exception's
  message out of the logs on request. The attribute keys stay frozen; only the form of the value changes.
- **Retention** of the marks ([HLD-data-model §5](HLD-data-model.md#5-open-questions)) and of the operations,
  or the pseudonym of their operator and reason after a period: storage limitation adds to the reasons of size.
- **The durable mode stores what it received**, still encrypted where the producer encrypted it, with a
  mandatory retention and a deletion by subject.

## 4. Erasure

When personal fields are encrypted with a key per subject and the key is destroyed (crypto-shredding), the
copies a consumer built from them still need an erasure event.

- **Seal**: applying the erasure event, the handler seals the aggregate in the same transaction, `inbox.seal(key)`:
  the mark goes to its maximum, a deliberate and recorded poisoning, so that any later or redelivered event of
  the aggregate is discarded; its id is replaced by its pseudonym. Deleting the mark would do the opposite: the
  next redelivery would recreate the data.
- **An event whose key is gone** fails to decrypt, and its retries end in a poison event. A recoverer that knows
  the exception its decryption library throws can perform a recorded skip with the reason `subject-erased`; the
  library still classifies no exception by itself ([HLD §4.1](HLD.md#41-the-api)).
- **Rebuilding a copy from an archive** of events: the erasure event must carry the ordering key of the events it
  erases, or it can be read before them and the data comes back. A guide chapter, not code.

## 5. Audit of the operations

A skip or a reset on an event that matters for an audit trail is itself a fact for it. Directions, cheapest
first: a hash chain on `tandem_inbox_operation` (each row carries the hash of the previous one), evidence of
tampering with no infrastructure; or each operation published as an event through the consumer's own outbox,
for the application's audit trail to keep. A second approver for the skip of such events is to evaluate.

## 6. Open questions

- The form of the signature and where it travels (a CloudEvents extension), to align with the producer side.
- The outcome of a rejection (§2).
- Whether the seal needs a value of its own instead of the maximum id, so that the Admin API shows it as a seal.
