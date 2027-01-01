# Tandem: Write-side SDKs for Other Languages

**Version:** 0.6  
**Status:** Accepted. The test vectors (§6) and the guide page (§7.2) are implemented, and so is the Go SDK
(§7.1), not yet released. Python and C# are not.  
**Companion to:** [HLD.md](../HLD.md) §1.3, §1.4, §3.2, §4.2, §4.3, §5;
[HLD-seq.md](../HLD-seq.md); [LLD-jdbc.md](../LLD-jdbc.md) §2;
[LLD-bucket-count-guard.md](../LLD-bucket-count-guard.md); [guide/relay-image.md](../../guide/relay-image.md);
[LLD-write-side-vectors.md](LLD-write-side-vectors.md); [LLD-go-sdk.md](LLD-go-sdk.md)

This note decides how a service written in a language other than Java writes to the Tandem outbox:
what the write contract is, how an implementation proves it honours it, which languages come first,
and what stays Java-only.

---

## 1. Summary

- Of everything Tandem runs, only the **write side** requires Java. The relay ships as a container
  image (`ghcr.io/alirux/tandem-relay`), the Admin API is HTTP, the CLI is a native binary. The write
  side is the INSERT into `tandem_outbox` that runs inside the application's own transaction, and it
  must run in the application's process and language.
- That INSERT is small and fully determined by data: a 64-bit FNV-1a hash, eight columns, two
  `seq` modes, a header map, and two optional statements (an advisory lock and a wakeup signal).
- Decided: the write side becomes a **published contract** of its own (§4), checked by
  **conformance vectors** that the Java implementation verifies in its own build (§6), and
  implemented by **zero-dependency SDKs** for **Go**, **Python** and **C#**, in that order (§7).
- Every other language writes the row itself, following a guide page that explains the statement and
  the bucket step by step and gives a table of values to check the result against (§7.2).
- A service in another language deploys the SDK in-process and the relay image beside it: the split
  topology of HLD §3.2, with no new runtime component.
- Out of scope: porting the relay or the Admin API, framework tiers in the style of the Spring
  modules, automatic trace capture, causal ordering, and MySQL until the engine port exists (§9).

---

## 2. Goals and non-goals

**Goals.**

- A service in another language gets the same guarantees as a Java service: the event commits or
  rolls back with the business change, events of one aggregate are published in write order, and the
  message on the wire is the same CloudEvent.
- **Mixed fleets are indistinguishable to the relay.** A Java writer and a Go writer may write to the
  same outbox, and to the same aggregate, and the relay, the Admin API and the CLI cannot tell their
  rows apart.
- The client footprint rule of HLD §1.3 holds in every language: an SDK depends on the language's
  standard database abstraction and standard library, and on nothing else.
- Adding a language is cheap and verifiable: the contract and its vectors are enough to write a new
  SDK without reading Java.

**Non-goals.**

- A relay, an embedded relay or an Admin API in another language. There is one relay
  implementation, and non-Java deployments run it as the image.
- Framework integrations (an equivalent of the template, annotation or application-event tiers).
  An SDK is a function call inside a transaction the caller already holds.
- Any change to the schema, the relay or the published message. The contract below is what the Java
  write side does, written down and made checkable. Where Java delegates a check to a library whose
  exact behaviour is not specified (the `dataschema` URI, §4.4), the contract states a rule that never
  accepts more than Java does, so a row an SDK writes is always one Java could have written.

---

## 3. Topology

```mermaid
flowchart LR
    subgraph other["Go, Python, C#, … service"]
        tx["BEGIN<br/>UPDATE orders (business change)<br/>tandem.Insert(tx, message)<br/>COMMIT"]
    end
    subgraph java["Java service (unchanged)"]
        jw["JdbcOutboxRepository.insert(message)"]
    end
    subgraph db["PostgreSQL"]
        outbox[("tandem_outbox")]
        meta[("tandem_meta")]
    end
    subgraph relay["tandem-relay image (standalone)"]
        workers["Relay workers"]
        admin["Admin API, probes, metrics"]
    end
    broker["Kafka"]

    tx -->|"INSERT, same transaction"| outbox
    meta -.->|"bucket_count, reconciled at construction"| tx
    jw -->|"INSERT, same transaction"| outbox
    outbox -->|"claim, mark DONE"| workers
    workers -->|publish| broker
    admin -.->|"read, replay, discard"| outbox
```

The relay image publishes to Kafka. Publishing to RabbitMQ takes a relay assembled in Java with
`tandem-rabbitmq`; the write side is the same.

The database is the only coordination point, as it already is between a Java write side and a
standalone relay (HLD §3.2). The SDK never talks to the relay, the broker or the Admin API.

---

## 4. The write contract

The contract is the set of rows a writer may produce in `tandem_outbox`, plus the statements it may
run around them. It is a subset of the schema contract of HLD §1.4 and evolves under the same rule:
additively only. A future column is optional or defaulted, so an SDK that does not know it keeps
producing valid rows (§8.3).

### 4.1 Columns

A writer names its columns explicitly, never relies on column position, and sets only these:

| Column | Writer supplies | Rule |
|---|---|---|
| `aggregate_id` | always | Non-blank, at most 255 characters (below). Hashed into `bucket` (§4.2). |
| `aggregate_type` | always | Non-blank, at most 255 characters (below). |
| `type` | optional | The CloudEvents `type`; at most 255 characters. `NULL` makes the relay fall back to `aggregate_type`, and so does a blank value. An SDK writes `NULL` for an empty one, so that a language whose strings cannot be null has one way to say "no type". |
| `bucket` | always | Computed by the writer (§4.2). |
| `seq` | always | See §4.3: bound to the caller's value, or to `NULL`. |
| `payload` | always | UTF-8 JSON text, cast to `jsonb` (§4.4). |
| `headers` | always | A JSON object of string to string, `{}` when empty (§4.4). |
| `correlation_id` | when present | Copy of `headers["correlation-id"]`, truncated (§4.4); `NULL` otherwise. |

Every other column (`id`, `status`, `locked_by`, `locked_until`, `attempts`, `last_error`,
`next_attempt_at`, `created_at`, `discard_reason`, `replays`, and any column added later) belongs to
the database defaults and to the relay. A writer never sets them.

**Lengths are counted in Unicode code points**, the unit in which PostgreSQL (and MySQL with
`utf8mb4`) bounds a `VARCHAR(255)`; every "characters" in this contract means code points. Counting
UTF-8 bytes or UTF-16 code units instead would refuse values the column accepts, and two SDKs
counting differently would disagree on the same message. The Java writer bounds a length itself in
three places, and all follow this rule: `AggregateId` limits the identifier to 255 code points,
`OutboxMessage` limits `aggregate_type` and `type` the same way, and the `correlation_id` copy keeps
the first 255 code points (§4.4). Counting UTF-16 code units there would refuse identifiers the
column accepts and could cut a character in half at the truncation point.

**Blank means made of whitespace only, and whitespace is a closed set**: the code points U+0009 to
U+000D, U+001C to U+0020, U+1680, U+2000 to U+2006, U+2008 to U+200A, U+2028, U+2029, U+205F and
U+3000. An empty value is blank. This is the set of Java's `Character.isWhitespace`, which
`String.isBlank()` applies. It is not Unicode's `White_Space` property, which most languages'
"trim" functions use: U+0085, U+00A0, U+2007 and U+202F are whitespace there and not here, and
U+001C to U+001F the reverse. A value made of U+00A0 alone is therefore not blank, and a writer
accepts it.

**Text is Unicode text.** `aggregate_id`, `aggregate_type`, `type` and every header name and value are
sequences of Unicode scalar values without U+0000, which PostgreSQL refuses in `text`. A writer whose
strings can hold anything else (bytes that are not UTF-8 in Go, unpaired surrogates in Java, C# and Python)
refuses such a value before computing the bucket, so that the failure names the field, instead of
surfacing as a database error or storing another value: an encoder that replaces what it cannot encode
would give two aggregates one identifier.

### 4.2 The bucket

```
h = 0xcbf29ce484222325                       // FNV-1a 64-bit offset basis
for each byte b of UTF-8(aggregate_id):
    h = h XOR b
    h = h * 0x100000001b3   (mod 2^64)       // FNV-1a 64-bit prime
bucket = floorMod(h read as a signed 64-bit two's-complement integer, bucket_count)
```

`floorMod` is the floor modulus: the result is always in `[0, bucket_count)` and has the sign of the
divisor. This is the definition the Java writer uses (`BucketHash`), and the bucket is baked into
every stored row for the life of the data, so the definition can never change.

**The trap every port must avoid.** Reducing the **unsigned** 64-bit value instead of the signed one
gives the same bucket whenever `bucket_count` is a power of two, and a different one otherwise. With
the default of 256 the two agree, so a port tested only at the default looks correct and silently
misroutes rows on a deployment configured with any other count. Example: `aggregate_id = "order-7"`
hashes to `0xdee47a9f34bede3b` (top bit set). At `bucket_count = 256` both reductions give `59`; at
`bucket_count = 100` the signed floor modulus gives **`43`**, the unsigned remainder gives `59`. The
conformance vectors (§6) therefore include non-power-of-two counts and hashes with the top bit set.

A misrouted row is not lost, but it lands in a bucket owned by the wrong worker, which breaks the
per-aggregate exclusivity the relay's ordering rests on (HLD §4.3) whenever a Java writer and the
port write the same aggregate.

### 4.3 The two `seq` modes

A message states exactly one mode; there is no default (HLD-seq §4.4). The mode decides what the
writer binds to `seq`:

| Mode | `seq` | Meaning |
|---|---|---|
| sequenced (`seq(n)`) | bound to the caller's value | The number the aggregate gave the event, increasing within the aggregate. |
| unsequenced | bound to SQL `NULL` | No number; consumers deduplicate on the event id. |

The column has no default, and Tandem never assigns a number (HLD-seq §4.5). The writer always binds
`seq`, so the statement states the mode it means; a mode is never inferred from whether a value
happens to be present.

Any signed 64-bit integer is a valid number, zero and negative ones included: neither the Java writer nor
the column bounds it, and a writer does not check it.

### 4.4 Payload and headers

- **`payload`** is the already-serialized event, sent as UTF-8 JSON text and cast to `jsonb`.
  An empty payload, or one that is not valid UTF-8, is refused by an SDK before any statement: the
  first is never JSON, and the second could be stored altered by a decoder that replaces what it cannot
  read. The Java writer refuses the second before any statement too, and leaves the first to PostgreSQL.
  Whether the text is JSON is left to PostgreSQL, which rejects anything that is not. It stores the parsed value, so what the relay
  publishes is semantically equal to what was written but not byte-identical. A `bytea` payload
  column is not supported ([LLD-jdbc.md](../LLD-jdbc.md) §1.2), by the Java writer or by the SDKs.
- **`headers`** is a JSON object of string to string, written as `{}` when empty, never `NULL`.
  These names are part of the contract. `causation_id` is only reserved
  ([HLD-causal-ordering.md](../HLD-causal-ordering.md) §0.1); the others are the constants of
  `TandemHeaders`:

  | Header | Read by the relay as |
  |---|---|
  | `content-type` | CloudEvents `datacontenttype` |
  | `dataschema` | CloudEvents `dataschema` |
  | `correlation-id` | passthrough header; also copied to the `correlation_id` column |
  | `traceparent`, `tracestate` | W3C Trace Context, passthrough |
  | `causation_id` | reserved; nothing writes it today |
  | `tandem-destination` | the topic the writer names for this row, since 1.1; never on the wire ([HLD-row-destination](../HLD-row-destination.md)) |

  An SDK offers a typed setter for `content-type`, as Java does; a value set through it overrides
  an entry of the same name in the caller's header map. An empty value counts as not set, and overrides
  nothing. `dataschema` is set as a header.
- **Header names and values** are any text (§4.1), the empty string included, as in Java; a value is
  never absent (`NULL`), only empty. The writer does not otherwise check them. A name is compared exactly,
  letter case included: `Content-Type` is not `content-type`, and passes through as any other header.
- **A header named like an attribute of the published event** is stored like any other, and the relay does
  not publish it, whether or not the event carries that attribute. The names are `ce_id`, `ce_source`,
  `ce_specversion`, `ce_type`, `ce_datacontenttype`, `ce_dataschema`, `ce_subject`, `ce_time`, `ce_seq` and
  `ce_partitionkey`. The prefix is compared as written, and the part after it in any letter case. Any other
  `ce_*` header is published ([LLD-kafka.md](../LLD-kafka.md) §3.3). A writer does not check
  these names.
- **`dataschema`**, when present, must be a URI the relay can build the CloudEvent with. A value it
  cannot parse would make every publication of the row fail, leaving the row `FAILED` and its
  aggregate blocked behind it, so the writer refuses it before any statement. The accepted values are
  the RFC 3986 `URI-reference` grammar, narrowed by four rules:
  - a scheme is followed by at least one character before the end or the `#` (`mailto:` and
    `x:#f` are refused);
  - an authority that is empty is followed by at least one character before the end or the `#`
    (`//` and `http://` are refused, `file:///schema.json` is accepted);
  - a host in brackets is an IPv6 address (the `IPvFuture` form is refused);
  - a port, when it has digits, is at most 65535 (`http://[::1]:99999999999/` is refused).

  That grammar accepts only ASCII, valid `%XX` escapes and at most one `#`, so it refuses, among
  others, `http://example.com/a b`, `http://example.com/{v}`, `C:\schemas\order.json` and a square
  bracket outside an IPv6 host (`http://example.com/[v1]`). A writer implements the grammar itself: the
  URL parser of its standard library usually accepts more. It is narrower than the Java writer's own check (`java.net.URI`), which also accepts some values outside
  RFC 3986, such as a non-ASCII path; an SDK refusing those is the safe direction, since every value
  it accepts is one the relay publishes. The empty string belongs to the grammar and is accepted; the
  relay treats it as no `dataschema`. The vectors pin the rule from both sides (§6).
- **`correlation_id`** repeats `headers["correlation-id"]` so the Admin API can search by it. The
  value usually comes from outside the application, so it is untrusted: the column copy is truncated
  to its first 255 code points (§4.1); the header keeps the full value. An empty value is present, and
  is copied as it is.

### 4.5 The statements

Every row, in either mode:

```sql
INSERT INTO tandem_outbox (aggregate_id, aggregate_type, type, bucket, seq,
                           payload, headers, correlation_id)
VALUES ($1, $2, $3, $4, $5, CAST($6 AS jsonb), CAST($7 AS jsonb), $8)
```

A batch may mix modes and runs the rows in the order given, so insert order, and with it commit order
within one transaction, is the order the caller supplied. An empty batch runs no statement: no insert,
no lock, no wakeup.

### 4.6 Serialising writers: `lockedWrite`

A message may ask for concurrent writers to the same aggregate to be serialised
(HLD-seq §4.2). The writer then runs, on the same connection and inside the caller's
transaction, before the insert:

```sql
SELECT pg_advisory_xact_lock(hashtext($1))   -- $1 = aggregate_id
```

- The lock key is computed **by this SQL expression, never in the SDK**. That is what makes a Java
  writer and a Go writer to the same aggregate wait for each other.
- In a batch, every lock the batch needs is taken **before any row is inserted**, once per distinct
  `aggregate_id`, in ascending order compared by **UTF-16 code units** (the Java order). It differs
  from the byte order of the UTF-8 text, and from code point order, as soon as an identifier holds a
  character above U+FFFF and another one in U+E000 to U+FFFF: `"😀"` sorts before `"\uE000"` in
  UTF-16 and after it in bytes. A writer must use this order even in a language whose strings compare
  otherwise: two writers taking the same locks in different orders deadlock, and although PostgreSQL
  detects the deadlock and aborts one transaction, an application sees it as a failure it did nothing
  to cause.
- The order holds within one call. An SDK cannot reorder locks across separate calls in one
  transaction: a caller that locks several aggregates that way takes them in this order itself, or
  passes the messages as one batch.
- The lock is released by the commit or rollback of the caller's transaction; there is no unlock
  statement.

### 4.7 The bucket count

`bucket` depends on `bucket_count`, which must equal the relay's and can never change after the first
deployment. The stored value lives in `tandem_meta` under the key `bucket_count`
(LLD-bucket-count-guard §5).

An SDK handles it exactly as the Java write side does:

- The count is an optional setting with the Java default, **256**, so a deployment that keeps the
  default configures nothing, in any language.
- It must be between 1 and **32767**, the bound the Java components apply because `bucket` is a
  `SMALLINT` column. A value outside the range is refused before the first statement: seeded, it would
  be stored for good, and no relay would start against it.
- When the SDK is constructed it runs the reconciliation the Java components run (`seedOrValidate`,
  LLD-bucket-count-guard §3.1): it seeds the configured value when none is stored, proceeds when the
  two are equal, and fails construction when they differ. The failure names both values and says that
  the stored one cannot change.
- Seeding leaves the start order free: on a new database a writer may start before any relay has
  run, as a Java writer can.

The check runs once, outside any caller transaction, on a connection of its own:

```sql
SELECT value FROM tandem_meta WHERE key = 'bucket_count'
INSERT INTO tandem_meta (key, value) VALUES ('bucket_count', $1) ON CONFLICT (key) DO NOTHING
```

The value is stored as decimal text. It is read ignoring surrounding whitespace, and a leading sign or leading
zeros do not make it another number (`0256` is 256). A stored value that is not an
integer is a configuration error, and so is one still missing after seeding; a failure of the check itself (no `tandem_meta` table, an unreachable
database) fails construction with an error whose cause is the driver's, under the rule of §4.9. After
seeding, the SDK reads the value again and reconciles
against what it finds there, so of two writers seeding a new database at the same moment with
different counts, the one that lost the insert fails instead of writing rows with its own count.

Because this check needs a connection outside any transaction, an SDK's constructor takes the
language's connection pool (in Go, the `*sql.DB`), while every insert takes the caller's transaction
(§5.1). In a language with no standard pool, or where construction cannot wait for I/O, its design names
what the SDK takes instead and the call that runs the check; no insert is possible before it has run.

**A writer is built once, at startup, and shared by the whole process.** Built per request it would read
`tandem_meta` at every request. The cost of this choice is that a writer cannot be built while the
database is unreachable; it is accepted, because a check left to the caller is one that can be forgotten.

The Java writer cannot read at construction, since its `DataSource` may only yield a
connection inside a caller transaction; its Spring tier runs the same guard on the underlying pool
before building it. The behaviour is the same; only where the check sits differs.

### 4.8 The optional wakeup

When the writer is configured with the wakeup, a setting chosen when the writer is built and not per
call (as in Java), it signals the relay once per insert call, after its rows and in the same
transaction, with the distinct buckets it wrote:

```sql
SELECT pg_notify('tandem_wakeup', bucket::text) FROM unnest($1::int[]) AS bucket
```

The channel name `tandem_wakeup` and the payload (one bucket number as decimal text) are part of the
contract. The signal only shortens latency for a relay running with the wakeup enabled; a relay that
is not listening finds the rows on its next poll. Like any statement in the transaction, a failing
notify fails the transaction.

### 4.9 Failures

| Condition | Detected by | SDK reports |
|---|---|---|
| Invalid message: blank `aggregate_id` or `aggregate_type` (§4.1), `aggregate_id`, `aggregate_type` or `type` over 255 characters, a value that is not Unicode text, a `dataschema` outside the grammar of §4.4, a payload missing, empty or not valid UTF-8, no `seq` mode or more than one | the SDK, before any statement; in a batch, for every message before the first | a validation error |
| `(aggregate_id, seq)` already exists | SQLSTATE `23505` | a duplicate-seq error |
| Payload that `jsonb` refuses | SQLSTATE `22P02` (not JSON), `22P05` (a `\u0000` escape), `22003` (a number out of range) | an insert error |
| Configured bucket count outside 1 to 32767 | construction, before any statement (§4.7) | a configuration error |
| Configured bucket count differs from the stored one, or the stored one is not an integer | construction (§4.7) | a configuration error |
| Any other database error | the driver | an insert error wrapping the driver's |

An error about a message (validation or insert) carries its `aggregate_type`, its `aggregate_id` and its
`seq` value, or `none` for an unsequenced message, each when the message has it. When a batch fails and
the SDK cannot tell which message was at fault, the error says so and gives the size of the batch
instead of naming one. A configuration error is about no message and names the bucket counts. No error
ever carries the payload or a header value (the logging rules apply to error text as they do to
`toString()`). An identifier is printed as it is, blank ones included, unless it holds a character that is not
printable, which is escaped.

**The driver's text stays out of the SDK's error text.** A driver may quote bound values in its
error, in the message or in detail fields (PostgreSQL's `DETAIL` names the duplicate key, and its
context of a JSON error quotes the payload), so an SDK error that rendered it would print event data
wherever an application logs the failure. The SDK's error states the SQLSTATE and the identifiers
above. Java withholds the driver's text from the cause it attaches. A language with an error chain
may keep the driver's error reachable through it (in Go, `errors.As`), so a caller who wants it takes
it knowingly, provided rendering the SDK's error never includes it.

---

## 5. SDK design rules

### 5.1 Join the caller's transaction; never own one

An SDK never begins, commits or rolls back. It executes on the transaction handle the caller passes,
because the atomicity of the business change and the event is the whole point of the pattern.

Where the language's type system can demand a transaction, the SDK demands it: the Go SDK takes a
`*sql.Tx`, so calling it outside a transaction does not compile. Where it cannot, the SDK checks
what the driver exposes (an autocommit flag, for example) and refuses a handle that would commit
each statement on its own.

### 5.2 Footprint

HLD §1.3 applied per language: the standard database abstraction and the standard library, and
nothing else. No Kafka client, no CloudEvents library, no tracing library, no JSON binding beyond the
standard one, no framework. Support for a popular native driver whose types the standard abstraction
does not cover is a separate, optional package of the same SDK, so a caller who does not use that
driver never downloads it.

| Language | Database abstraction | JSON | FNV-1a |
|---|---|---|---|
| Go | `database/sql` (`*sql.Tx`) | `encoding/json` | `hash/fnv` (`New64a`) |

Further rows are added by the design of each language (§7).

The first Go release supports `database/sql` only. An application using `pgx` through its
`database/sql` driver (`pgx/v5/stdlib`) uses the SDK as it is; one that holds a native `pgx.Tx`
waits for the optional `pgx` package. That package is released after the first version of the SDK and
before its 1.0.0: `pgx` used natively is common enough in Go that a stable SDK must serve it.

### 5.3 The same message model as Java

An SDK exposes the message the way `OutboxMessage` does, in the language's idiom: required
`aggregate_id`, `aggregate_type` and payload; optional `type`, `content-type` and headers; exactly one of the two `seq` modes, with no default and an error naming both when neither is
stated; an optional `lockedWrite`. Two SDKs presenting the same concepts under the same names
let documentation, examples and support answers carry over between languages.

### 5.4 No logging

An SDK does not log. It returns errors (§4.9) and leaves routing them to the application, which is
the same posture as the library, which ships no logging configuration ([HLD-logging.md](../HLD-logging.md)).

---

## 6. Conformance

The contract is checked, not described.

**Vectors.** A directory, `schema/write-side/`, holds machine-readable cases in JSON. It sits beside
`schema/postgres/` rather than inside it because the write contract is part of the schema contract
and its expected values do not depend on the engine: the same vectors serve every engine Tandem
supports, and an SDK's tests take both the schema to apply and the cases to check from `schema/`.
Only `schema/postgres/changelog/` is packaged into `tandem-jdbc`, so the vectors never reach a
published artifact.

- **bucket vectors:** the largest bucket count a writer accepts, and
  `(aggregate_id, bucket_count) → bucket`, covering ASCII, two-, three- and four-byte UTF-8 characters, a 255-character identifier, hashes with the top bit set, and bucket
  counts that are not powers of two (1, 7, 100, 1000, 32767) as well as the default 256;
- **row vectors:** a message, a bucket count and the expected stored row: `aggregate_id`,
  `aggregate_type`, `bucket`, `seq`, `type`, `headers` and `payload` compared as JSON, and `correlation_id`, including every
  `seq` mode, a truncated correlation id, and one whose 255th code point lies above U+FFFF;
- **rejection vectors:** messages an SDK must refuse before any statement, and rows the database
  must refuse (a duplicate `seq`, a non-JSON payload). The length unit of §4.1 is pinned from both
  sides: an `aggregate_id` of 255 code points that is longer than 255 in UTF-16 code units and in
  bytes is accepted, and one of 256 code points is refused. The blank rule is pinned on the code
  points where the whitespace sets of §4.1 differ, text that is not Unicode on raw bytes and on
  UTF-16 code units (in hex, since JSON cannot hold them), and an empty header name as accepted;
- **`dataschema` vectors:** values the grammar of §4.4 accepts and values it refuses, among them
  values `java.net.URI` accepts and the grammar refuses;
- **lock order vectors:** a batch of identifiers and the order its locks are taken in, with a pair on
  which UTF-16 and byte order disagree (§4.6);
- **envelope vectors:** a message and the CloudEvent the relay publishes for it, attributes and
  headers, without `id` and `time`, which differ on every publication.

The expected values are generated by the Java build through the mechanism of its reference files
(LLD-api-stability §8) and reviewed as a diff, and every change to a case is also reviewed against
this specification by someone who does not read the Java writer, so that a Java bug cannot become the
contract (LLD-write-side-vectors §6). A bucket vector never changes once committed: the
bucket is stored for the life of the data, so a diff there is a breaking change by definition.

**The Java build verifies them.** `tandem-jdbc`'s tests run every bucket vector through `BucketHash`,
every lock order vector through the writer's own ordering, and every `dataschema` value through the
writer's own check, failing on a value the grammar accepts and Java refuses; its integration tests
insert every row vector with `JdbcOutboxRepository` and compare the row read back; `tandem-kafka`'s
integration tests encode every envelope vector's stored row and compare the CloudEvent. The files,
their format and their generation are specified in [LLD-write-side-vectors.md](LLD-write-side-vectors.md). A change to the Java write side that alters the contract fails the build that made
it, so the vectors cannot drift from the reference implementation.

**Each SDK verifies them too**, in three layers:

1. the bucket and rejection vectors, as unit tests;
2. the row vectors, inserted into a real PostgreSQL built from `schema/postgres/tandem-baseline.sql`
   (the generated current schema) and, separately, from the schema at the SDK's declared floor (§8.3).
   The floor's schema is the files of `schema/postgres/changelog/` up to the floor's changeset, in the
   order of the master changelog and without the Liquibase directives: a released file never changes, so
   they always give the schema of that release;
3. one end-to-end test: the SDK writes, the latest released `tandem-relay` image publishes to Kafka,
   and the test checks that the CloudEvent it reads is the one the envelope vector expects, the one the
   same message produces when written by Java. The vector carries that expectation as data, so an
   SDK's CI needs no JVM. The latest release, not a pinned one, because it is what an adopter runs. A contract
   change ships in a library release first and reaches the image after it, so an SDK adopts the change
   once the image carrying it is out. For the same reason a case that needs a relay feature not yet in a
   released image enters the envelope vectors after that image, not with the feature.

An SDK is conformant when all three pass. That is also the acceptance bar for a contributed one (§7).

---

## 7. Languages

### 7.1 SDKs: Go, Python, C#

Tandem ships an SDK for three languages, chosen because they are widely used for backend services. They
are built in this order, each released before the next starts:

| Order | Language | Transaction handle to join | Left to its own design |
|---|---|---|---|
| 1 | Go | `*sql.Tx` (§5.1) | module layout, API, CI and release |
| 2 | Python | the open transaction of the caller's connection | which drivers, synchronous and asynchronous; how a connection in autocommit is refused |
| 3 | C# | `DbTransaction` of ADO.NET, which Npgsql implements and EF Core exposes | package split, target frameworks, asynchronous API |

**Why Go first.** The repository already builds, tests and releases Go (`tandem-cli`), so CI and release
tooling exist; Go is a common language for services that run on PostgreSQL and Kafka; and its standard
library covers the whole writer, including FNV-1a.

**The Go SDK validates the contract.** It is the first writer built from this document and the vectors
instead of from the Java code, so it is what shows whether they are complete. The contract, the vectors
and the Go SDK are developed together, and the vectors are final when the Go SDK passes the three
layers of §6. A question the Go SDK can answer only by reading the Java writer is a gap in this
document or in the vectors, and is closed there. Python and C# start from the
contract so validated, and a gap found this way is corrected in the guide page of §7.2 too.

**Python and C# get a short design of their own** (driver abstraction, transaction handle, package
name and registry, release workflow) before any code. They take the contract and the vectors as they
are: a point where a language cannot follow the contract is resolved in this document, not in its SDK.

**Each SDK has a page of its own in the user guide**, published with its first release: installing it,
the first event, the errors it returns, its versions and its schema floor. Until then the guide does not
mention the SDK.

**Contributed SDKs** are accepted on conformance: the vectors and the end-to-end test of §6 pass, the
footprint rule of §5.2 holds, and the README states who maintains it. Because the contract only grows
additively, an SDK that nobody updates keeps producing valid rows against newer releases of Tandem;
it lacks newer optional features, and it never breaks. A stale SDK therefore never blocks a library
release.

### 7.2 Every other language: the statement, explained

A language without an SDK is served by documentation. A page of the user guide,
`guide/other-languages.md`, takes a reader who has never seen Tandem's code from the business
transaction to a published event:

1. the INSERT of §4.5, with what goes in each column and which columns to leave alone;
2. the bucket (§4.2), as pseudocode and as code ready to copy in TypeScript, Rust, Ruby and
   Elixir, with a table of values to check an implementation against;
3. the bucket count: read it from `tandem_meta`, and stop when it differs from the configured one
   (§4.7);
4. the two `seq` modes and when to use each (§4.3);
5. what to refuse before the INSERT (§4.9), and what happens to the aggregate otherwise;
6. the optional parts: the lock for concurrent writers (§4.6), with a warning on the UTF-16 order for a
   transaction that locks several aggregates, and the wakeup (§4.8);
7. a complete example in SQL, the business change and the event in one transaction, and how to see the event
   published by the relay image.

The page describes the contract and never adds to it; where the two differ, this document is right.
The values of its table are cases of `schema/write-side/bucket.json`. CI takes the bucket functions out of
the page and runs them on every case of that file, so what a reader copies is what was checked.

Another language joins the page with two things: its bucket function and its run in CI. The INSERT is
plain SQL, the same for all.

A further SDK is started by an issue describing a real use case, or contributed under the rule of
§7.1.

---

## 8. Repository layout, versioning and releases

### 8.1 Layout

SDKs live in this repository, one directory per language under a new role directory, `sdks/`
(`sdks/go/`, …), plural like the existing `libs/`, `apps/`, `examples/` and `tools/`, and outside the
Gradle build like `apps/tandem-cli/`. The role is added to the role directories AGENTS.md lists. The
conformance vectors live in `schema/write-side/` (§6). Keeping the contract, its Java reference and
every SDK in one repository is what lets a single change move all three and lets one CI run verify
them together.

An SDK is registered like the other independently versioned modules: in the project layout of
`.github/CONTRIBUTING.md`, in `THIRD-PARTY-NOTICES.md` (stating that it carries no third-party
dependency), and in the README. It is not a Gradle module, so it stays out of `settings.gradle.kts`,
the BOM and the JaCoCo aggregation; its coverage is uploaded to Codecov by its own CI job, as the
CLI's is.

### 8.2 Go module and tags

- Module path: `tandem.codingful.com/sdks/go`. The import path is the module's identity, written in
  every import of every caller, so it is not tied to the repository's name or host: renaming or moving
  the repository would otherwise be a breaking change of the SDK. `tandem.codingful.com` answers
  `go get` with a `go-import` meta tag whose prefix is the host, `tandem.codingful.com`, and which points
  at the repository. The tag is served at the module's path, at the path of each of its packages **and on
  the site's home page**: when the prefix is shorter than the path asked for, Go also fetches the prefix
  and refuses the import unless both pages carry the same tag. A prefix equal to the module's path is
  not used, because without the subdirectory field that Go reads only from 1.25 it would mean that the
  module sits at the root of the repository. Those pages are part of the contract and stay reachable,
  like the problem type pages the site already serves. The path below the host mirrors the module's
  directory in the repository, which keeps the tag form below.
- Versions are tags of the form `sdks/go/vX.Y.Z`, the form Go requires for a module in a subdirectory.
  They do not match the library's `v*` release trigger, the CLI's `cli-v*` or the relay's `relay-v*`,
  so no release path fires on another's tag.
- A major version from 2 upward requires the `/v2` suffix in the module path, or the Go module proxy
  refuses the version outright. The SDK therefore stays on major 1 for as long as possible, and the
  first `v2` tag ships in the same change as the path suffix.

### 8.3 Versioning

Every SDK is versioned independently of the library, with semantic versioning, like `tandem-cli` and
`tandem-rabbitmq`. Its compatibility contract has two parts:

- **its own API** in its language;
- **its schema floor:** the oldest Tandem schema it can write to, stated as a changeset and the
  library release that first shipped it. For an SDK written against today's contract the floor is
  `v6-drop-managed-seq` (first released in library 1.0.0): before it, `seq_source` is required and the
  `seq` default draws a number for an INSERT that leaves it out.

Raising the floor is a minor version of the SDK, never a patch, and the release notes state the floor
of every release. Within a major version a newer schema never breaks an SDK, by the additive rule of HLD §1.4.

---

## 9. What stays Java-only, and why

- **The relay, embedded or standalone.** Sharding, leases, ordering detection and the broker adapters
  are the hard part of Tandem and the part that benefits most from a single implementation. It ships
  as an image; a non-Java service runs it beside itself.
- **Framework tiers.** The Spring tiers exist because Spring is the dominant way to write a Java
  service. No equivalent exists across the other languages, and an SDK that is a function call inside
  the caller's transaction serves every framework of its language at once (HLD §1.1).
- **Automatic trace capture.** The Java writer can read the current OpenTelemetry context
  ([HLD-tracing.md](../HLD-tracing.md)). An SDK's first version leaves `traceparent`, `tracestate` and `correlation-id` to the
  caller, who sets them as headers; automatic capture is a later, optional package of the SDK, since
  it needs the language's OpenTelemetry library.
- **Causal ordering.** It is designed but not built in Java either (HLD §9). It reaches an SDK after
  it ships in Java, as an additive change to the contract.
- **MySQL.** The contract in §4 is PostgreSQL's. When the MySQL port exists, the contract gains an
  engine section (its JSON type, its lock function, no `pg_notify`), the vectors gain a MySQL run, and
  each SDK adds the engine.

---

## 10. Rejected alternatives

- **Publish the contract, ship no SDKs.** Rejected because the contract has sharp edges that fail
  silently: a mode inferred from whether a value is present (§4.3), an unsigned bucket reduction (§4.2), a
  bucket count used without being reconciled with the stored one (§4.7). Every adopter would meet them
  alone. The contract is still published, for languages that have no SDK yet, and the SDK is the
  recommended path wherever one exists.
- **A database function (`tandem_insert(...)`) that computes the bucket in SQL**, so that any language
  needs only a SQL call. Rejected: PostgreSQL's `bigint` raises an error on overflow instead of
  wrapping, so FNV-1a 64 would have to run in `numeric` arithmetic modulo 2^64, byte by byte; MySQL
  would need a second implementation; and the function would be a new schema object to version and
  grant. Computing the bucket in application code is what keeps the stored value independent of the
  engine and its version (HLD §4.3).
- **The relay computes the bucket** of rows written without one, so that a plain INSERT is enough in any
  language. Rejected: it makes `bucket` nullable, costs an extra `UPDATE` per row and a longer wait
  before publication, and leaves rows undelivered when the relay does not have the step enabled. The
  SDKs compute the bucket for the most used languages, and in any other the hash is a few lines (§7.2).
- **A write service over HTTP or gRPC.** Rejected: the event would commit in a different transaction
  from the business change, which is the double write the pattern exists to remove (HLD §2.1).
- **One native core bound into every language (FFI).** Rejected: a native build per platform, binary
  artifacts in every registry, and an install that is no longer plain source, to share logic of a few
  hundred lines that is cheaper to write than to bind.
- **One repository per SDK.** Rejected: a contract change, its Java reference and the SDKs would move
  in separate changes, and nothing would run the vectors against Java and every SDK in the same build.

---

## 11. Open points

- **Python drivers.** Python's DB-API leaves the placeholder style to each driver, and some widely used
  drivers are not DB-API at all. Which ones the SDK supports is decided in its own design (§7.1).
- **What the constructor takes in Python and C#.** Python has no standard connection pool, and ADO.NET's
  `DbDataSource` exists only from .NET 7. Each design decides it under the rule of §4.7.
