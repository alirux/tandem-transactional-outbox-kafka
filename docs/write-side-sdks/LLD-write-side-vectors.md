# Tandem: Write-side Test Vectors (LLD)

**Version:** 0.4  
**Status:** Implemented: the files, the Java tests that render them and the check of the guide page. The Go SDK
reads them all; the Python and C# ones do not exist yet.  
**Companion to:** [HLD-write-side-sdks.md](HLD-write-side-sdks.md) §4, §6;
[LLD-api-stability.md](../LLD-api-stability.md) §8

The test vectors are the write contract of HLD-write-side-sdks §4 written as data: inputs and the
results every writer must reproduce, in files any language can read. This document fixes where they
live, their format, what each file holds, how the Java build generates and verifies them, and how an
SDK reads them.

---

## 1. Summary

- The vectors are JSON files in `schema/write-side/`, outside every Gradle module and every published
  artifact.
- **Java generates them.** Each file belongs to one Java test, which holds the inputs in code, runs
  them through the Java writer, and renders the whole file, inputs and results. The test compares the
  rendering with the committed file; with `-PupdateReferenceFiles` it rewrites the file instead, as
  for the reference files of LLD-api-stability §8.1. Review judges the diff.
- **Reviewed against the specification, not against Java.** Every change to a case goes through a
  review that derives the expected results from the HLD and the standards it cites without reading the
  Java writer (§6), so a Java bug cannot become the contract unnoticed.
- **Every SDK verifies them.** It reads the files, runs each case through its own code, and compares.
  It never writes them.
- Two inputs no Java string can hold, or Java does not compute, are written by hand inside the Java
  test: byte sequences that are not UTF-8 (§4.4) and the verdicts of the `dataschema` grammar
  (§4.5). Java checks what it can about them.

---

## 2. Location

`schema/write-side/`, beside `schema/postgres/`, because the write contract is part of the schema
contract and its expected values do not depend on the engine (HLD-write-side-sdks §6). Only
`schema/postgres/changelog/` is packaged into `tandem-jdbc`, so no vector reaches a published
artifact. An SDK in this repository reads them by a path relative to the repository root.

| File | Rendered by | Test task |
|---|---|---|
| `bucket.json` | `BucketVectorsTest`, `tandem-jdbc` | `test` |
| `lock-order.json` | `LockOrderVectorsTest`, `tandem-jdbc` | `test` |
| `not-unicode.json` | `NotUnicodeVectorsTest`, `tandem-jdbc` | `test` |
| `dataschema.json` | `DataSchemaVectorsTest`, `tandem-jdbc` | `test` |
| `rejections.json` | `RejectionVectorsIT`, `tandem-jdbc` | `integrationTest` |
| `rows.json` | `RowVectorsIT`, `tandem-jdbc` | `integrationTest` |
| `database-rejections.json` | `DatabaseRejectionVectorsIT`, `tandem-jdbc` | `integrationTest` |
| `envelope.json` | `EnvelopeVectorsIT`, `tandem-kafka` | `integrationTest` |

Every file but the envelope belongs to `tandem-jdbc`: it holds the writer (`JdbcOutboxRepository`),
the lock order and the `dataschema` check, and its tests reach `BucketHash` through `tandem-core`.
Rendering the bucket vectors in `tandem-core` would give that module's tests a dependency on
`tandem-test`, which brings the JDBC and Kafka adapters with it, for one file.

---

## 3. Format

### 3.1 The file

A file is one JSON object, UTF-8, LF line endings, a final newline:

```json
{"comment": "Rendered by BucketVectorsTest; regenerate with ./gradlew :tandem-jdbc:test -PupdateReferenceFiles",
 "cases": [
  {"name": "top-bit-set-count-256", "aggregate_id": "order-7", "bucket_count": 256, "hash": "dee47a9f34bede3b", "bucket": 59},
  {"name": "top-bit-set-count-100", "aggregate_id": "order-7", "bucket_count": 100, "hash": "dee47a9f34bede3b", "bucket": 43}
 ]}
```

- **`comment`** names the rendering test and the regeneration command, the role the first comment
  line plays in a reference file, since JSON has no comments.
- **One case per line**, so a diff shows each case that changed and nothing else.
- **`name`** identifies a case: kebab-case, unique in its file, stable. An SDK's test reports a
  failure by it, and a case keeps its name for as long as it exists.
- **Keys** are snake_case and follow the contract's column names where a column exists. Their order is
  fixed by the renderer, for stable diffs; a reader does not depend on it.
- **Escapes.** A string writes `"`, `\` and the code points below U+0020 escaped, as JSON requires, and
  also every code point of either whitespace set of HLD-write-side-sdks §4.1 (U+0085, U+00A0, U+1680,
  U+2000 to U+200A, U+2028, U+2029, U+202F, U+205F, U+3000), of the private use area (U+E000 to
  U+F8FF) and of the combining marks (U+0300 to U+036F), and U+007F and U+FEFF, so that a character with
  no form of its own shows in a diff. Everything else is written as
  UTF-8, characters above U+FFFF included.
- Additional top-level keys hold what all cases of a file share (the largest count of
  `bucket.json`, the relay settings of `envelope.json`, the base message of `not-unicode.json`).

### 3.2 The message

The files that take a message as input write it the same way:

```json
{"aggregate_id": "order-7", "aggregate_type": "Order", "type": "OrderPlaced",
 "seq": {"mode": "application", "value": 3}, "locked_write": false,
 "content_type": "application/json", "headers": {"x-tenant": "acme"}, "payload": "{\"total\":10}"}
```

| Key | Presence | Meaning |
|---|---|---|
| `aggregate_id`, `aggregate_type` | always | as in HLD-write-side-sdks §4.1 |
| `type` | optional | absent means no event type |
| `seq` | always | `{"mode": "application", "value": n}` or `{"mode": "none"}` (HLD-write-side-sdks §4.3). Only a rejection case writes `null` (no mode stated) or an array of modes (more than one stated) |
| `locked_write` | always | `true` when the message asks for the advisory lock (HLD-write-side-sdks §4.6) |
| `content_type` | optional | the typed setter; it overrides a `content-type` entry of `headers` |
| `headers` | always | an object of string to string, `{}` when empty; names in insertion order |
| `payload` | always | the serialized event, as a JSON string holding its UTF-8 text. Only a rejection case writes `null` (no payload) or `""` (an empty one) |

### 3.3 Reading rules for an SDK

- **Ignore unknown keys** at the top level and in a case. A file grows additively (§7): a key added
  for a new optional feature must not fail an SDK that does not know the feature.
- **Skip a case whose `message` holds a key the SDK does not know**, and report it as skipped. Such a
  key is an input the SDK cannot send, so running the case without it would compare a different
  message with the expected result.
- Compare `headers` and payloads **as JSON values**, never as text: PostgreSQL's `jsonb` reorders keys
  and normalizes spacing.
- Run every case, and report each failure by file and `name`.

---

## 4. The files

### 4.1 `bucket.json`

Top level: `max_bucket_count`, the largest count a writer accepts (32767, HLD-write-side-sdks §4.7),
rendered from `RelayConfig.MAX_BUCKET_COUNT`. An SDK's test checks that its writer accepts that count
and refuses the next one, and 0. Case: `aggregate_id`, `bucket_count`, `hash` (FNV-1a 64 of the UTF-8 bytes, 16 lowercase hexadecimal
digits, unsigned), `bucket`.

The hash is there so that a port that gets the bucket wrong can tell whether its hash or its reduction
is wrong (HLD-write-side-sdks §4.2). The cases cross identifiers (ASCII, two-, three- and four-byte
UTF-8 characters, an identifier of 255 code points, one whose hash has the top bit set, one whose
hash has it clear, and `foobar`, whose hash is among the published FNV-1a 64 values) with bucket counts
(1, 7, 100, 256, 1000, 32767). They hold every value of the table in `guide/other-languages.md` §3.2. Java computes `bucket` with
`BucketHash.bucketFor` and `hash` with the same FNV-1a loop the test writes out, checked against a
published FNV-1a 64 test value.

**A case of this file never changes once committed.** The bucket is stored for the life of the data,
so a changed line is a broken contract, whatever its review says. The test enforces it beyond the
diff: it holds the committed cases' buckets as literals too, so a change to `BucketHash` fails even in
update mode.

### 4.2 `lock-order.json`

Case: `messages` (each an `aggregate_id` and its `locked_write`, not a whole message of §3.2), `lock_order`
(the identifiers whose lock the writer takes, in the order it takes them).

It pins three rules of HLD-write-side-sdks §4.6 together: only `locked_write` messages lock, each
identifier is locked once, and the order compares UTF-16 code units. One case puts `"😀"` against
`"\uE000"` and `"Ａ"`, where UTF-16 and byte order disagree. Java computes `lock_order` with the
writer's own ordering, which this design extracts from `JdbcOutboxRepository` into a package-private
static method so the test calls the code the writer runs.

### 4.3 `rejections.json`

Case: `message`, `field` (the field that makes it invalid: `aggregate_id`, `aggregate_type`, `type`,
`content_type`, `seq`, `payload`, `dataschema` or `headers`), `java` (where the Java writer refuses it: `build`, when
the message is built, or `insert`, when the insert runs).

Every case is refused by an SDK **before any statement**. `java` records where Java refuses it, which
is not always that early: Java refuses U+0000 only when the insert runs, in the driver or the database,
and an SDK refuses it at validation. The test asserts that Java refuses every case somewhere, so no case
can claim a rejection the reference implementation does not make. It runs against PostgreSQL for that reason.
Each case is one valid message with a single field made invalid, and the test checks that the message is
accepted as it is, so what is refused is the field the case names.

The cases cover the blank rule on each code point where the two whitespace sets differ (a value made
only of U+00A0 is accepted, so it is a row vector, §4.6, not a rejection), the length bound at 256
code points for each bounded field, U+0000 in each text field, a missing payload and an empty one, no `seq` mode and two
modes, and an invalid `dataschema`.

### 4.4 `not-unicode.json`

Top level: `base_message`, a valid message with one header. Case: `field` (`aggregate_id`, `aggregate_type`,
`type`, `content_type`, `payload`, or `header_name` and `header_value` for the name and the value of that
header) and what replaces the field's whole value, in hexadecimal: `bytes`, or `utf16`, four digits for each
UTF-16 code unit. An SDK runs the form its language's strings can hold (`bytes` in Go, `utf16` in C# and
Python, where a string holds unpaired surrogates) and `payload` always, which is bytes in every language.
The ill-formed sequence follows valid characters, and a `payload` is JSON in shape around it, so a writer
that replaced what it cannot read would store the row.

These inputs cannot be JSON strings, which hold only valid Unicode. The `bytes` cases are written by
hand in the test, and Java checks that each `bytes` value fails to decode as UTF-8 with a reporting
decoder. A `payload` case, which Java receives as bytes, also goes through `JdbcOutboxRepository`, which
must refuse it, and so does every `utf16` case. The `bytes` cases: a lone continuation byte, a truncated
multi-byte sequence, an overlong encoding of each length, a byte UTF-8 never uses, an encoded surrogate
(`ed a0 80`), an encoded surrogate pair (`ed a0 bd ed b8 80`, what converting UTF-16 one unit at a time gives),
and a value above U+10FFFF. The `utf16` ones: a high surrogate alone, in the middle
and at the end of the text (what cutting a string inside a character leaves), a low one alone, a pair
in reverse order, a high one before a whole pair, and a low one after a whole pair. The first and the last unit
of each range (U+D800, U+DBFF, U+DC00, U+DFFF), alone, are cases of `aggregate_id` only: they try the limits of
the check, and the other cases already try that every field goes through it.

### 4.5 `dataschema.json`

Case: `value`, `grammar` (`accept` or `refuse`: the verdict of the grammar of HLD-write-side-sdks
§4.4), `java` (`accept` or `refuse`: the verdict of `java.net.URI`, which the Java writer applies).

`grammar` is written by hand in the test: Java does not implement the grammar, and implementing it in
test code would make the test check itself. `java` is computed through the writer's own check. The test
fails on any case with `grammar` `accept` and `java` `refuse`, the one combination the contract forbids
(a row an SDK writes that the relay cannot publish). The cases include each example of the HLD, the 16
values of the proof of concept that `net/url` accepts and Java refuses, values Java accepts that
the grammar refuses (a non-ASCII path, a non-numeric port), and values a check built on a URL parser
tends to let through although Java refuses them (`x:#f`, `a[b`, `http://h/[x]`). The port bound is
pinned on both sides, 65535 and 65536, and on an IPv6 host with a port too long for an integer, which
Java refuses there and accepts on a named host. A port is bounded by its value, so one with leading zeros is
accepted however long it is. The empty string is an accepted case. Each rule is broken in every component it
governs (an escape, a space or a non-ASCII character in the query, the fragment and the authority as well as in
the path), since a hand-written check often treats the components apart. An escape is refused in the scheme, where
no rule allows one, and an empty query after an empty authority (`http://?`) is accepted, because the `?` is
the character the authority needs after it, whatever follows.

Beyond the committed cases, a unit test generates values from the grammar's own symbols with a fixed
seed, long runs of digits in the port included, keeps those a regular expression of the grammar accepts, and fails if Java refuses one. It looks
for a gap between the grammar and Java that no case names; it never produces a `grammar` verdict of the
file, which stays written by hand. The same test checks that the expression agrees with every verdict of the
file, since one narrower than the grammar would hide a gap.

An SDK checks `grammar` only; `java` is there for the reader.

### 4.6 `rows.json`

Case: `bucket_count`, `message`, `row`, the row read back: `aggregate_id`, `aggregate_type`, `bucket`, `seq` (a number, or `null`),
`type`, `headers` (an object), `correlation_id`, `payload` (a string holding the text PostgreSQL returns for the
`jsonb` value, compared as JSON).

No case holds an empty `type`: Java stores it as it is, an SDK writes no value (HLD-write-side-sdks §4.1),
and what the relay publishes is the same.

Java inserts each message with `JdbcOutboxRepository` into the schema of
`schema/postgres/tandem-baseline.sql`, in a transaction it rolls back, and reads the row by named
columns. The cases: each `seq` mode, with and without `type`, 0 and the largest `seq`, -1 and the smallest `seq`, a bucket count that is
not a power of two, `content_type` overriding a header, an empty header map, an empty header name
(HLD-write-side-sdks §4.4) and value, a value made only of each code point that is whitespace in Unicode's set
and not in the contract's (U+0085, U+00A0, U+2007, U+202F), an `aggregate_id`, an `aggregate_type` and a `type`
of 255 code points longer than 255 UTF-16 code units, the `correlation_id` copy untruncated, truncated, and
truncated where the 255th code point lies above U+FFFF, and a payload whose text `jsonb` rewrites. An
identifier and a type with surrounding spaces, and with a decomposed character, are stored as given, and a
header whose name differs from a contract name in letter case only is a header like any other. So is one named
like an attribute of the published event (`ce_id`, `ce_Seq`) or with its prefix only (`ce_tenant`).

`seq` is a JSON number over the whole signed 64-bit range, as in `message`. A reader parses it as an integer: a
parser that turns every number into a double (`JSON.parse` in JavaScript, Go's `encoding/json` into an `any`)
changes the largest one, and an SDK in such a language reads the file with one that keeps integers exact.

### 4.7 `database-rejections.json`

Case: `messages`, inserted in order in one transaction, `failing` (the index of the message the
database refuses), `sqlstate`.

The rows the database refuses even from a correct writer: a duplicate `(aggregate_id, seq)` (`23505`),
a payload that is not JSON (`22P02`), one holding a `\u0000` escape (`22P05`), and one with a number out of
range (`22003`). Java reads the
SQLSTATE from the exception the writer throws, which keeps it although it withholds the driver's text (HLD-write-side-sdks §4.9).

### 4.8 `envelope.json`

Top level: `relay`, the settings the published event depends on: `source`, `default_content_type`,
`default_data_schema` (`null`: none), `topic_router` (`kebab-with-suffix`) and `topic_suffix` (`-topic`). Case:
`message`, `published`: `topic`, `key`, `headers` (an object, without `ce_id` and `ce_time`, which
change on every publication), `body` (a string holding the published text, compared as JSON).

Java inserts the message with `JdbcOutboxRepository`, reads the row back as the relay reads it, and
encodes it with `KafkaMessageEncoder.cloudEvents` under the `relay` settings. The broker adds nothing
to a record, which `KafkaRelayIT` already pins, so the test stops at the encoded record. The row goes
through PostgreSQL because the body the relay publishes is the payload as `jsonb` returns it.

Three cases carry a caller header under the `ce_` prefix: `ce_id`, `ce_Seq` on an unsequenced message, and
`ce_tenant`. Only the last is in `published`. The file leaves `ce_id` out of every case, so it cannot show that the
caller's was dropped: the Java test checks that `ce_id` is published once and is not the caller's value, and
an end-to-end test checks the same on the event it consumes.

A case that needs a relay feature not yet in a released image is added after that image is out
(HLD-write-side-sdks §6): the file is rendered from the working tree, while an SDK checks it against the
latest released image.

An SDK's end-to-end test (HLD-write-side-sdks §6, layer 3) starts the relay image with the `relay`
settings, writes each case's message, consumes the event, and compares it with `published`.

---

## 5. Generation and verification in the build

- **Renderer.** A test fixture of `tandem-test`, `VectorFile`, beside `ReferenceFile`, renders a file
  from a list of cases (each a list of key and value pairs) under the rules of §3.1, and compares or
  writes it through `ReferenceFile`.
- **Input message.** `VectorMessage`, beside it, holds the message of a case as plain values and gives both
  its JSON (§3.2) and the `OutboxMessage` built from the same values, so the two cannot differ.
- **`ReferenceFile` outside a module.** A second factory resolves a path against the repository root
  (the first directory upward holding `settings.gradle.kts`) instead of the module's
  `src/test/resources/reference/`, and takes the test task's name, so that the regeneration command of
  an integration test names `integrationTest`. The comparison, the update mode and the failure message
  stay as they are.
- **Inputs of the test tasks.** Every `Test` task of `tandem-jdbc` and `tandem-kafka` declares
  `schema/write-side/` as an input. Without it, a file edited by hand would leave the task up to date,
  and the build cache would replay a pass.
- **Regeneration.** `./gradlew :tandem-jdbc:test :tandem-jdbc:integrationTest
  :tandem-kafka:integrationTest -PupdateReferenceFiles`, refused in CI like every update
  (LLD-api-stability §8.1).
- **The guide page.** `tools/check-guide-buckets.mjs` takes the bucket functions out of
  `guide/other-languages.md`, runs each on every case of `bucket.json`, and checks that every value of the
  page's table is a case of that file. The CI job `guide-buckets` runs it. The page holds the only copy of the
  functions, and a language tab the script does not know fails it.

---

## 6. Independent review against the specification

Generated by Java, the vectors record what Java does, which is the contract only where Java is right.
A Java bug would enter the files as an expected value, pass every Java build, and bind every SDK to it.
Reviewing the diff of a regeneration does not catch it either: a reviewer reading results next to the
code that produced them tends to confirm them. The vectors therefore go through a review that ignores
where they came from.

**When.** On the change that first adds the files, and on every later change that adds or alters a
case. A change limited to `comment` lines needs none.

**How.** The reviewer works from HLD-write-side-sdks and the standards it cites (FNV-1a, RFC 3986,
Unicode, the CloudEvents Kafka binding) and the changed files, and **does not read the Java writer or
the tests that render the files**. A person or an agent given only those inputs qualifies. For each
case the reviewer derives the expected result from the specification and compares it with the file,
and looks for what the cases fail to cover:

| File | What the reviewer checks independently |
|---|---|
| `bucket.json` | recomputes `hash` and `bucket` with an implementation written from §4.2 of the HLD alone, in a language other than Java, and checks the hash against published FNV-1a 64 values; checks that the cases include top bit set and clear and counts that are not powers of two |
| `lock-order.json` | derives each order from the UTF-16 rule and the `locked_write` flags; checks a case exists where UTF-16 and byte order disagree |
| `rejections.json`, `rows.json` | checks each accepted or refused value against the blank set, the code point lengths, the Unicode text rule and the seq modes of HLD §4.1 and §4.3; checks each expected row column by column against §4.1 and §4.4 (`content_type` overriding the header, the `correlation_id` truncation point); checks that `seq` appears at both ends of the signed 64-bit range |
| `not-unicode.json` | checks each `bytes` value is ill-formed under the UTF-8 definition of the Unicode standard, and that each class of ill-formed sequence appears; checks each `utf16` value holds a surrogate without its pair, that a high one alone (in the middle and at the end), a low one alone, a pair in reverse order, a high one before a whole pair and a low one after one appear in every field, and that the bounds of both ranges appear in one |
| `dataschema.json` | derives the `grammar` verdict of each value from the RFC 3986 `URI-reference` grammar and the four narrowing rules of HLD §4.4 |
| `database-rejections.json` | checks each SQLSTATE against PostgreSQL's documented error codes |
| `envelope.json` | derives each published header and the topic from the CloudEvents Kafka binding, HLD-cloudevents and the `relay` settings, and the body from the payload; checks that a caller header named like an attribute of the envelope, in any letter case after `ce_`, is absent and that any other `ce_*` header is present |

**Outcome.** The findings are recorded in the pull request. A disagreement is resolved by deciding
which side is wrong, never by editing a file by hand: when Java is wrong, Java is fixed and the files
regenerated; when the specification is silent or ambiguous, the HLD is amended first and the case
follows it. A case that only the review could have caught also becomes a plain unit test of the Java
writer, so the build guards it from then on.

---

## 7. Evolution

The vectors follow the reading of a reference file (LLD-api-stability §8.1): a case added is a minor
change of the contract, a case changed or removed is a breaking one, and `bucket.json` never changes
(§4.1). The release checklist therefore reads `schema/write-side/` alongside the reference files:
AGENTS.md (Releases, step 1) and LLD-api-stability §11 name that path.

These rules apply from the moment the Go SDK passes every file (HLD-write-side-sdks §7.1). Until then a
case may still be corrected, `bucket.json` excepted: its values are those of the rows already stored by
the Java writer.

A new optional field of the message or the row is a new key plus new cases that use it. An SDK that
does not know the feature keeps passing: it ignores the key in a result, and skips a case whose
message holds it (§3.3).

---

## 8. Rejected alternatives

- **Inputs written by hand in the JSON, results filled in by Java.** The Java tests would need a JSON
  parser, which neither `tandem-core` nor `tandem-jdbc` has on its test classpath, and the file would
  have two authors. With the inputs in Java, one test owns each file whole.
- **Vectors in each module's `src/test/resources/reference/`.** An SDK's tests would read files from
  inside Java modules, and the vectors would be split across directories by which Java module renders
  them, an accident of the Java build that means nothing to an SDK.
- **Line-oriented text, as the reference files.** Every language reads JSON with its standard library,
  and the message, with nested headers, has no natural one-line text form.
