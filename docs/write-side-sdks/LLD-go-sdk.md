# Tandem: Go Write-side SDK (LLD)

**Version:** 0.1  
**Status:** Implemented, not released. The native `pgx` module (§3.2) is not implemented.  
**Module:** `tandem.codingful.com/sdks/go`, in `sdks/go/`  
**Companion to:** [HLD-write-side-sdks.md](HLD-write-side-sdks.md);
[LLD-write-side-vectors.md](LLD-write-side-vectors.md);
[LLD-bucket-count-guard.md](../LLD-bucket-count-guard.md); [HLD-release-lines.md](../HLD-release-lines.md)

The design of the first write-side SDK: how a Go service writes an event to the Tandem outbox inside its
own `database/sql` transaction. The rules a row must follow are in HLD-write-side-sdks §4, which this
document calls **the contract** and does not restate; here is how the Go module applies them.

---

## 1. Summary

- One importable package, `tandem.codingful.com/sdks/go/tandem`, with no dependency beyond the standard
  library. A `Writer`, built once at startup from the `*sql.DB`, inserts messages through the caller's
  `*sql.Tx`.
- A message is a struct literal. Its `seq` mode is a value whose zero is "not stated", which the writer
  refuses, so a forgotten mode is an error and two modes at once cannot be written.
- Every message of a call is validated before the first statement. A row is inserted with one `Exec`, in
  the caller's order, so a failure always names the message it belongs to.
- Errors match four sentinels through `errors.Is`, state the SQLSTATE and the identifiers of the event, and
  never render the driver's text, the payload or a header value. The SDK does not log.
- It is checked by every file of `schema/write-side/`, against PostgreSQL 14, 16 and 18, on two drivers, and
  end to end against the latest released relay image.
- Released by a tag `sdks/go/vX.Y.Z`, with its own version and a schema floor of `v6-drop-managed-seq`.

---

## 2. Module and packages

```
sdks/go/
  go.mod                 module tandem.codingful.com/sdks/go, no require line, no go.sum
  README.md  LICENSE  Makefile  .golangci.yml
  tandem/                the package callers import
    message.go           Message, Seq, header names
    writer.go            Writer, NewWriter, Insert, InsertAll, options
    errors.go            sentinels, error types, rendering
  internal/contract/     the contract, without a database handle (§3.2)
    message.go           the message as the rules read it
    validate.go          the rules of §5
    uri.go               the dataschema grammar (§5.3)
    bucket.go            the bucket and the lock order
    statements.go        the SQL, the row's values, the sequence of §6 and the check of §7
  conformance/           a module of its own: tests with a database, a relay and a broker (§10.2, §10.3)
    go.mod  go.sum  compose.yaml
```

- **The package is `tandem`, one level below the module**, so the last element of the import path is the
  name the code uses.
- **`conformance/` is a nested module** with a `replace` to `../`. A driver required by the tests of the SDK's
  own module would enter the module graph, the `go.sum` and the vulnerability scans of every caller; a nested
  module is never part of what a caller downloads. It is not tagged.
- **`internal/contract` holds everything that does not depend on how a statement is run.** `tandem` adds the
  public types, the `*sql.Tx` and the errors. The native `pgx` module (§3.2) reuses it, and nothing in it
  names `database/sql`.
- Tests sit beside the code they check (§10.1).
- `LICENSE` is a copy of the repository's, so that the module's directory is complete for whoever opens it.

### 2.1 Go version

`go.mod` declares `go 1.25.0`, the version of `tandem-cli`, one release below what Go itself supports. The
declaration is the oldest toolchain a caller may use, and CI tests it as well as the current one (§11). It
moves only when a needed feature or dependency of the tests asks for it, in a minor version of the SDK.

### 2.2 The import path on the site

`go get` resolves the path through three pages of `tandem.codingful.com`, which carry the same tag in
their `<head>`:

```html
<meta name="go-import" content="tandem.codingful.com git https://github.com/alirux/tandem-transactional-outbox-kafka">
```

| Page | File |
|---|---|
| `/` | `site/index.html`, the existing home page |
| `/sdks/go/` | `site/sdks/go/index.html` |
| `/sdks/go/tandem/` | `site/sdks/go/tandem/index.html` |

- The home page needs it because the prefix, the host, is shorter than the path (HLD-write-side-sdks §8.2).
  Without it `go get` fails although the other two pages are right.
- The two new pages show the logo, say in a line what the module is and link to the guide page and to
  `pkg.go.dev`, with no command or example: their reader is `go`, and the README and the guide are for people.
  They have the top bar and the footer of every other page of the site.
- `go` asks for `/sdks/go/tandem?go-get=1`, without the final slash; the site answers with a redirect that
  keeps the query, and `go` follows it.
- Every importable package added later adds its page. The pages stay reachable like the problem type pages:
  without them no caller can resolve a version not yet in the module proxy.
- They go online **before the first tag**, as an exception to the rule that the site describes the last
  library minor (HLD-release-lines §6): the path must resolve when the version appears.
  Until then `go get` gives the last commit of `main`, as a version `v0.0.0-<date>-<commit>`.
- The CI job compares the tag of the three files (§11), and the release resolves the module through them (§12.2).

---

## 3. Dependencies and drivers

The package imports the standard library only: `database/sql`, `encoding/json`, `hash/fnv`, `net/netip`,
`unicode/utf8`, `unicode/utf16` and `log/slog` (§4.2) are the ones that matter.

### 3.1 `database/sql`

Any driver of PostgreSQL that accepts `$1` placeholders works. Two are tested and promised:

| Driver | From version | Note |
|---|---|---|
| `github.com/jackc/pgx/v5/stdlib` | 5.11.0, the one tested | also with `default_query_exec_mode=simple_protocol`, which a connection pooler may need |
| `github.com/lib/pq` | 1.10.6 | the first whose error has a `SQLState()` method. Below it a duplicate `seq` is reported as a plain insert error |

The SQLSTATE is read through an interface declared in the package, `interface{ SQLState() string }`, which
both drivers' errors satisfy, so neither is imported.

The SDK binds plain types only: strings, integers and `NULL`. The payload is bound as a string, and the
buckets of the wakeup as the text of an array, `{3,17}`, which the statement casts to `int[]`: an array type
would be a driver's own.

### 3.2 Native `pgx`

The first release takes a `*sql.Tx` (HLD-write-side-sdks §5.2). An application on a `pgxpool.Pool` opens a
`*sql.DB` over the same pool with `stdlib.OpenDBFromPool` and begins there the transactions that write an
event, with the business statements that go in them. Code that already holds a `pgx.Tx` cannot use the first
release.

**The native package is released after `v0.1.0` and before `v1.0.0`**, which waits for it. It is a **module of
its own**, `tandem.codingful.com/sdks/go/pgx`, tagged `sdks/go/pgx/vX.Y.Z`: as a package of the same module it
would put `pgx` in the module graph of every caller. It takes a `pgx.Tx` and a `*pgxpool.Pool`, shares messages
and errors with `tandem`, and runs the statements of `internal/contract`, which Go lets a nested module import.
What it needs from `tandem` to build those errors is an addition to the public API, designed with it.

`internal/contract` runs a statement through a small interface of its own, `Exec(ctx, sql, args...) error`,
that each package implements over its transaction. The interface is not exported: a caller could otherwise
pass a pool (§3.3). The two modules have versions of their own, so
a caller can combine a new `tandem` with an older `pgx`: what `internal/` exports to it then changes by
addition only, like a public API. The path of the native package under a major version 2 is decided with it.

### 3.3 Libraries over `database/sql`

A library that exposes its `*sql.Tx` works with the SDK: the caller passes that. One that hides it does not,
and the README says so. The SDK does not take an interface with `ExecContext` instead, because a `*sql.DB`
would satisfy it, and the event would commit apart from the business change.

---

## 4. Public API

```go
package tandem // import "tandem.codingful.com/sdks/go/tandem"

const (
	DefaultBucketCount = 256
	MaxBucketCount     = 32767
)

// Header names of the contract.
const (
	HeaderContentType   = "content-type"
	HeaderDataSchema    = "dataschema"
	HeaderCorrelationID = "correlation-id"
	HeaderTraceParent   = "traceparent"
	HeaderTraceState    = "tracestate"
)

type Message struct {
	AggregateID   string
	AggregateType string
	Type          string            // optional; empty: the relay publishes AggregateType
	Seq           Seq               // required: SeqOf(n) or Unsequenced()
	Payload       []byte            // the event, already JSON in UTF-8
	ContentType   string            // optional; when set, overrides Headers["content-type"]
	Headers       map[string]string // optional
	LockedWrite   bool              // serialise concurrent writers of the aggregate
}

func (m Message) String() string
func (m Message) Format(f fmt.State, verb rune)
func (m Message) LogValue() slog.Value

type Seq struct{ /* unexported */ }

func SeqOf(n int64) Seq
func Unsequenced() Seq
func (s Seq) String() string // the number, "none", or "unset"

type Option interface{ /* unexported */ }

func WithBucketCount(n int) Option
func WithWakeup() Option

type Writer struct{ /* unexported */ }

func NewWriter(ctx context.Context, db *sql.DB, opts ...Option) (*Writer, error)
func (w *Writer) Insert(ctx context.Context, tx *sql.Tx, m Message) error
func (w *Writer) InsertAll(ctx context.Context, tx *sql.Tx, messages []Message) error

var (
	ErrInvalidMessage error // refused before any statement
	ErrInsert         error // a statement failed
	ErrDuplicateSeq   error // a statement failed on (aggregate_id, seq); also matches ErrInsert
	ErrConfiguration  error // the writer could not be built, or was not built with NewWriter
)

type MessageError struct {
	Field, Reason              string
	Index, BatchSize           int // position in the call, from 0, and messages of the call
	AggregateType, AggregateID string
	Seq                        Seq
}

type InsertError struct {
	SQLState                   string // empty when the driver gave none
	Index, BatchSize           int    // Index is -1 when no message can be named
	AggregateType, AggregateID string
	Seq                        Seq
	// the driver's error, reachable with errors.As and errors.Is
}

type ConfigurationError struct {
	Configured int
	Stored     string // the stored bucket count as found, empty when none was read
	// the driver's error, when there is one, reachable with errors.As and errors.Is
}
```

The three error types are returned as pointers and implement `Error`, `Is` and, except `MessageError`,
`Unwrap`. In use:

```go
outbox, err := tandem.NewWriter(ctx, db) // once, at startup

tx, err := db.BeginTx(ctx, nil)
if err != nil {
	return err
}
defer tx.Rollback()

if _, err := tx.ExecContext(ctx, "INSERT INTO orders (id, total) VALUES ($1, $2)", order.ID, order.Total); err != nil {
	return err
}
err = outbox.Insert(ctx, tx, tandem.Message{
	AggregateID:   order.ID,
	AggregateType: "Order",
	Type:          "OrderPlaced",
	Seq:           tandem.Unsequenced(),
	Payload:       payload,
	Headers:       map[string]string{tandem.HeaderCorrelationID: requestID},
})
if err != nil {
	return err
}
return tx.Commit()
```

### 4.1 Rules of the API

- **A `Writer` is immutable and safe for concurrent use.** The transaction is not, as always with
  `database/sql`.
- **`Insert` is `InsertAll` with one message.** There is one path to test.
- **The writer reads a message during the call and keeps nothing.** It never changes `Headers` or `Payload`.
  A caller must not change them from another goroutine meanwhile.
- **A `Writer` that `NewWriter` did not build refuses every insert** with a `*ConfigurationError`: a zero
  value has not checked the bucket count, and would have none to compute with.
- **`WithBucketCount` and `WithWakeup` apply to the writer**, never to a call. An option is opaque, so a
  later one is an addition.
- **The names follow the Java message** (HLD-write-side-sdks §5.3). `SeqOf` is Java's `seq(n)`, since `Seq` is
  the type.
- There is no helper that serialises the payload: `json.Marshal` is one line of the caller's.
- `tandem-destination` has no constant until the relay image that reads it is released; the header is
  accepted as any other.
- A new field of `Message` is an addition for callers that name the fields of the literal. The package comment
  says that they must; `go vet` already reports a literal without names.

### 4.2 A message in a log line

`fmt` prints every field of a struct, so an application that logs a message would print the payload and the
header values. `Message` therefore implements `fmt.Formatter`, which answers for every verb (with `String` and
`GoString` alone, `%d` would still print the fields), `String` for a direct call, and `slog.LogValuer`, without
which the JSON handler of `slog` would encode the fields. All three give:

```
tandem.Message{aggregateId:order-7, aggregateType:Order, type:OrderPlaced, seq:none, lockedWrite:false, payloadBytes:42, headerNames:["correlation-id"]}
```

Header names are sorted, since a Go map has no order, and always quoted. The other texts are printed by the
rule of §8 for identifiers, so a value from outside cannot add a line to a log.

The methods have value receivers, so they hold for a pointer and for the elements of a slice too.
`json.Marshal` of a message is an explicit request for its content, and is not covered. Three more cases print
the content, because `fmt` and `slog` do not ask the message, and its documentation names them: the verb `%p` and
a `%w` outside `fmt.Errorf`, which `go vet` reports; a message in an unexported field of another struct; and a
slice of messages given to the JSON handler of `slog`.

An empty `Type` or identifier is left out of the text, as in an error (§8).

---

## 5. Validation

### 5.1 Order

`InsertAll` validates every message, in order, before the first statement; the first problem found is
returned. An invalid message therefore leaves the transaction untouched and usable. Within a message the
fields are checked in a fixed order, and each field against its rules in the order given:

| `Field` | Rules, in order |
|---|---|
| `aggregate_id`, `aggregate_type` | Unicode text, not blank, at most 255 code points |
| `type` | Unicode text, at most 255 code points |
| `content_type` | Unicode text |
| `seq` | a mode is stated |
| `payload` | not empty, valid UTF-8 |
| `headers` | every name and every value is Unicode text |
| `dataschema` | the header of that name, when present, is in the grammar (§5.3) |

The values of `Field` are those of the `field` key of `rejections.json`, so a test compares them directly. The
vectors of text that is not Unicode name the two sides of a header, `header_name` and `header_value`, where
the SDK says `headers` and tells them apart in `Reason`.

### 5.2 The rules in Go

- **Unicode text** is `utf8.ValidString` and no U+0000. `utf8.ValidString` refuses the three-byte form of a
  surrogate, so a string decoded from UTF-16 without care is caught here.
- **Blank** compares each rune with the closed set of HLD-write-side-sdks §4.1. `strings.TrimSpace` and
  `unicode.IsSpace` are not used: they differ from it on eight code points.
- **Length** is `utf8.RuneCountInString`.
- **No range is checked on `seq`.** Any `int64` is valid, zero and negative numbers included.
- **An empty `Payload` and a nil one are the same**, an error. That the text is JSON is left to PostgreSQL.
- **An empty `Type` or `ContentType` is a value not set.**

### 5.3 The `dataschema` grammar

A parser of its own, written from RFC 3986 and the four narrowing rules of
HLD-write-side-sdks §4.4.
`net/url` is not used: it accepts values that `java.net.URI` refuses, and the relay could never publish
the row. The parser cuts the value rather than matching one expression, so each rule stays visible:

1. cut at the first `#`: the fragment allows `pchar`, `/` and `?`;
2. when a `:` comes before any `/` or `?`, what precedes it is the scheme: a letter, then letters, digits,
   `+`, `-` and `.`, **with no `%XX` escape**, and something must follow it. A relative reference cannot hold a
   `:` in its first segment, so there is no other reading;
3. cut at the first `?`: the query allows what the fragment does;
4. after `//`, the authority runs to the next `/`: optional user information before `@`, then a host in
   brackets or a name, then an optional port. An empty authority needs a path or a `?` after it, and the `?`
   counts even with an empty query (`http://?`), so step 3 remembers that it found one;
5. a host in brackets is what `netip.ParseAddr` reads as IPv6, without a zone;
6. a port is digits whose value is at most 65535, leading zeros ignored, or nothing;
7. the rest is the path: `pchar` and `/`.

---

## 6. What an insert does

After validation, on the caller's transaction and in this order:

1. **Locks**, for the distinct aggregates of the messages with `LockedWrite`, one
   `SELECT pg_advisory_xact_lock(hashtext($1))` each, ordered by UTF-16 code units: the identifiers are
   compared with `slices.Compare` over `utf16.Encode`. Go compares strings by bytes, which is another order.
2. **Rows**, one `ExecContext` per message, in the order given.
3. **The wakeup**, when the writer has it: one statement with the distinct buckets.

An empty batch runs nothing and returns `nil`.

- **The bucket** is `hash/fnv`'s `New64a` over the bytes of the identifier, converted to `int64` before the
  modulus, plus the count when the result is negative.
- **Headers** are a copy of the caller's map with `ContentType` applied, encoded with `encoding/json`. Its
  escapes (`<` as `\u003c`) are the same JSON value, and `jsonb` stores the value. With no header and no
  `ContentType` the text is `{}`: `encoding/json` writes a nil map as `null`, which the contract forbids.
- **`correlation_id`** is the first 255 runes of the `correlation-id` header, or `NULL` when it is absent. An
  empty header is present.
- **`type`** is `NULL` when empty, **`seq`** is `NULL` when unsequenced.

**One `Exec` per row**, not one statement with many rows: the order of the rows is the caller's by
construction, and a failure belongs to one message. The cost is a round trip per event. A statement with many
rows can replace it later without changing the API or the contract.

**No statement is prepared by the SDK.** Each driver has its own policy (`pgx` caches statements, or uses none
when told so), and a statement prepared here would override what the application configured for its pooler.

### 6.1 The transaction

- The SDK never begins, commits, rolls back, or sets a savepoint.
- **After an `*InsertError` the transaction must be rolled back.** PostgreSQL has aborted it, and refuses every
  other statement. A caller that wants to go on after a duplicate sets its own savepoint before the insert.
- **The context reaches every statement.** Its deadline is what bounds the wait for an advisory lock. An insert
  interrupted this way fails like any other, and the transaction is lost.
- A nil `*Writer` refuses every insert like one `NewWriter` did not build. A nil `*sql.Tx`, `*sql.DB` or `Option` is a programming error, and panics where it is first used: an invalid
  message or an empty batch returns before the transaction is touched.

---

## 7. Building the writer

`NewWriter`:

1. applies the options, and refuses a bucket count outside 1 to 32767 before any statement;
2. reads `bucket_count` from `tandem_meta`;
3. when there is none, inserts the configured one with `ON CONFLICT DO NOTHING` and reads again, so of two
   writers seeding different counts the one that lost fails;
4. refuses a stored value that is not an integer, or that differs from the configured one.

The statements run on the pool, each in its own implicit transaction, outside any transaction of the caller.
The check has no retry: a service that starts before its database handles it as it does for its own queries.
The context bounds the whole call.

The SDK does not look at the version of the schema: an older one than the floor (§12.1) fails at the first
insert, with the SQLSTATE of what is missing.

---

## 8. Errors

| Condition | Type | Matches |
|---|---|---|
| A message breaks a rule of §5 | `*MessageError` | `ErrInvalidMessage` |
| A lock, an insert or the wakeup fails | `*InsertError` | `ErrInsert` |
| The same, with SQLSTATE `23505` | `*InsertError` | `ErrInsert` and `ErrDuplicateSeq` |
| The writer cannot be built, or was not | `*ConfigurationError` | `ErrConfiguration` |

**Text.** A fixed sentence, then `name:value` pairs, the form of the library's log lines:

```
tandem: invalid message: aggregate_type must not be blank aggregateId:order-7, seq:none
tandem: outbox insert failed aggregateType:Order, aggregateId:order-7, seq:none, sqlState:22P02
tandem: duplicate (aggregate_id, seq) index:4, batchSize:5, aggregateType:Order, aggregateId:order-7, seq:1, sqlState:23505
tandem: outbox insert failed batchSize:5, message:unknown, cause:context deadline exceeded
tandem: invalid configuration: the bucket count differs from the stored one, which cannot change configured:100, stored:256
```

- `index` and `batchSize` appear when the call had more than one message.
- **A failed lock names the first message that asked for it. A failed wakeup names no message** when the call
  had more than one, and says so, since it concerns all of them.
- An identifier the message does not have is left out. The error for a missing `seq` mode names both functions
  and says that `Unsequenced()` is the usual answer.
- **An identifier is printed as it is when every character is printable**, and quoted with escapes otherwise,
  so a value from outside cannot add a line to a log. It is cut at 255 code points.
- `Reason` says which rule was broken and never quotes the value.

**The cause.** The text states the SQLSTATE when there is one. Otherwise it states the cause only when its
text is a constant that cannot hold data (`context.Canceled`, `context.DeadlineExceeded`, `sql.ErrTxDone`,
`sql.ErrConnDone`, `driver.ErrBadConn`), and for any other error its Go type, such as `cause:*net.OpError`.
The driver's text is never rendered.

**The chain.** `errors.As` reaches the driver's error (`*pgconn.PgError`, `*pq.Error`) for a caller who wants it
and knows that its detail and context fields quote bound values. When the context of the call has ended,
`errors.Is` also finds the context's error: a driver may report only SQLSTATE `57014` for it, and a caller
should not depend on which driver it uses. `Unwrap` therefore returns a list of errors, `Unwrap() []error`. An
error keeps its cause inside a function value: `fmt`, asked for a verb such as `%d`, prints the fields of an
error, and would show the driver's text through any other kind of field.

**No logging** (HLD-write-side-sdks §5.4). The SDK has no logger, no option to set one, and nothing it would
say that an error does not.

---

## 9. Contract points the SDK confirms

The points below are in the contract, and an SDK written from it alone has to know them. Each is a vector or
gets one with the Go code (§10.4).

- **A negative `seq` is valid** (HLD-write-side-sdks §4.3). No rule of the contract bounds the number and the
  column has no check, so the SDK does not add one.
- **A header named like an attribute of the envelope is stored and never published**
  (HLD-write-side-sdks §4.4): the relay drops `ce_id`, `ce_seq` and the like, and passes any other `ce_*` name
  through. The SDK stores both without a check, because refusing one would refuse an application that copies
  the headers of an event it received.

---

## 10. Tests

Tests are written in Go's `testing`, with no assertion or mocking library, and named by behaviour. They use
real databases and brokers, never fakes of `database/sql`. The files of the vectors are read from
`schema/write-side/`, found by walking up from the test's directory to the one that holds it, and under the
rules of LLD-write-side-vectors §3.3. A copy of the module outside the repository has no vectors, so a test
that needs them skips there; `TANDEM_VECTORS_REQUIRED=1`, which the `Makefile` always sets, turns that skip
into a failure, so CI cannot pass without them.

Each test prints how many cases of each file it ran. A case that Go cannot express is listed by name in the
test, never skipped silently: today the only one is `seq-two-modes`, which the type `Seq` makes impossible.

### 10.1 Without a database, in `tandem/` and `internal/contract/`

| File | What is checked |
|---|---|
| `bucket.json` | the hash and the bucket of every case, and that `MaxBucketCount` is the largest count of the file |
| `lock-order.json` | the order of every case |
| `dataschema.json` | the `grammar` verdict of every value |
| `rejections.json` | every case refused, with the `field` of the case; §10.2 repeats it through the public API |
| `not-unicode.json` | every `bytes` case refused; `utf16` cases do not apply, since a Go string holds bytes |

The parser of §5.3 also runs against a second reading of the grammar, regular expressions built from the
productions of RFC 3986, on values generated from its symbols with a fixed seed. It catches what no case names.

Unit tests of the text of errors and messages build each type with a marked payload, header value and driver
error, render it with the `fmt` verbs (`%d` and `%#v` included), `slog`'s text and JSON handlers and `Error`, and check that no
mark appears.

### 10.2 With PostgreSQL, in `conformance/`

Every case of `rows.json`, `rejections.json` and `database-rejections.json`, inserted through the public API
and compared with the row read back, on both drivers and on `pgx` in simple protocol. The bucket of a row
vector is checked with the count of its case, so the public path covers it too.

The tests take the database's URL from `TANDEM_TEST_POSTGRES_URL` and create one schema per run in it, which
they name in the `search_path` parameter of the URL they open: a `SET` would reach one connection of the pool
only. They
run on **PostgreSQL 14, 16 and 18**, the versions the library verifies, and on two schemas:

- the current one, `schema/postgres/tandem-baseline.sql`;
- the one of the floor (§12.1): the files `v1` to `v6` of `schema/postgres/changelog/` in the order of the
  master changelog. The Liquibase directives in them are SQL comments, so the files run as they are.

**What the vectors cannot express, and is mandatory here:**

| Behaviour | Test |
|---|---|
| Atomicity | a rollback leaves neither the business row nor the event; a commit leaves both |
| Batch order | a batch across aggregates and modes gives increasing `id`s in the caller's order |
| Batch validation | an invalid message in the last position: no row, no lock and no notification from the call, and the transaction can still insert and commit |
| Batch failure | the error names the failing position; the ones before it are not in the table after the rollback |
| Empty batch | no statement: it succeeds even on a transaction already ended |
| Locks taken | after the call `pg_locks` holds one advisory lock per distinct aggregate with `LockedWrite`, on the key of `hashtext`, and none for the others |
| Lock order | another transaction holds the aggregate that sorts last; a batch that lists it first waits for it, and by then holds all the others |
| Lock before rows | while the batch waits, it has inserted nothing |
| Lock and deadline | a wait interrupted by the context fails, and `errors.Is` finds the context's error on both drivers |
| Wakeup on | a listener receives one notification per distinct bucket after the commit, and none after a rollback. PostgreSQL drops repeated notifications of a transaction, so a unit test of §10.1 checks that the statement names each bucket once |
| Wakeup fails | the error names the message of a single insert, and none of a batch |
| Wakeup off | a listener receives nothing |
| Bucket count | seeds an empty `tandem_meta`; accepts an equal value, spaces around it included; refuses 0, 32768, a different value and one that is not an integer; of two writers seeding different counts at once exactly one fails |
| Bucket count, no table or no database | an `ErrConfiguration` whose driver error is reachable |
| Unbuilt writer | the zero value refuses an insert |
| Error text | the marks of §10.1, with the errors of the real drivers, for each SQLSTATE of `database-rejections.json` |

### 10.3 With the relay, in `conformance/`

`compose.yaml` starts PostgreSQL 16 with the current schema, Kafka, and `ghcr.io/alirux/tandem-relay:latest`
configured with the `relay` settings of `envelope.json`. The test writes the message of every case in the
order of the file, one transaction each, consumes every topic the file names, and compares each event with the
`published` of its case: topic, key, headers without `ce_id` and `ce_time`, and the body as JSON. Events are
matched to cases **by topic and key**: within each pair the order of the file is the order of arrival, which is
what the relay guarantees, and nothing is assumed between two pairs. An event that no case expects fails the
test, and so does one whose `ce_id` is missing, repeated, or the value a caller put in a header of that name. The Kafka client is a dependency of `conformance/` only.

### 10.4 Vectors added with the Go code

Added by the Java tests that render each file, with the independent review of LLD-write-side-vectors §6:

| File | Cases | Why |
|---|---|---|
| `dataschema.json` | a `%XX` escape in the scheme (`x%41y:00`), refused | a parser that uses one character check for every component accepts it, and passes every other case |
| `dataschema.json` | an empty authority with an empty query (`http://?`), accepted | a parser that looks at the query's text instead of the presence of the `?` refuses it |
| `not-unicode.json`, `bytes` | a surrogate pair written as two three-byte sequences (`eda0bdedb880`), in every field | the form a wrong conversion from UTF-16 gives; a check of single surrogates alone lets it through |
| `not-unicode.json`, `utf16` | a high surrogate before a valid pair; a valid pair before a low surrogate; the bounds `d800`, `dbff`, `dc00`, `dfff` | not run by Go, which refuses their `bytes` form; they serve Python and C# |
| `rows.json` | a negative `seq`, and the smallest one | §9 |
| `rows.json`, `envelope.json` | a `ce_id` header, a `ce_Seq` header on an unsequenced message, and a `ce_tenant` one | §9: stored all three, published the last only |

The vectors are final when the Go SDK passes the three layers (HLD-write-side-sdks §7.1).

---

## 11. Continuous integration

A job `sdk-go` in `ci.yml`, beside `tandem-cli` and independent of the Gradle build, with
`permissions: contents: read`, since the workflow's default allows writing. The path filter of the
workflow already covers `sdks/`, `schema/` and `site/`.

1. `make lint`: `golangci-lint` at the version of `tandem-cli`, on both modules.
2. `make test`: §10.1 with the race detector, on the Go of `go.mod` and on the current stable one.
3. `go.mod` has no `require` line, `go mod tidy` changes nothing in either module, and the go-import tag is the
   same in the three pages of §2.2.
4. `make conformance`: §10.2, on PostgreSQL 14, 16 and 18, started by `docker compose` after the action
   `docker-hub-mirror`.
5. `make e2e`: §10.3.
6. Coverage of the package from every layer (`-coverpkg`), to Codecov with the flag `sdk-go`.

The three PostgreSQL versions run on every change, unlike the library's: the suite takes seconds. The end to
end test uses `latest`, so a failure without a change of the SDK means that a relay release changed what it
publishes, which is what the test is there to find.

---

## 12. Versions and releases

### 12.1 Version, floor and compatibility

- Semantic versioning of its own. The first release is **`sdks/go/v0.1.0`**; `v1.0.0` follows once the native
  `pgx` module is released (§3.2), the API has been used, and Python and C# have shown that the contract holds. A major from 2 needs the `/v2` suffix
  (HLD-write-side-sdks §8.2).
- **Schema floor: `v6-drop-managed-seq`, first released in library 1.0.0.** Raising it is a minor version, and
  the notes of every release state it.
- What the version covers: the exported names and their signatures, which condition gives which sentinel, the
  values of `Field`, the floor, the Go version and the promised drivers. The text of an error is not covered;
  that it never holds the payload, a header value or the driver's text is.
- Accepting a value refused before is an addition. Refusing one accepted before is a break, unless its row
  could never be published.

### 12.2 Release

**The tag is the publication, and cannot be taken back**: the module proxy and the checksum database keep a
version from the first request. The checks therefore come before the tag, and the workflow only completes it.

Before tagging, with the user's approval as for every release:

1. `ci.yml` green on the commit, the job `sdk-go` included;
2. the exported API compared with the previous tag (`gorelease`), and the version bumped to match;
3. the pages of §2.2 online;
4. an annotated tag `sdks/go/vX.Y.Z`, whose first line is the title and the rest the notes, floor included.

`sdk-go-release.yml` runs on `sdks/go/v*`. The pattern matches no tag of another group, and no other pattern
matches its tags: each is anchored at the start of the name. It:

1. runs the checks of §10.1 on the tag again;
2. resolves the module with `GOPROXY=direct` in an empty module, through the pages of the site, and builds a
   program that imports the package;
3. asks the module proxy for the version, which makes it available there and to `pkg.go.dev`;
4. creates the GitHub Release from the tag's message, with `--latest=false`, and as a pre-release when the
   version has a suffix.

A version found broken is followed by a patch whose `go.mod` retracts it.

A maintenance branch is created only when a patch needs one (HLD-release-lines §3), and is named
`sdk-go-0.1.x`, which the branch patterns of the workflows already match.

### 12.3 Documentation

- **`sdks/go/README.md`**: what it is, `go get`, the example of §4, the drivers, the floor, the libraries of §3.3,
  who maintains it.
- **`guide/go.md`**, "Writing from Go", published with the first release: installing, the first event with
  the relay image, choosing `seq`, batches and locks, the errors and what to do on each, the wakeup, the
  versions. `guide/other-languages.md` and the guide's index link to it. The guide is versioned with the
  library, so the page states the SDK version each part needs.
- **Package documentation** on every exported name, with the example of §4 as a compiled `Example`.

---

## 13. Changes outside the module

Applied in the change that brings the code, except where the row says otherwise.

| Where | Change |
|---|---|
| `AGENTS.md` | the role directory `sdks/`; the independently versioned kinds; the scope `sdk-go`; a section on `sdks/go/v*` releases beside the other schemes |
| `commitlint.config.mjs` | the scope `sdk-go` |
| `.github/workflows/ci.yml` | the job of §11 |
| `.github/workflows/sdk-go-release.yml` | the workflow of §12.2 |
| `.github/CONTRIBUTING.md` | the project layout, the Go prerequisite, how to run the tests; the status of this document |
| `docs/LLD-base.md` | the note on Go modules that the dependency graph leaves out |
| `docs/HLD-release-lines.md` | the release group; the exception of §2.2 in its §6 |
| `THIRD-PARTY-NOTICES.md` | the SDK, with no third-party dependency |
| `site/` | the pages of §2.2 and the layout table of its README, before the first tag. They link to the guide page on other languages, and to the Go one from the first release |
| `schema/write-side/` and its Java tests | the cases of §10.4 |
| `docs/write-side-sdks/` | the status of the HLD, of LLD-write-side-vectors and of this document |
| `README.md`, `mkdocs.yml`, `guide/` | the SDK and its page, with the first release |

The module stays out of `settings.gradle.kts`, the BOM and the JaCoCo aggregation (HLD-write-side-sdks §8.1).

---

## 14. Rejected alternatives

- **A builder like Java's.** A struct literal is how Go writes a value with optional fields, and the type of
  `Seq` gives the one check a builder would add.
- **Package functions taking the transaction and the count**, without a `Writer`. Nothing would check the count
  against the stored one, and a wrong bucket fails silently.
- **An interface instead of `*sql.Tx`** (§3.3).
- **The driver's text in the error.** More convenient, and it would print event data in any log. The SQLSTATE
  and the type of the cause are enough to know where to look, and the rest is one `errors.As` away.
- **One database driver chosen by the SDK.** The application already has one.
- **A regular expression for `dataschema`.** One long enough for the whole grammar cannot be reviewed, and it
  does not express the bound of the port. It is used in a test, as a second reading.
