# The Command Line

`tandem-inbox-cli` drives the [Admin API](admin-api.md) from a terminal or a script: the same operations,
typed flags instead of hand written JSON, confirmations before a write, exit codes a script can branch on.
It talks to the Admin API only, never to a database, so what it does is recorded like any other call.

!!! question "The question this page answers"
    **How do I read and act on the marks from a terminal or a script?**

It follows Tandem's own `tandem-cli`: the same flags, the same output modes, the same exit codes for the
same failures. Every command and flag is in the [command reference](cli-reference/tandem-inbox-cli.md).

## 1. Install

Download the binary for your platform (macOS arm64, Linux amd64, Windows amd64) from an `inbox-cli-v*` release of
[the repository](https://github.com/alirux/tandem-transactional-outbox-kafka/releases), or build it with Go:

```bash
go install github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/cmd/tandem-inbox-cli@latest
```

The CLI has its own version: it follows the Admin API's major version, not the library's.
`tandem-inbox-cli --version` prints both (`0.1.0 (Admin API v1)`).

## 2. Connect

| Setting | Flag | Variable |
|---|---|---|
| Base URL, required | `--base-url` | `TANDEM_INBOX_ADMIN_URL` |
| Bearer token | `--token` | `TANDEM_INBOX_ADMIN_TOKEN` |
| API key, sent as `X-API-Key` | `--api-key` | `TANDEM_INBOX_ADMIN_API_KEY` |
| Any other header, repeatable | `--header 'Name: value'` | |
| CA bundle of a private CA | `--ca-cert` | `TANDEM_INBOX_ADMIN_CA_CERT` |
| Skip TLS verification, with a warning | `--insecure` | |
| Timeout of a request, `0` none | `--timeout` (default `60s`) | |

The base URL includes the base path and the version: `https://billing.internal/tandem-inbox/admin/v1`. No
credential is required by the CLI: it sends what you give it and lets the server decide. The proxy variables
(`HTTPS_PROXY`, `NO_PROXY`) are honoured.

```bash
export TANDEM_INBOX_ADMIN_URL=https://billing.internal/tandem-inbox/admin/v1
export TANDEM_INBOX_ADMIN_TOKEN=...
```

## 3. Commands

| Command | Does |
|---|---|
| `marks get` | The mark of one aggregate. `--watch` redraws it every `--interval`. |
| `marks summary` | The state of a consumer name. `--watch` makes it a live dashboard. |
| `marks skip` | Skips one event of one aggregate; its mark stays where it is. |
| `marks reset` | Lowers the marks of a source, a stream or one aggregate, so their events are applied again, and undoes the skips from that id on. |
| `marks delete` | Removes every mark of a consumer name. |
| `operations list` | The audit trail of a consumer name, newest first. |

An aggregate is named by four flags: `--consumer` (by default the Kafka consumer group), `--source` (the
`ce_source`), `--stream` (by default the topic) and `--aggregate-id`.

```bash
tandem-inbox-cli marks get --consumer billing --source /orders --stream orders --aggregate-id order-7
```

```text
consumer:    billing
source:      /orders
stream:      orders
aggregateId: order-7
mark:        42
recentIds:   42, 41, 40
position:    partition 3, offset 1042
updatedAt:   2026-11-22T10:15:30Z (3s ago)
```

## 4. Writes and confirmations

| Command | On a terminal | In a script |
|---|---|---|
| `marks skip` | Asks before writing. | Needs `--yes`, else exits 7 before any request. |
| `marks reset`, `marks delete` | Sends the dry run, shows how many marks would change and when they were last written, then asks whether every instance of the consumer is stopped. | Needs `--yes`, which states that the consumer is stopped, else exits 7. |
| `--dry-run` | Counts, writes nothing, never asks. | The same. |

Every write needs `--reason`, written in the audit trail.

```bash
tandem-inbox-cli marks reset --consumer billing --source /orders --stream orders \
  --from-id 120 --reason "INC-1250: VAT rounding bug, reprocess from 120"
```

```text
Reset of consumer "billing", source "/orders", stream "orders" from id 120: 37 marks would be changed; last written 2026-11-22T09:02:11Z (1h4m0s ago).
Every instance of the consumer is stopped. Proceed? [y/N]
```

A latest write under a minute old is shown in red, with "the consumer may still be running": stop it first.

## 5. The live dashboard

`marks summary` is the state of a consumer name at a glance, as `tandem-cli outbox summary` is the outbox's: how
many marks it has, how many were written in the last minute, the latest write and the latest operation, then
the same per source and stream, and on each partition the highest offset applied and when a record was last
applied there.

```bash
tandem-inbox-cli marks summary --consumer billing --watch
```

```text
Tandem Inbox summary: 2026-11-22 10:20:20 (every 5s, Ctrl+C to stop)

Consumer "billing": 1251 marks, 40 written in the last minute, last write 2026-11-22T10:20:19Z (1s ago)

WRITTEN IN THE LAST MINUTE
/orders orders  ██████████████████████████████  33
/pay payments   ██████░░░░░░░░░░░░░░░░░░░░░░░░   7

STREAM  PARTITION  HIGHEST_OFFSET  APPLIED/S  LAST_APPLIED
orders  0          5250            25.0       1s ago
orders  1          4200            0.0        4m20s ago
```

- **The bars** are the marks written in the last minute per source and stream: what the consumer is working
  on. All at zero, the consumer applies nothing.
- **`APPLIED/S`** is how fast each partition's highest applied offset moves between two frames, timed by the
  database's clock; the first frame has none. It counts applied events only: a duplicate writes nothing.
- **`LAST_APPLIED`** is how long ago a record was last applied on the partition. In yellow, the partition
  applied nothing for over a minute while its stream did: it is held, and a note under the table names it and
  says what to do. A skip does not count as applied: after `marks skip` the partition stays yellow until the
  consumer's next retry finds the record skipped and moves on.
- **The interval is `5s` by default**: the server reads every mark of the consumer name for each frame (about a
  quarter of a second per million marks, so over two seconds for ten million). Each open dashboard repeats that
  read: with many marks, raise `--interval` and keep few of them open. A frame shows at most 20 streams and 20 partitions: beyond that,
  the 20 most active, still in order of name, so a row does not jump at every frame. `--output json` writes
  every answer whole, one per line.

The highest offset is read from the marks, not from Kafka: each mark keeps the partition and offset of the
last record applied to it, and the summary takes the highest per partition. It is neither the end of the
topic nor the group's committed offset: the lag, which needs the topic's end offsets, is your Kafka
monitoring's. A reset clears the position of the marks it lowers, so a partition's highest offset can drop
until the consumer writes them again.

### Is the consumer stuck?

The dashboard sees what the consumer applied, never what waits for it on the topic. So it tells a consumer
that makes no progress, and the cases differ by how many partitions stand still:

| What the dashboard shows | What it means |
|---|---|
| One partition in yellow, the others moving | A record on that partition fails at every attempt and is retried in place: the consumer is held there and only there. Its log and `handler.failures` name the record; the way out is in [Recovery](recovery.md#3-runbook-a-poison-event). |
| Every partition still, bars at zero | Nothing arrives, or every instance is stopped, or all are held. The dashboard cannot tell which: the lag of the group in your Kafka monitoring can. Lag growing: the consumer is stuck or stopped. No lag: nothing to apply. |
| Bars and `APPLIED/S` at zero after the group's offsets were moved back | The consumer reads again events it applied: duplicates write nothing. It moves again when it reaches events it applies; the lag shows it working meanwhile. Within an hour of a reset that changed marks, a note under the table says so. Offsets moved without a reset leave no trace in the marks, so no note. |

## 6. Following a reprocessing

After a reset, the offsets moved back and the consumer started, `--watch` shows the mark climbing back:

```bash
tandem-inbox-cli marks get --consumer billing --source /orders --stream orders --aggregate-id order-7 --watch
```

On a terminal the frame is redrawn in place every `--interval` (default `2s`), with how far the
mark moved since the watch started and, when there are any, its skipped ids. A line wider than the terminal is
cut and ends with `…`: widen the window, or run the command without `--watch`, to read it whole. With
`--output json` it writes one answer per line. A failed request is shown and the watch goes on.

When the server stops answering, the frame shows the error and when the watch gives up. If every reading
fails for `--error-timeout`, `30s` by default, the watch ends with the last error and its exit code (8 when
the server cannot be reached), so a script sees it. One reading that succeeds starts the count again, so a
restart of the server is ridden out. `--error-timeout 0` retries until Ctrl+C. Both `marks get --watch` and
`marks summary --watch` take it.

## 7. Output

`--output human` (the default) prints tables and `key: value` lines; `--output json` prints the API's answer
unchanged, for `jq`. A page of operations with more after it ends with `next page: --cursor=<value>`; the CLI
never follows pages by itself.

Colour appears on a terminal only, and never with `NO_COLOR` set or `TERM=dumb`. Values from the server are
shown with their control characters escaped, so a value can never drive your terminal.

## 8. Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Unexpected: `internal-error`, or an answer the CLI cannot classify |
| 2 | Usage: an unknown command, a flag or argument, a missing or malformed base URL |
| 3 | Refused by the server's security: `401` or `403` |
| 4 | Not found: no mark for that aggregate |
| 5 | Invalid parameter: `invalid-parameter`, `unsupported-media-type`, `not-acceptable` |
| 7 | Confirmation required or declined, locally or `consumer-stop-not-acknowledged` |
| 8 | No connection: DNS, TCP, TLS, timeout |
| 9 | The database of the marks is unavailable: retry once it is back |

```bash
tandem-inbox-cli marks get --consumer billing --source /orders --stream orders --aggregate-id order-7 --output json
case $? in
  0) echo "has a mark" ;;
  4) echo "never applied an event of it" ;;
  *) echo "something else went wrong" ;;
esac
```

## 9. Shell completion

`tandem-inbox-cli completion bash|zsh|fish|powershell` prints a completion script; its own `--help` says how
to load it. Neither the script nor the completions the shell asks for on TAB need `--base-url`: completing a
command never calls the Admin API.
