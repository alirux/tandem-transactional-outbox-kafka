# Tandem Inbox: `tandem-inbox-cli` LLD

**Version:** 0.1 (draft)  
**Module:** `apps/tandem-inbox-cli` · Go, not a Gradle subproject  
**Depends on:** [admin-api.openapi.yaml](admin-api.openapi.yaml), the only interface it talks to  
**Increment:** 12 ([HLD §6.1](HLD.md#61-roadmap-after-the-first-release))  
**Implements:** [HLD-admin §5](HLD-admin.md#5-the-cli)  
**Published:** binaries on the GitHub release, tagged `cli-v<semver>`; not a JVM artifact

Decisions only; the reasoning is in [background.md §26](background.md#26-the-admin-api-and-the-cli). The
CLI follows Tandem's `tandem-cli` (`../tandem/docs/LLD-cli.md`, cited below as *tandem-cli §n*) in
everything this document does not state otherwise; where it says "as tandem-cli", the rule there applies
unchanged, with its reasons.

## 1. Toolchain and layout

Go (the `go` directive of `go.mod` as tandem-cli's, 1.25), `cobra`, `oapi-codegen` from a separate
`tools/` module, `cobra/doc` for the manual, `golangci-lint` pinned in the Makefile, `goreleaser`.
Module path `github.com/alirux/tandem-inbox/apps/tandem-inbox-cli`.

```
apps/tandem-inbox-cli/
  go.mod, go.sum, LICENSE, Makefile, .golangci.yml, .goreleaser.yaml, .gitignore, README.md
  cmd/tandem-inbox-cli/main.go     entry point
  cmd/gendocs/main.go              writes the manual into guide/cli-reference/ (never released)
  tools/                           pins oapi-codegen
  internal/client/                 generated.go (committed), generate.go, oapi-codegen.yaml
  internal/cmd/                    app, exec, render, root, banner, marks, operations, watch
  internal/auth/                   token, API key, headers, TLS
  internal/output/                 human and json renderers, colour gate, control character escaping
  internal/exitcode/               the table of §6
  e2e/                             the end to end test (§8), build tag e2e
```

## 2. Commands

One subcommand per `operationId`, flags named after the contract's fields in kebab case:

| `operationId` | Command |
|---|---|
| `getMark` | `tandem-inbox-cli marks get --consumer --source --stream --aggregate-id [--watch] [--interval <dur>]` |
| `getMarksSummary` | `tandem-inbox-cli marks summary --consumer [--watch] [--interval <dur>]` |
| `skipEvent` | `tandem-inbox-cli marks skip --consumer --source --stream --aggregate-id --event-id --reason [--yes]` |
| `resetMarks` | `tandem-inbox-cli marks reset --consumer --source [--stream] [--aggregate-id] --from-id --reason [--dry-run] [--yes]` |
| `deleteMarks` | `tandem-inbox-cli marks delete --consumer --reason [--dry-run] [--yes]` |
| `listOperations` | `tandem-inbox-cli operations list --consumer [--limit] [--cursor]` |

- Flags, not positional arguments: the selector has up to four names of equal weight, and a `ce_source`
  holds slashes. A missing required flag is a usage error (exit 2) before any request.
- `--aggregate-id` without `--stream` on `reset` is a usage error, as the contract refuses it.

### 2.1 `marks get --watch`

As tandem-cli's `outbox summary --watch` (tandem-cli §3.1): every `--interval` (default `2s`, above zero) until
interrupted; on a terminal the frame is redrawn in place (cursor up, erase to the end of the screen, never a
full clear); redirected, frames follow one another; `--output json` writes one response body per line,
nothing added; a failed request during the loop shows `Error: ...` in place of the frame (on stderr in json
mode) and the loop goes on. A failing reading's frame says when the watch gives up; once every reading has
failed for `--error-timeout` (default `30s`, `0` never, below zero a usage error) the loop returns the last
error, with its exit code, wrapped in a message naming the flag. A reading that succeeds starts the count
again. Ctrl+C stops it at any time, with exit code 0. A frame is written with the terminal's line
wrap off (DECAWM), so a line wider than the terminal is cut at its edge and the count of newlines stays the
count of lines to move up at the next redraw.

The human frame: the mark, the number of ids applied since the watch started (the difference of marks, not a
count of events), the last ids, the position and the age of the last write. How a reprocessing is followed:
the mark climbs from the reset point back to the head.

### 2.2 `marks summary` and its dashboard

The counterpart of `outbox summary`: the state of a consumer name. Read once, it prints the totals as
`key: value` lines (the latest operation on one line), then a table of the sources and streams and a table of
the partitions. Ages are measured from the answer's `readAt`, the store's clock.

`--watch` runs the loop of §2.1, with `5s` as the default interval: the server reads every mark of the
consumer name for each summary ([LLD-admin §1.5](LLD-admin.md#15-the-summary-of-a-consumer-name)). Its frame:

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

- **Bars for the writes of the last minute** per source and stream, on the scale of the busiest: the
  consumer's activity, which a `marks` count (it only grows) cannot show. As tandem-cli bars the live states
  only, never the totals.
- **`APPLIED/S`** per partition: the difference of the highest offsets between two frames over the
  difference of their `readAt`, blank on the first frame. Duplicates do not move it; a negative one follows a
  reset. Named for what it counts: records applied, not records read.
- **`LAST_APPLIED`** per partition: the age of the partition's `lastWriteAt` at `readAt`. A partition is
  **held** when it is older than the recent window (a minute) while its stream has writes in that window: the
  other partitions move, this one waits, which is what a record retried in place looks like. A held
  partition's age is yellow, and it is kept among the 20 rows of a frame whatever its rate. A yellow note under
  the table names the held partitions (every one, shown or not) and what a held partition is: a colour alone
  warns without a reason. A stream with no
  write in the window holds no partition: nothing arriving and every instance stopped look the same from the
  marks, and only Kafka's lag tells them apart (guide, "Is the consumer stuck?").
- **The reset note**: within an hour of a `RESET` that lowered marks (the latest operation of the summary), a
  partition whose `APPLIED/S` is `0.0` brings a note under the table: the consumer may be reading again events
  it applied, which are duplicates and write nothing, and the group's lag in Kafka says whether it reads. A
  guess, worded as one: the marks keep no trace of a duplicate, and offsets moved without a reset go unseen.
  Wrapped at 78 columns, as a frame's error.
- **At most 20 streams and 20 partitions** in a frame: a frame taller than the terminal cannot be redrawn in
  place. Beyond 20, the frame shows the 20 most active (streams by writes of the last minute, partitions by
  `APPLIED/S`, held ones first) **in their usual order**, by source and stream, then partition, and ends with
  `and N quieter streams` or `and N slower partitions`. Which rows appear follows the traffic, where a row sits
  does not: sorted by traffic, rows of similar activity would swap places at every frame and the eye would
  lose them. A row moves only when it enters or leaves the frame. `--output json` has every one.

## 3. Connection and authentication

As tandem-cli §4, with the prefix `TANDEM_INBOX_ADMIN_`:

| Setting | Flag | Variable |
|---|---|---|
| Base URL, required | `--base-url` | `TANDEM_INBOX_ADMIN_URL` |
| Bearer token | `--token` | `TANDEM_INBOX_ADMIN_TOKEN` |
| API key (`X-API-Key`) | `--api-key` | `TANDEM_INBOX_ADMIN_API_KEY` |
| Extra header, repeatable | `--header 'K: V'` | |
| CA bundle | `--ca-cert` | `TANDEM_INBOX_ADMIN_CA_CERT` |
| Skip TLS verification, warned on stderr | `--insecure` | |
| Request timeout, default `60s`, `0` none | `--timeout` | |

No credential is required; the proxy environment is honoured; no config file.

## 4. Confirmations

| Command | Confirmation |
|---|---|
| `marks skip` | Yes: the event's effect is never applied. On a terminal, a prompt naming the aggregate and the id; otherwise `--yes`, or exit 7 before any request. |
| `marks reset`, `marks delete` (not `--dry-run`) | Yes, and it is the acknowledgement that every instance of the consumer is stopped: `--yes` sends `acknowledgeConsumerStopped: true`. On a terminal without `--yes`, the CLI first sends the dry run, prints the count and the age of the latest write, then asks "Every instance of the consumer is stopped, and N marks will be ...?". Without a terminal and without `--yes`, exit 7 before any request. |
| `--dry-run`, `marks get`, `operations list` | No. |

A latest write younger than a minute is printed in the prompt in red, with "the consumer may still be
running". The prompt reads stdin only when stdout and stdin are terminals.

## 5. Output

As tandem-cli §6: `--output human` (default) or `json`, json the response body unchanged.

- Human: `key: value` for a mark and a result, a table for operations; times as RFC 3339 in UTC plus an age
  (`12s ago`); a page with a `nextCursor` ends with `next page: --cursor=<value>`; never followed by itself.
- Every value from the server is written with its control characters escaped; JSON is written without
  HTML escaping (`<`, `>`, `&` stay as they are).
- Colour on a terminal only, with `NO_COLOR` unset and `TERM` not `dumb`, on the field that answers "is this
  normal": `lastWriteAt` red under a minute, the operation's `kind` (`SKIP` yellow, `RESET` and `DELETE`
  red). Labels and counts stay plain.

## 6. Exit codes

Keyed on the problem slug, never on the status alone, numbered as tandem-cli's where the meaning is the same:

| Code | Meaning | Trigger |
|---|---|---|
| 0 | Success | 2xx |
| 1 | Unexpected | `internal-error`, any response it cannot classify |
| 2 | Usage | Flags and arguments; a missing base URL |
| 3 | Unauthorized | `401` and `403`, whatever the body: they are the host's |
| 4 | Not found | `not-found` |
| 5 | Invalid parameter | `invalid-parameter`, `unsupported-media-type`, `not-acceptable` |
| 7 | Confirmation required or declined | The local gate of §4; `consumer-stop-not-acknowledged` |
| 8 | Connection failure | No HTTP response: DNS, TCP, TLS, timeout |
| 9 | Store unavailable | `store-unavailable` |

Code 6 (tandem-cli's conflicts) is unused: this API has none.

## 7. The logo, the help, the manual

- **The root help opens with the Tandem Inbox logo as pixel art**, as tandem-cli §9: the mark of
  `docs/tandem-inbox-logo.svg` on an 8 pixel grid (the two chevrons in blue, teal, orange and pink, the
  high-water mark as a bar in the terminal's foreground, the two lanes in blue and green), beside the name
  in 8x8 bitmap letters on two rows, `Tandem` over `Inbox`: 8 lines high, 69 columns wide. Half block
  characters, two square pixels per cell; colours from the 256 colour palette.
- Behind the colour gate the logo draws itself from left to right in 0.7 s, the name lit by a sweep of the
  logo's colours as the front crosses it; each frame only adds pixels and is written over the previous one,
  the cursor stays visible. Without colour the logo prints at rest. Printed by the help function of the root
  command only, never put in `Long`.
- The root help's `Long` carries the short copyright and licence notice; `--version` prints the CLI's version
  and the API major version it speaks (`tandem-inbox-cli 0.1.0 (Admin API v1)`).
- **The manual is generated** from the command tree by `cmd/gendocs` into `guide/cli-reference/`, one page per
  command, without the date stamp, so it is published with the user guide on Read the Docs. CI regenerates it
  and fails on a difference.

## 8. Tests

As tandem-cli §10: each command end to end through `cobra` against an `httptest` server with canned
responses under `testdata/`, asserting stdout, stderr and the exit code; no mock of the client.

- Every test runs with the `TANDEM_INBOX_ADMIN_*` variables, `NO_COLOR`, `TERM` and the proxy variables
  cleared, so a developer's environment never changes a result.
- Cases carried from tandem-cli's corrections: control characters escaped in human output, JSON not HTML
  escaped, the proxy environment honoured, the root help with and without colour, an interrupted watch.
- **End to end** (`go test -tags e2e ./e2e`): PostgreSQL and the standalone server's image started with
  `docker compose` (`apps/tandem-inbox-cli/e2e/compose.yaml`), the schema applied, a mark inserted, then
  every command run as a built binary: get, skip, a reset dry run and a reset with `--yes`, the operations
  listed with the operator `unauthenticated`. Its CI job builds the server image from the same commit.

## 9. Distribution and versioning

As tandem-cli §9 and §9.1: `goreleaser` builds `darwin/arm64`, `linux/amd64`, `windows/amd64` with checksums,
`gh release create --latest=false` publishes them, from `cli-release.yml` on tags `cli-v*`. The CLI is versioned
independently of the library: its contract is the Admin API's major version. Its semver covers command and flag
names, environment variables and exit codes, not the json output (the API's) nor the human rendering.

## 10. CI

A `cli` job: `make generate` and `make docs` with `git diff --exit-code`, `make lint`, `make test` (race
detector). A `cli-e2e` job: the server's jar and image built with Gradle and Docker, then the end to end test.

## 11. Decisions to confirm

Taken during the LLD of increment 12 without the user's confirmation:

1. A binary of its own, `tandem-inbox-cli`, in this repository; commands of `tandem-cli` stay a proposal.
2. Flags for every selector, no positional arguments.
3. Two live views: `marks summary --watch`, the dashboard of a consumer name as tandem-cli's
   `outbox summary --watch`, added after the first cut, and `marks get --watch` for
   one aggregate.
4. Skip confirmed as well as reset and delete; for reset and delete the confirmation is the acknowledgement
   of the stopped consumer, preceded by the dry run.
5. Exit code 9 for `store-unavailable`; 401 and 403 both exit 3, read from the status since their body is
   the host's.
6. The logo with the name on two rows, to stay within 80 columns.
7. The manual generated into the user guide (`guide/cli-reference/`), not kept beside the code.
8. The end to end test against the standalone server's image, in CI.
9. The summary's dashboard: `5s` by default rather than tandem-cli's `2s`, bars for the writes of the last
   minute, offsets per second from the store's clock, at most 20 rows of each kind in a frame: the most active,
   kept in order of name.
10. A watch gives up after `--error-timeout`, `30s` of failed readings in a row, added after a test:
    tandem-cli's watch retries forever and kept printing `connection refused` once the server was gone. A
    healthy watch has no time limit. The name and the default are this CLI's; tandem-cli could take the same
    flag.
11. The dashboard's partition table: `OFFSETS/S` renamed `APPLIED/S`, and `LAST_APPLIED` added with a held
    partition in yellow, added to answer ("how do I tell from the CLI that a consumer is stuck?"). It needs
    `lastWriteAt` per partition in the summary, an addition within `/v1` (LLD-admin §1.5). Telling "nothing
    arrives" from "every partition stuck" stays Kafka's lag, which the API does not read.
12. The reset note on the dashboard, added to explain an `APPLIED/S` at zero while duplicates are
    discarded. A guess from the latest operation rather than a reading; the reading is increment 14 of the
    roadmap (the read position per partition), left for later.
