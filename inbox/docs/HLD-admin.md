# Tandem Inbox: Admin API and CLI

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md §26](background.md#26-the-admin-api-and-the-cli). Increment 12: layers 2 and 3 of
[HLD-recovery §3](HLD-recovery.md#3-layers), over the Java API of increment 3. Modelled on Tandem's Admin API
and `tandem-cli` (`../tandem/docs/HLD-admin-api.md`, `../tandem/docs/LLD-cli.md`), with the corrections
Tandem made after shipping them applied from the start ([background.md §26.1](background.md#261-what-tandem-corrected-after-shipping)).

## 1. Contract first

- The OpenAPI document [admin-api.openapi.yaml](admin-api.openapi.yaml) is the source of truth, written and
  reviewed before the code. The server is hand written and validated against it in its tests; the CLI's
  client is generated from it.
- Versioned in the path (`/v1`); within it every change is additive, readers are tolerant, response schemas
  are open. A breaking change goes to `/v2`, beside `/v1`.
- Gated on every build from the first release on: the document is valid, compatible with the baseline's, its
  problem slugs and server URLs unchanged ([HLD-api-stability §3](HLD-api-stability.md#3-gates)).

## 2. Operations

One endpoint per operation of [HLD-recovery §2](HLD-recovery.md#2-operations), plus the read of their
audit trail. Base path `/tandem-inbox/admin/v1`, the first part configurable.

| Operation | Endpoint | Note |
|---|---|---|
| Get mark | `GET /marks/aggregate?consumer&source&stream&aggregateId` | The mark, its last ids, its position, the time of its last write. |
| Marks summary | `GET /marks/summary?consumer` | The state of a consumer name: its marks, how many were written in the last minute, the latest write, per source and stream, the highest offset kept on each partition and its latest write, the latest operation. |
| Skip event | `POST /marks/skip` | Returns the mark after the skip. Runs with the consumer running: it is the way out of a poison event. |
| Reset marks | `POST /marks/reset` | One aggregate, a stream or a source; `dryRun`. |
| Delete marks | `POST /marks/delete` | Every mark of a consumer name; `dryRun`. |
| List operations | `GET /operations?consumer` | The audit trail (`tandem_inbox_operation`), newest first, cursor pagination. |

- **Selectors travel as fields, never as path segments**: a `ce_source` is a URI reference and holds
  slashes, which a servlet container refuses encoded in a path.
- **A reason is required on every write**, in the contract itself, as the Java API requires it.
- **The reset and the delete require `acknowledgeConsumerStopped: true`** when they are not a dry run: the
  runbook's precondition ([HLD-recovery §2](HLD-recovery.md#2-operations)) stated by the caller, since the
  API cannot see the consumer. Their response, dry run included, carries the time of the latest write to the
  selected marks, so a consumer still applying events shows up before the write.
- **The operator** written in the audit record is the authenticated principal's name, or `unauthenticated`
  when the host authenticates no one. Never a value the caller declares.
- Not exposed: moving Kafka offsets (Kafka's own tools, [background.md §4.4](background.md#44-why-a-java-api-first-then-rest-and-a-cli)),
  a search over the marks, the durable mode's messages (not built).

## 3. Errors

- Every response under the base path that is not a success is an RFC 9457 problem
  (`application/problem+json`), including the ones no controller sees: an unknown path, a method the path
  does not define, an unacceptable `Accept`, a body of another media type.
- The `type` is `https://tandem.codingful.com/inbox/problems/{slug}`; the slug is the stable identifier and
  each one has its page in the site section ([HLD-documentation §3](HLD-documentation.md#3-site)), checked by
  a test.
- `400` only for a value of the request (a parameter, a field, an unreadable body); a failure of the store is
  `503 store-unavailable`, anything else `500 internal-error`. Every parameter the server parses declares its
  `400` in the contract.

## 4. Deployment and security

- **Off by default**: served only when `tandem.inbox.admin.enabled` is exactly `true`. When off, no endpoint
  and no bean.
- **Embedded**: module `tandem-inbox-admin`, inside the consumer's Spring Boot application, on Spring MVC.
  Skip and get work there while the consumer runs.
- **Standalone**: `tandem-inbox-admin-server`, a Spring Boot application with the module and a datasource
  and no consumer, shipped as a container image and an executable jar. It is how a reset or a delete runs
  while every instance of the consumer is stopped, and the target of the CLI's end to end tests.
- **Security is the host's**: Tandem Inbox ships the endpoints, not the authentication. The contract declares
  bearer and API key schemes as the expected shape.
- **Audit**: every write is recorded in `tandem_inbox_operation` and logged at `INFO` by the Java API
  ([LLD-core §12.2](LLD-core.md#122-inboxadmin-provided)); reads are not logged.
- The embedded module never touches the host's own controllers or errors: its error handling is scoped to its
  package and to its base path.

## 5. The CLI

`tandem-inbox-cli`: a frontend over the REST API, never a second control path. It holds no database access,
so its writes leave the same audit trail as any HTTP call.

- **Aligned with `tandem-cli`**: Go, `cobra`, a client generated with `oapi-codegen`, resource and verb
  commands (`tandem-inbox-cli marks get|summary|skip|reset|delete`, `operations list`) with flags named after the
  contract's fields, the same connection flags and environment variables under a `TANDEM_INBOX_ADMIN_`
  prefix, `human` and `json` output, exit codes keyed on the problem slug, the same colour rules, the root
  help opening with the Tandem Inbox logo drawn in, the user manual generated from the command tree.
- **Confirmations**: skip, reset and delete ask before writing on a terminal and need `--yes` elsewhere. For
  reset and delete the confirmation is the acknowledgement that the consumer is stopped, shown with the dry
  run's count and the time of the latest write.
- **Live views**, as `tandem-cli outbox summary --watch`: `marks summary --watch` is the dashboard of a
  consumer name (the writes of the last minute per stream as bars, each partition's offset and how fast it
  moves), `marks get --watch` the mark of one aggregate, how a reprocessing is followed.
- **Distribution**: binaries for macOS (arm64), Linux and Windows (amd64) on the GitHub release, tagged
  `cli-v*`, versioned independently of the library: the CLI follows the API's major version.
- Commands inside Tandem's `tandem-cli`, once the projects share a repository, stay a proposal
  ([tandem-proposals.md](tandem-proposals.md)).

## 6. Done means

Beyond [HLD §6](HLD.md#6-increments): the contract and its gate, the module and the standalone server with
their tests on the three Boot lines and on a stock Boot 4 classpath (Jackson 3), the CLI with its tests and
an end to end run against the standalone server, the guide's chapters (Admin API, CLI and its reference),
the problem pages, the Spring example serving the API.

## 7. Open questions

- A search over the marks of a source (after a regression of the producer's ids), if operators ask for it.
- The durable mode's message operations ([HLD-modes §3](HLD-modes.md#3-durable-opt-in-later)).
- Config file and profiles in the CLI, as in `tandem-cli`: deferred until an operator needs more than one
  endpoint per context.
