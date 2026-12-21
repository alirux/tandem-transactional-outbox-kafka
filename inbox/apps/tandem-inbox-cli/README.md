# tandem-inbox-cli

The command line of Tandem Inbox: a frontend over the [Admin API](../../guide/admin-api.md), never a second
control path. It holds no database access. Aligned with Tandem's `tandem-cli`: the same flags, output modes and
exit codes for the same failures, and the root help opens with the logo drawn in.

- **Module**: Go (`go.mod`), outside the Gradle build. Path `github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli`.
- **Dependencies**: `cobra`, and the client generated from [admin-api.openapi.yaml](../../docs/admin-api.openapi.yaml)
  by `oapi-codegen` (pinned in `tools/`, a module of its own).
- **Released**: binaries on the GitHub release of an `inbox-cli-v*` tag, versioned on its own: it follows the Admin API's
  major version, not the library's.
- **Design**: [LLD-cli](../../docs/LLD-cli.md).

## What is inside

| Path | Role |
|---|---|
| `internal/cmd` | The commands (`marks get/summary/skip/reset/delete`, `operations list`), confirmations, the live views, the logo. |
| `internal/client` | The generated client; `generated.go` is committed. |
| `internal/auth`, `internal/output`, `internal/exitcode` | Connection and TLS, the human and json renderers, the exit codes. |
| `cmd/gendocs` | Writes the command reference into [guide/cli-reference](../../guide/cli-reference/tandem-inbox-cli.md). Never released. |
| `e2e` | The end to end test against the standalone server's image and PostgreSQL. |

## How it is used

Installing, connecting and every command: [The Command Line](../../guide/cli.md).

## Build and tests

```bash
make build          # bin/tandem-inbox-cli
make test           # every command against canned answers, race detector
make lint           # golangci-lint, pinned, on the go.mod Go version
make generate docs  # regenerate the client and the guide's reference; CI fails on a difference
make e2e            # needs the image tandem-inbox-admin-server:local and Docker
```
