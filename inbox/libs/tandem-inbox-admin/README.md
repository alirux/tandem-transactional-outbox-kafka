# tandem-inbox-admin

The REST Admin API of Tandem Inbox: the operations on the marks (read a mark, summarise the marks of a consumer name,
skip an event, reset marks, delete the marks of a consumer name) and their audit trail over HTTP, on Spring MVC, embedded in a consumer's
Spring Boot application. Off by default; the application secures it.

- **Artifact**: `com.codingful:tandem-inbox-admin`.
- **Dependencies**: [tandem-inbox-spring](../tandem-inbox-spring/README.md) (its `InboxAdmin` bean). Spring Web
  MVC, `spring-tx` and `jackson-annotations` are compile only: the application brings Spring Boot 3 or 4 and its
  web starter. No Jackson binding type: the module runs with Jackson 2 or Jackson 3.
- **Contract**: [admin-api.openapi.yaml](../../docs/admin-api.openapi.yaml), the source of truth.
- **Design**: [HLD-admin](../../docs/HLD-admin.md), [LLD-admin](../../docs/LLD-admin.md) §2, §3, §5.

## What is inside

| Type | Role |
|---|---|
| `TandemInboxAdminAutoConfiguration` | Serves the API when `tandem.inbox.admin.enabled` is `true`, in a servlet application with an `InboxAdmin`. The one public type. |
| `internal.*` | The controllers, the wire records, the problems, the error handling scoped to the module. Not part of the API. |

## How it is used

Add the module and set `tandem.inbox.admin.enabled=true`; the operations are under `/tandem-inbox/admin/v1`.
Running it, securing it and calling it: [The Admin API](../../guide/admin-api.md). The same API with no
consumer is [tandem-inbox-admin-server](../../apps/tandem-inbox-admin-server/README.md); the command line over
it is [tandem-inbox-cli](../../apps/tandem-inbox-cli/README.md).

## Tests

Every response of the web tests is validated against the contract. `check` reruns the unit tests on the three
Boot lines (`bootLatestThreeTest`, `bootFourTest`), serves each operation on a stock Boot 4 classpath with
Jackson 3 (`jacksonThreeTest`), and runs the contract's gate with oasdiff (`checkOpenApi`, Docker).

```bash
./gradlew :tandem-inbox-admin:test                 # unit tests, no Docker
./gradlew :tandem-inbox-admin:integrationTest      # on PostgreSQL and MySQL, needs Docker
./gradlew :tandem-inbox-admin:check                # all of it, with the gate
```
