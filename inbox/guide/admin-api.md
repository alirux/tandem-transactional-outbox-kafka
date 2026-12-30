# The Admin API

The operations on the marks over HTTP: read the mark of an aggregate, see the state of a consumer name,
skip a poison event, reset marks to
reprocess events, delete the marks of a consumer name, and read who did what. The same operations as
[`InboxAdmin`](recovery.md#2-the-operations), for the people who handle an incident without write access to
the production database.

!!! question "The question this page answers"
    **How do I expose the operations on the marks over HTTP, safely, and call them?**

The contract is an OpenAPI document,
[`admin-api.openapi.yaml`](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/inbox/docs/admin-api.openapi.yaml): the
reference for every field, bound and error. The [command line](cli.md) is a frontend over it.

## 1. Two ways to run it

| | Embedded | Standalone |
|---|---|---|
| What | `tandem-inbox-admin` in your consumer's Spring Boot application | `tandem-inbox-admin-server`, an image with the API and no consumer |
| Reads, skip | Yes, while the consumer runs | Yes |
| Reset, delete | Only with every instance of the consumer stopped, so the API stops with it, unless the application keeps running with its listeners stopped | Yes: the consumer can be stopped while the API runs |
| Security | Your application's | Its network, or your own image built on it |

A skip is the way out of a poison event, so it runs with the consumer running: the embedded API covers it.
A reset needs every instance of the consumer stopped ([Recovery](recovery.md#5-runbook-reprocess-after-a-handler-bug)):
that is what the standalone server is for.

## 2. Embedded

Add the module beside `tandem-inbox-spring-kafka` (versions from the BOM):

```xml
<dependency>
    <groupId>com.codingful</groupId>
    <artifactId>tandem-inbox-admin</artifactId>
</dependency>
```

Your application needs Spring MVC (`spring-boot-starter-web`, or `spring-boot-starter-webmvc` on Boot 4).
Then switch it on:

```properties
tandem.inbox.admin.enabled=true
```

Only the value `true` serves it: any other value, `yes` included, leaves it off. The operations are under
`/tandem-inbox/admin/v1`; `tandem.inbox.admin.base-path` moves them ([Configuration](configuration.md)). At
startup one `INFO` line says where the API is served.

The module never touches your own controllers or your own error pages: its error handling applies to its
paths only.

## 3. Standalone

The image `ghcr.io/alirux/tandem-inbox-admin-server`, tagged with the library's version, and the same
application as an executable jar on the GitHub release. It reaches the consumer's database and nothing else:

```bash
docker run --rm -p 8080:8080 -p 8081:8081 \
  -e SPRING_DATASOURCE_URL=jdbc:postgresql://db.internal:5432/billing \
  -e SPRING_DATASOURCE_USERNAME=inbox_admin \
  -e SPRING_DATASOURCE_PASSWORD=... \
  ghcr.io/alirux/tandem-inbox-admin-server:<version>
```

- **Port 8080** serves the API, **8081** the probes: `/actuator/health/liveness` and
  `/actuator/health/readiness`.
- **PostgreSQL only**: the image carries no other driver. With the marks on [MySQL](mysql.md), use the embedded API.
- **The schema is yours**: the server applies none. Without the Tandem Inbox schema at version 3 or later it
  does not start.
- **The database user** needs `SELECT`, `INSERT`, `UPDATE`, `DELETE` on `tandem_inbox_mark` and
  `INSERT`, `SELECT` on `tandem_inbox_operation`, `SELECT` on `tandem_inbox_meta`. Nothing of your business
  tables.
- Every Spring Boot property applies, as environment variables (`SERVER_PORT`, `TANDEM_INBOX_ADMIN_BASE_PATH`).

## 4. Security

Tandem Inbox ships the endpoints, not the authentication. An open Admin API lets anyone who reaches it
change which events your consumer applies.

- **Embedded**: put the paths behind your application's security. With Spring Security, a resource server
  or Basic authentication on `/tandem-inbox/admin/**`, and CSRF disabled for those paths, since the API is
  called with `POST` by tools, not by a browser form.
- **Standalone**: keep it on an internal network, or build your own image on it with Spring Security added.

The **operator** written in the audit trail is the authenticated principal's name. When your security
authenticates no one, the API writes `unauthenticated`: a trail full of it says the API ran open. The
caller never chooses the operator.

## 5. The operations

| Operation | Request | Answer |
|---|---|---|
| Read a mark | `GET /marks/aggregate?consumer=&source=&stream=&aggregateId=` | The mark, its last ids, its skipped ids (`skippedIds`, absent when there is none), its position, `updatedAt`. `404` when there is none. |
| Summarise a consumer name | `GET /marks/summary?consumer=` | Its marks, how many were written in the last minute, the latest write, the same per source and stream, the highest offset kept on each partition and when it was last written, the latest operation. |
| Skip an event | `POST /marks/skip` with `consumer`, `source`, `stream`, `aggregateId`, `eventId`, `reason` | The mark after the skip: its value unchanged, `eventId` among `skippedIds` when it is above it. |
| Reset marks | `POST /marks/reset` with `consumer`, `source`, optional `stream` and `aggregateId`, `fromId`, `reason`, `dryRun`, `acknowledgeConsumerStopped` | How many marks were (or would be) changed, and `lastWriteAt`. |
| Delete marks | `POST /marks/delete` with `consumer`, `reason`, `dryRun`, `acknowledgeConsumerStopped` | How many marks were (or would be) removed, and `lastWriteAt`. |
| Read the trail | `GET /operations?consumer=&limit=&cursor=` | The operations, newest first, and a `nextCursor` while there are more. |

```bash
curl -s -X POST https://billing.internal/tandem-inbox/admin/v1/marks/skip \
  -H 'Content-Type: application/json' -H "Authorization: Bearer $TOKEN" \
  -d '{"consumer":"billing","source":"/orders","stream":"orders","aggregateId":"order-7",
       "eventId":42,"reason":"INC-1234: payload rejected by the tax service"}'
```

- **The summary reads every mark of the consumer name**: about a quarter of a second per million marks on
  PostgreSQL. Poll it every few seconds, not in a loop. Its times are the database's clock (`readAt`).
- **Selectors are values**, in the query or the body, never in the path: a `ce_source` holds slashes.
- **A reason is required** on every write, at most 1000 characters. It is written in the audit trail and
  the log: never put a secret or a payload in it.
- **Reset and delete need `acknowledgeConsumerStopped: true`** unless `dryRun` is `true`. The API cannot see
  your consumer; you state that it is stopped. Send the dry run first: its `lastWriteAt` is the latest write to
  the selected marks, by the consumer or by an operation. A time a few seconds old says the consumer is still
  applying events.
- Unknown fields in a request are ignored, and a client should ignore unknown fields in an answer: the
  contract grows by addition within `/v1`.

## 6. Errors

Every error is an [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457.html) problem, sent as
`application/problem+json`, also for an unknown path or a wrong method. Match on the `type`, whose last part
is a stable slug; each has a page.

| Status | Slug | Meaning |
|---|---|---|
| 400 | [`invalid-parameter`](https://tandem.codingful.com/inbox/problems/invalid-parameter) | A value of the request; the `detail` names the field. |
| 400 | [`consumer-stop-not-acknowledged`](https://tandem.codingful.com/inbox/problems/consumer-stop-not-acknowledged) | A reset or a delete without the acknowledgement. |
| 404 | [`not-found`](https://tandem.codingful.com/inbox/problems/not-found) | No mark for that aggregate, or no such path. |
| 405 | [`method-not-allowed`](https://tandem.codingful.com/inbox/problems/method-not-allowed) | The `Allow` header lists the methods of the path. |
| 406 | [`not-acceptable`](https://tandem.codingful.com/inbox/problems/not-acceptable) | The `Accept` header admits no JSON. |
| 415 | [`unsupported-media-type`](https://tandem.codingful.com/inbox/problems/unsupported-media-type) | The body is not sent as JSON. |
| 500 | [`internal-error`](https://tandem.codingful.com/inbox/problems/internal-error) | Unexpected; the application's log has it. |
| 503 | [`store-unavailable`](https://tandem.codingful.com/inbox/problems/store-unavailable) | The database failed; nothing was written. |

`401` and `403` come from your security, with its own body.

## 7. Compatibility

The `/v1` contract is frozen from the first release on: fields, operations and slugs are only added. A
breaking change would ship under `/v2` beside `/v1`. The build checks every change of the document against the
released one ([Compatibility](compatibility.md)).
