# Tandem Inbox: API Stability and Compatibility

Status: draft. Part of the [HLD](HLD.md); decisions only, the reasoning is in
[background.md](background.md#13-api-stability). Modelled on Tandem's
`../docs/HLD-api-stability.md`.

## 1. What 1.0.0 freezes

From 1.0.0, semantic versioning covers these contracts. Before it, a minor may
change any of them, declared in the release notes, and a patch changes none. A released changeset is immutable in
0.x too.

| Contract | What it covers |
|---|---|
| Java API | The public types of the published library modules, outside any `internal` package. |
| Database schema | The `tandem_inbox_*` tables and the changelog location ([HLD-data-model](HLD-data-model.md)). |
| Message reading | The envelopes read by the built in readers, and their header names ([HLD §2.1](HLD.md#21-envelope-readers)). |
| Configuration | Every `tandem.inbox.*` property on Spring and Quarkus, with its type and default. |
| Names | Metric names with their types, units and tag keys; span names and attribute keys; logger names at package level; each jar's `Automatic-Module-Name`; autoconfiguration class names. |
| Admin API | Its `/v1` OpenAPI contract, [admin-api.openapi.yaml](admin-api.openapi.yaml), with its problem slugs ([HLD-admin](HLD-admin.md)). |
| CLI | Command and flag names, environment variables, exit codes of `tandem-inbox-cli`, under its own version ([HLD-admin §5](HLD-admin.md#5-the-cli)). |

- **Defaults are part of the contract**: a default changes only in a major version.
- **The guarantee is part of the contract**: a change that lets an event's effect be applied twice, or
  lost, under the stated prerequisites is breaking, whatever the gates report.
- **Not frozen**: log and exception messages, `toString` output, timings, `internal` packages, and the
  unpublished modules (`tandem-inbox-benchmark`, the examples).

**What 1.0.0 waits for.** The first release is `0.1.0`. `1.0.0` goes through release candidates, and the first
one is tagged when:

- the changes that alter a contract are decided, first of all whether a skip raises the mark
  ([backlog](backlog.md) item 4);
- the decisions still `Open` in [decisions.md](decisions.md) that touch a contract of the table are confirmed;
- the published figures come from the reference host ([release-checklist](release-checklist.md));
- applications outside this repository have used it, and what they reported is settled.

## 2. Interfaces and evolution

- Every public interface states its kind in its Javadoc, as in Tandem: an **SPI** (the application or
  a third party implements it: the handler, the envelope reader, the mark store, the transaction
  context), where a new method
  is always `default`; or **provided** (the library implements it: `Inbox`, `InboxAdmin`), where a minor
  may add abstract methods.
- Records and enums grow by addition; every public enum asks callers for a `default` branch.
- Every contract evolves additively; readers are tolerant (unknown headers and fields ignored).

## 3. Gates

Each contract has a build gate that compares the build with the latest release, or with a committed
reference file, and fails on an incompatible change: binary compatibility of the Java API, released
changesets unchanged, the configuration metadata, a reference file of metric and span names, and the
OpenAPI document once it exists. The gates start at the first release (increment 5).

## 4. Supported versions

Floors, which rise only by decision, in a minor version, with the reason in the release notes.

| Platform | Floor | Exercised in CI |
|---|---|---|
| Java | 17 | 17 and the latest LTS |
| PostgreSQL | 14 | 14, 16, 18, as Tandem |
| Kafka client | 3.9 | 3.9 and the latest 4.x |
| Spring Boot | 3.3 and 4.x | The same lines as Tandem's Spring modules |
| Quarkus | Set with increment 9 | |
| MySQL, Oracle, SQL Server, MongoDB, DynamoDB | Set with their increment | |
| Tandem | 1.0.0, as the producer | The oldest and the latest supported 1.x |

The guide's compatibility chapter states the matrix and is updated in the same change as a floor.

## 5. Versioning

Tandem Inbox is versioned on its own, independently of Tandem: tags `vX.Y.Z`. Its compatibility with
Tandem is stated as a range of Tandem versions, through the message contract Tandem freezes, never
through Tandem's classes.
