# Compatibility

Which versions of Java, PostgreSQL, MySQL, Kafka, Spring Boot and Tandem Tandem Inbox runs on, which of them
the build exercises, what version 1.0.0 freezes, and how a break is announced.

!!! question "The question this page answers"
    **Can I use Tandem Inbox with my platform versions, and what will it never change under me?**

## 1. The matrix

A floor is the oldest version the library is built and supported against. It rises only by a decision,
in a minor version, with the reason in the release notes. The right column is what the build runs on every
change; a version that is not in it is a claim, not a fact.

| Platform | Floor | Exercised by the build |
|---|---|---|
| Java | 17 | 17 (the build), and 25 (the unit and integration tests of every library) |
| PostgreSQL | 14 | 14, 16 and 18 (the integration tests, with Testcontainers) |
| MySQL (**Since 0.2**) | 8.4 and 9.7, the LTS lines | 8.4 and 9.7 (the integration tests, with Testcontainers) |
| Kafka client (`kafka-clients`) | 3.9 | 3.9 and 4.2.2 (the integration tests) |
| Spring Boot | 3.3 | 3.3 (compiled against), the latest 3.5, and 4.1 (the unit tests of the Spring modules) |
| Micrometer | 1.13 | 1.13 (what Spring Boot 3.3 manages) |
| OpenTelemetry API | 1.38 | 1.38 (the API only, never the SDK) |
| Tandem, as the producer | 1.0.0-rc.3 and later | 1.0.0-rc.3 (the integration tests produce events with it) |
| Quarkus, RabbitMQ, MariaDB, Oracle, SQL Server, MongoDB, DynamoDB | Not supported yet | |

Notes on the rows:

- **One artifact serves Spring Boot 3 and 4.** The Spring modules are compiled once against the floor
  and their unit tests rerun on the latest 3.x line and on 4.x. Spring itself is never brought by the
  library: the application's own version is the one used.
- **Kafka.** Your application brings `kafka-clients`; the library is built against 3.9 and tested with
  4.2.2. A broker is only touched by your client, so any broker your client supports is fine. Share
  groups (KIP-932) are not supported at any version ([Prerequisites](prerequisites.md#3-one-consumer-at-a-time-per-aggregate)).
- **PostgreSQL.** Any distribution of 14 or later, managed or self-hosted, is the same SQL as the
  matrix: the mark is one conditional `INSERT ... ON CONFLICT DO UPDATE` statement, with no extension and no
  special feature. The JDBC driver is never a
  dependency of the library: you bring `org.postgresql:postgresql` (the build uses 42.7).
- **MySQL.** An older version, 8.0 included, and MariaDB are refused at the first use; any other newer than
  8.4, such as an Innovation release, runs with a `WARN`, untested. The `tandem-inbox-admin-server`
  image reaches PostgreSQL only. You bring the driver,
  `com.mysql:mysql-connector-j` (the build uses 9.7). What else differs is in [On MySQL](mysql.md).
- **Java.** The libraries target 17. `tandem-inbox-core` has no dependency but the JDK. The benchmark of
  the project runs on a newer JDK of its own and is not part of what you depend on.

## 2. Tandem as the producer

Tandem Inbox depends on the **message contract** Tandem publishes, never on its classes. It reads the
CloudEvents headers `ce_source`, `ce_id` and `ce_subject` (and, when present, `ce_time`, `traceparent`
and `correlation-id`) of a Kafka record, and, with `TandemRawReader`, the `tandem-id` header and the key
of Tandem's raw envelope. Headers it does not know are ignored.

So the supported range of Tandem is a range of the contract: **from `1.0.0-rc.3`**, the version the
integration tests produce real events with, **to any later release** that keeps those headers. Tandem
freezes the header names from its 1.0.0. The property the mark also needs, `ce_id` increasing within an
aggregate under serialized writers (the producer's [prerequisites](prerequisites.md)), is part of that
contract from Tandem `1.0.0-rc.4`: its published message contract states it, and a Tandem that moved it
would be a break of the contract, not a choice of the consumer. Earlier releases behave the same, without
the written promise.

You do not need Tandem's artifacts on the consumer's classpath. The two sides are versioned
independently: a new Tandem needs no new Tandem Inbox, and the reverse.

## 3. What 1.0.0 freezes

From `1.0.0`, [semantic versioning](https://semver.org/) covers the contracts below. Before it, a
minor version (`0.1` to `0.2`) may change any of them, with the change and what to do about it in the release
notes; a patch version (`0.1.0` to `0.1.1`) never does. A released database changeset stays as it is in any
case. The build already checks the contracts against the previous release.

| Contract | What it covers |
|---|---|
| Java API | The public types of the published modules, outside any `internal` package. |
| Database schema | The `tandem_inbox_*` tables and the location of the changelog. A released changeset never changes; evolution is a new additive changeset. |
| Message reading | The envelopes the built in readers read, and their header names. |
| Configuration | Every `tandem.inbox.*` property, with its type and default ([the reference](configuration.md)). |
| Names | Metric names with their types, units and tag keys; span names and attribute keys; logger names at package level; the `Automatic-Module-Name` of each jar; the names of the autoconfiguration classes. |

Three rules go with it:

- **Defaults are part of the contract.** A default changes only in a major version.
- **The guarantee is part of the contract.** A change that lets an event's effect be applied twice, or
  lost, under the stated [prerequisites](prerequisites.md) is a breaking change, whatever the build
  reports.
- **Not frozen:** log and exception messages (alert on the level and the type, not on the text),
  `toString` output, timings, the `internal` packages, and the modules that are not published: the
  examples and the benchmark.

Interfaces say their kind in their Javadoc. An **SPI** is implemented by you (the handler, the envelope
reader, the mark store, the transaction context): a method added to it is always a `default` one, so
your implementation keeps compiling. A **provided** interface is implemented by the library (`Inbox`,
`InboxAdmin`): a minor version may add methods to it, so do not implement it yourself; a test double is
better written with the helpers of [`tandem-inbox-test`](testing.md). Records and enums grow by addition,
so a `switch` over an enum, such as `Outcome`, keeps a `default` branch.

## 4. How a break is announced

A change to a frozen contract is a major version, with these safeguards:

1. **The build refuses an unannounced break.** Binary compatibility of the Java API, the released
   changesets of the schema, the configuration metadata, the list of metric and span names, and the
   modules of the BOM are each compared with the latest release, and the build fails on a difference.
   On PostgreSQL the build also runs the latest release on a database it filled and the new schema
   upgraded, as in a rolling upgrade.
2. **A deliberate break is declared.** It is written, with the reason, in `gradle/accepted-breaks.txt`
   in the same change. The file names the release it is relative to and one line per break: the check,
   the module, the item and the line that will appear in the release notes. An entry that matches nothing
   fails the build too.
3. **The release notes are made from that file.** Every break of a release is listed in its notes on
   GitHub, so reading the notes of a major version is reading the full list.
4. **Floors** (the matrix above) rise only in a minor version, with the reason in the release notes, and
   this page is changed in the same commit.

What to do on your side:

- Import the [BOM](index.md#adding-it-to-your-build) and declare the modules without a version, so every
  module of the same release moves together.
- Read the release notes before a major version, and run [the redelivery kit](testing.md#5-the-redelivery-kit)
  in your tests: it proves your handler survives redelivery whatever changed under it.
- Pin nothing in the `internal` packages. They are not frozen, and the Javadoc does not list them.

## 5. Versioning

Tandem Inbox has its own version, independent of Tandem's, and its own tags,
`inbox-vX.Y.Z`, in the repository it shares with Tandem. The first release is `0.1.0`. `1.0.0` comes, through release candidates, once applications have used the contracts
above and these no longer need to change.
