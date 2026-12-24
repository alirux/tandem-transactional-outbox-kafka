<!-- Generated from guide/configuration.md by `./gradlew generateSkillReferences`. Do not edit. -->

# Configuration Reference

Every property of Tandem Inbox on Spring Boot, under the prefix `tandem.inbox`. They apply to the
[Spring modules](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/); the plain Java library has no configuration files. An
application that sets none runs with the defaults below; the two without one are off until set. The table is
generated from the configuration metadata of `tandem-inbox-spring`, which an IDE also reads for
completion.

<!-- generated:start -->

| Property | Type | Default | Meaning |
|---|---|---|---|
| `tandem.inbox.consumer` | String | none | The consumer name of the Inbox bean of the plain tier, the first part of every mark's key. Without it there is no Inbox bean; the annotation tier takes the consumer group of the listener unless the annotation names one. Not blank, at most 255 characters. |
| `tandem.inbox.logging.mdc` | Boolean | `true` | Whether the transport modules put the ids of the event (ce_id, ce_subject, ce_source and, when the record has them, correlation_id and trace_id) in the SLF4J MDC around the handler, so the application's own log lines carry them. |
| `tandem.inbox.order-violation-policy` | OrderViolationPolicy | `discard` | What to do with a probable ordering violation: discard the record and acknowledge it, or fail, which rolls back and retries it so that its partition stops until an operator acts. Either way it is counted and logged at ERROR. |
| `tandem.inbox.retry.initial-interval` | Duration | `1s` | The first pause of the default error handler of the transport modules, before a failed record is retried in place. On Spring Kafka a retry comes at least one second after the last failure on the same consumer thread, whatever this value, so that the other partitions are read in between. |
| `tandem.inbox.retry.max-interval` | Duration | `1m` | The longest pause of the default error handler. Only the partition of the failed record waits. |
| `tandem.inbox.retry.multiplier` | double | `2.0` | How much the pause of the default error handler grows after each failed attempt of the same record. At least 1. |
| `tandem.inbox.retry.skip-after-attempts` | int | none | When set, the default error handler stops after that many attempts of a record in all and performs the recorded skip of the record: its mark is raised and the skip is recorded with its reason, so that it is never an unrecorded skip. Unset, a failed record is retried without limit. At least 1. |
| `tandem.inbox.window` | int | `8` | How many recent event ids each mark keeps, to tell a duplicate from an ordering violation. At least 1. |

<!-- generated:end -->

The [Admin API](https://tandem-inbox.readthedocs.io/en/latest/admin-api/) has two properties of its own, generated from the metadata of
`tandem-inbox-admin`:

<!-- generated:admin:start -->

| Property | Type | Default | Meaning |
|---|---|---|---|
| `tandem.inbox.admin.base-path` | String | `/tandem-inbox/admin` | The base path of the Admin API; the operations are under it, after /v1. Starts with / and does not end with it. |
| `tandem.inbox.admin.enabled` | Boolean | `false` | Whether the Admin API is served. Only the value true turns it on: it is an open surface that writes the marks, secured by the application. |

<!-- generated:admin:end -->
