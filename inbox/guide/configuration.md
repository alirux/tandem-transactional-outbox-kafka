# Configuration Reference

Every property of Tandem Inbox on Spring Boot, under the prefix `tandem.inbox`. They apply to the
[Spring modules](getting-started-spring.md); the plain Java library has no configuration files. Each
property has a default, so an application that sets none runs with the values below. The table is
generated from the configuration metadata of `tandem-inbox-spring`, which an IDE also reads for
completion.

<!-- generated:start -->

| Property | Type | Default | Meaning |
|---|---|---|---|
| `tandem.inbox.consumer` | String | none | The consumer name of the Inbox bean of the plain tier, the first part of every mark's key. Without it there is no Inbox bean; the annotation tier takes the consumer group of the listener unless the annotation names one. Not blank, at most 255 characters. |
| `tandem.inbox.order-violation-policy` | OrderViolationPolicy | `discard` | What to do with a probable ordering violation: discard the record and acknowledge it, or fail, which rolls back and retries it so that its partition stops until an operator acts. Either way it is counted and logged at ERROR. |
| `tandem.inbox.retry.initial-interval` | Duration | `1s` | The first pause of the default error handler of the transport modules, before a failed record is retried in place. |
| `tandem.inbox.retry.max-interval` | Duration | `1m` | The longest pause of the default error handler. Keep it below the consumer's max.poll.interval.ms. |
| `tandem.inbox.retry.multiplier` | double | `2.0` | How much the pause of the default error handler grows after each failed attempt of the same record. At least 1. |
| `tandem.inbox.window` | int | `8` | How many recent event ids each mark keeps, to tell a duplicate from an ordering violation. At least 1. |

<!-- generated:end -->
