<div align="center">

<img src="docs/tandem-rabbitmq-logo.png" alt="Tandem for RabbitMQ logo" width="200" />

# tandem-rabbitmq

</div>

A relay transport that publishes Tandem's outbox rows to a RabbitMQ exchange (AMQP 0.9.1), in place of
`tandem-kafka`. The write side, the schema and the relay engine are unchanged; only the last hop is
different, with the same order per aggregate and the CloudEvents envelope in its AMQP binding.

It is versioned on its own, outside `tandem-bom`, with tags of the form `rabbitmq-v<version>`, so it
always takes an explicit version. Each release states the oldest Tandem version it works with.

## Documentation

- [Publishing to RabbitMQ](../../guide/rabbitmq.md): the dependency, the wiring, what lands on the
  broker, keeping the order on the consumer side, upgrading.
- [LLD-rabbitmq](../../docs/LLD-rabbitmq.md): the design.
- [Javadoc](https://javadoc.io/doc/com.codingful/tandem-rabbitmq/latest/index.html).

---

*RabbitMQ is a trademark of Broadcom Inc. and/or its subsidiaries. Tandem is an independent project
and is not affiliated with or endorsed by Broadcom.*
