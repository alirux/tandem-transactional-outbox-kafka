# tandem-jdbc

The JDBC side of Tandem: the outbox insert your application runs inside its own transaction, and the
relay engine that claims the stored rows and hands them to a transport. PostgreSQL is the baseline.

## Documentation

- [Getting Started](../../guide/getting-started.md) and [Reliability and Topology](../../guide/reliability.md).
- [LLD-jdbc](../../docs/LLD-jdbc.md) and [HLD-relay-engine](../../docs/HLD-relay-engine.md): the design.
- [Javadoc](https://javadoc.io/doc/com.codingful/tandem-jdbc/latest/index.html).
