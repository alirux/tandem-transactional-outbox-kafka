<!-- Generated from guide/handler-contract.md by `./gradlew generateSkillReferences`. Do not edit. -->

# The Handler Contract

`Inbox.apply(event, handler)` calls your handler for a new event and never for a duplicate. This page
says what your handler may do and what remains your job.

!!! question "The question this page answers"
    **What may my handler do, and what must I still handle myself?**

## 1. The three rules

1. **All the state it changes goes through the current transaction.** Use the connection that
   `JdbcTransactions.run` gave you: same database, same connection. A write elsewhere (another
   datasource, a new transaction, a cache) is outside the guarantee: it can be applied twice, or
   survive a rollback.
2. **An effect outside the database is not covered by the transaction.** An HTTP call, an email or a
   message to another broker must either go through your own outbox, written in the same transaction,
   or carry an idempotency key derived from the event's identity (`ce_source` and `ce_id`).
3. **It does not manage the transaction.** No commit, no rollback, no failure swallowed so that it can go
   on. To fail, it throws.

```java
inbox.apply(event, () -> {
    invoices.record(connection, payload);         // rule 1: the transaction's connection
    outbox.add(connection, new SendReceipt(id));  // rule 2: a row, sent later by a relay
});                                               // rule 3: nothing else, throw to fail
```

## 2. What `apply` does

`apply` must be called inside a transaction (`JdbcTransactions.run` or `call`). It takes no transaction
argument and gives none to the handler. With no transaction active it throws `IllegalStateException`
before touching the mark: a programming error, not a failed attempt.

In order:

1. **The mark first.** The store tries to advance the mark to the event's id.
2. **The handler only if the mark advanced.** A new event runs your handler. A duplicate or an
   ordering violation does not: no handler, no data written, and `apply` returns.
3. **Rollback only on failure.** If the handler throws, the transaction is marked rollback only, so the
   mark goes back with the handler's writes, even if your code catches the exception and tries to
   commit. The exception reaches the caller.

An exception that is unchecked, or an `Error`, reaches the caller unchanged. A checked exception is
wrapped in `InboxHandlerException`, with the original as its cause. The handler's signature allows
`throws Exception`.

## 3. Outcomes

| Outcome | Meaning | Handler ran | What your loop does |
|---|---|---|---|
| `APPLIED` | New event, mark advanced. | Yes | Commit, then commit the offset. |
| `DUPLICATE` | Id at or below the mark: a redelivery or a republish. | No | The same. |
| `ORDER_VIOLATION` | Id below the mark with no sign of a redelivery: probably an unserialized producer. The event is **not** applied. | No | The same (policy `DISCARD`). It is also logged at `ERROR` and counted. |

An `Outcome` is a fact about the mark. `APPLIED` is returned before the commit; the effect is final only
when the transaction commits. If the commit fails, the exception comes from `JdbcTransactions.run`.

A transaction may carry several events: they commit or roll back together, and one failure undoes all
of them. Keep one event per transaction unless you have a reason.

You may filter events before `apply` if your handler does not care about some types. The mark only
counts what went through `apply`.

## 4. What stays with you

The mark deduplicates the delivery of one event. It does not decide these:

- **Business duplicates.** Two different events that mean the same thing (a user clicking twice) have
  two ids and are both applied.
- **A handler that tolerates being applied again.** After an operator resets a mark to reprocess, your
  handler sees old events again. It should set state, not increment it.
- **Order between aggregates.** The mark orders the events of one aggregate. Nothing orders an event of
  one aggregate against an event of another.

## 5. A transaction's connection

`JdbcTransactions` takes a connection from your `DataSource`, turns auto commit off, and binds it to the
current thread until the unit of work ends. It does not nest: calling `run` inside `run` throws
`IllegalStateException`. The isolation level is the one your `DataSource` sets; READ COMMITTED is the
expected one. Above it, on PostgreSQL, two consumers racing on one mark can end with a serialization failure; see
[Errors](https://tandem-inbox.readthedocs.io/en/latest/errors/#3-store-failures). MySQL's default is above it and raises no error: there,
[call the inbox before you read](https://tandem-inbox.readthedocs.io/en/latest/mysql/#3-call-the-inbox-before-you-read).

`run` takes work that returns nothing; `call` returns a value. Both declare `throws SQLException`.

If the work returns normally but the transaction was marked rollback only (for example your code caught
a handler's exception and went on), `run` rolls back and throws `TransactionRolledBackException`. It is
a sign of code that swallows a failure: fix the code, do not catch the exception.

## 6. On Spring

The three rules hold unchanged; the transaction is Spring's. Your writes go through the `DataSource` of
the transaction (`JdbcTemplate`, jOOQ, JPA) instead of a connection you are handed, a listener method
under `@TransactionalInbox` is the handler, and a `@Transactional` listener that calls `inbox.apply`
passes the handler as a lambda. See [Getting Started with Spring](https://tandem-inbox.readthedocs.io/en/latest/getting-started-spring/).
