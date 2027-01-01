<div align="center">

<img src="docs/tandem-go-logo.png" alt="Tandem for Go logo" width="200" />

# Tandem for Go

</div>

Writes events to the outbox of [Tandem](https://github.com/alirux/tandem-transactional-outbox-kafka) from a Go
service, inside the service's own `database/sql` transaction. The event is stored exactly when the business
change is, and the Tandem relay then publishes it to Kafka, in order for each aggregate.

It is one package with no dependency beyond the standard library. It needs PostgreSQL with the Tandem schema,
and a relay, which runs beside the service as a
[container image](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/guide/relay-image.md).

```bash
go get tandem.codingful.com/sdks/go
```

## Writing an event

```go
import "tandem.codingful.com/sdks/go/tandem"

outbox, err := tandem.NewWriter(ctx, db) // once, at startup

tx, err := db.BeginTx(ctx, nil)
if err != nil {
	return err
}
defer tx.Rollback()

if _, err := tx.ExecContext(ctx, "INSERT INTO orders (id, total) VALUES ($1, $2)", order.ID, order.Total); err != nil {
	return err
}
err = outbox.Insert(ctx, tx, tandem.Message{
	AggregateID:   order.ID,
	AggregateType: "Order",
	Type:          "OrderPlaced",
	Seq:           tandem.Unsequenced(),
	Payload:       payload, // JSON
	Headers:       map[string]string{tandem.HeaderCorrelationID: requestID},
})
if err != nil {
	return err
}
return tx.Commit()
```

- `InsertAll` writes several events in the order given.
- `Seq` has no default. `Unsequenced()` is the usual answer; `SeqOf(n)` gives the event a number of your own,
  such as the version of the aggregate, and a number used twice is refused.
- `NewWriter` checks the bucket count (256, or `WithBucketCount`) against the one the database holds, so it
  needs the database to be reachable.
- `WithWakeup` tells a relay configured with `tandem.outbox.wakeup=pg-notify` about each commit, so it does
  not wait for its next poll.

## Errors

| `errors.Is` | What happened | What to do |
|---|---|---|
| `ErrInvalidMessage` | A message broke a rule. No statement ran. | Fix the message. The transaction can go on. |
| `ErrDuplicateSeq` | The aggregate already has an event with this number. | Roll back, reload the aggregate and try again. To go on in the same transaction, set a savepoint before the insert. |
| `ErrInsert` | A statement failed. It also matches a duplicate. | Roll back. |
| `ErrConfiguration` | The writer could not be built. | Read the two bucket counts, or the cause, in the error. |

No error shows the payload, a header value or the text of the driver. `errors.As` reaches the driver's error,
whose own text may quote them. The SDK does not log.

## Drivers

| Driver | From version |
|---|---|
| `github.com/jackc/pgx/v5/stdlib` | 5.11.0, also with `default_query_exec_mode=simple_protocol` |
| `github.com/lib/pq` | 1.10.6 |

With a `pgxpool.Pool`, open a `*sql.DB` over it with `stdlib.OpenDBFromPool` and begin there the transactions
that write events. A `pgx.Tx` cannot be used yet.

A library built over `database/sql` works when it gives you its `*sql.Tx`. One that hides it does not: the
event would commit apart from the business change.

## Versions

The SDK has versions of its own, tagged `sdks/go/vX.Y.Z`. It needs Go 1.25 or later, and the Tandem schema from
the changeset `v6-drop-managed-seq`, first released with Tandem 1.0.0.

## Working on it

`make lint` and `make test` need Go only. `make conformance` checks the rows on PostgreSQL 14, 16 and 18, and
`make e2e` the events published by the latest released relay; both need Docker and remove what they start.
The design is in
[LLD-go-sdk](https://github.com/alirux/tandem-transactional-outbox-kafka/blob/main/docs/write-side-sdks/LLD-go-sdk.md).

Maintained by the authors of Tandem. Apache License 2.0.

---

*Go is a trademark of Google LLC. Tandem is an independent project and is not affiliated with or endorsed by
Google.*
