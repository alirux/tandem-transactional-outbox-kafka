package tandem_test

import (
	"context"
	"database/sql"
	"encoding/json"

	"tandem.codingful.com/sdks/go/tandem"
)

type order struct {
	ID    string `json:"id"`
	Total int    `json:"total"`
}

func Example() {
	var (
		ctx       = context.Background()
		db        *sql.DB // opened with the application's driver
		requestID string
	)

	// Once, at startup.
	outbox, err := tandem.NewWriter(ctx, db)
	if err != nil {
		panic(err)
	}

	placeOrder := func(ctx context.Context, order order) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()

		if _, err := tx.ExecContext(ctx, "INSERT INTO orders (id, total) VALUES ($1, $2)", order.ID, order.Total); err != nil {
			return err
		}
		payload, err := json.Marshal(order)
		if err != nil {
			return err
		}
		err = outbox.Insert(ctx, tx, tandem.Message{
			AggregateID:   order.ID,
			AggregateType: "Order",
			Type:          "OrderPlaced",
			Seq:           tandem.Unsequenced(),
			Payload:       payload,
			Headers:       map[string]string{tandem.HeaderCorrelationID: requestID},
		})
		if err != nil {
			return err
		}
		return tx.Commit()
	}

	if err := placeOrder(ctx, order{ID: "order-7", Total: 10}); err != nil {
		panic(err)
	}
}
