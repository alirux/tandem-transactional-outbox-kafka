package conformance

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"
	"time"

	"tandem.codingful.com/sdks/go/tandem"
)

func TestAnEventIsStoredExactlyWhenTheBusinessChangeIs(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		outbox := d.writer()
		for _, committed := range []bool{false, true} {
			id := unique("order")
			tx := d.begin()
			if _, err := tx.ExecContext(d.Context(), "INSERT INTO business (id) VALUES ($1)", id); err != nil {
				d.Fatal(err)
			}
			if err := outbox.Insert(d.Context(), tx, message(id)); err != nil {
				d.Fatal(err)
			}
			want := []string{}
			if committed {
				d.commit(tx)
				want = []string{id}
			} else {
				d.rollback(tx)
			}

			if got := d.texts(d, "SELECT id FROM business WHERE id = $1", id); !slices.Equal(got, want) {
				d.Errorf("committed %t: business rows %q", committed, got)
			}
			if got := d.texts(d, "SELECT aggregate_id FROM tandem_outbox WHERE aggregate_id = $1", id); !slices.Equal(got, want) {
				d.Errorf("committed %t: events %q", committed, got)
			}
		}
	})
}

func TestTheEventsOfABatchAreStoredInTheOrderGiven(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		var batch []tandem.Message
		var want []string
		for i, id := range []string{"order-9", "order-1", "order-9", "order-5", "order-1", "order-9"} {
			m := message(id)
			if i%2 == 0 {
				m.Seq = tandem.SeqOf(int64(i))
			}
			m.LockedWrite = id == "order-1"
			batch = append(batch, m)
			want = append(want, id+" "+m.Seq.String())
		}
		tx := d.begin()
		if err := d.writer().InsertAll(d.Context(), tx, batch); err != nil {
			d.Fatal(err)
		}
		got := d.texts(tx, "SELECT aggregate_id || ' ' || coalesce(seq::text, 'none') FROM tandem_outbox ORDER BY id")
		if !slices.Equal(got, want) {
			d.Errorf("stored %q, want %q", got, want)
		}
	})
}

func TestABatchWithAnInvalidLastMessageDoesNothing(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		outbox := d.writer(tandem.WithWakeup())
		received := d.listen()
		first, second := unique("order"), unique("order")
		tx := d.begin()

		err := outbox.InsertAll(d.Context(), tx, []tandem.Message{locked(first), message(second), message(" ")})
		var refused *tandem.MessageError
		if !errors.As(err, &refused) || refused.Index != 2 {
			d.Fatalf("got %v, want the message at index 2 refused", err)
		}
		if got := d.texts(tx, "SELECT aggregate_id FROM tandem_outbox"); len(got) != 0 {
			d.Errorf("stored %q", got)
		}
		if got := d.texts(tx, "SELECT objid::text FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()"); len(got) != 0 {
			d.Errorf("holds the locks %q", got)
		}

		valid := unique("order")
		if err := outbox.Insert(d.Context(), tx, message(valid)); err != nil {
			d.Fatalf("the transaction cannot go on: %v", err)
		}
		d.commit(tx)
		stored := d.texts(d, "SELECT aggregate_id || ' ' || bucket FROM tandem_outbox WHERE aggregate_id IN ($1, $2, $3)", first, second, valid)
		notified := received()
		if len(stored) != 1 || len(notified) != 1 || stored[0] != valid+" "+notified[0] {
			d.Errorf("stored %q and notified %q, want the last insert only", stored, notified)
		}
	})
}

func TestABatchThatFailsNamesTheMessageAndLeavesNoRow(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		first, repeated := unique("order"), unique("order")
		m := message(repeated)
		m.Seq = tandem.SeqOf(1)
		tx := d.begin()

		err := d.writer().InsertAll(d.Context(), tx, []tandem.Message{message(first), m, message(first), m, message(first)})
		var failed *tandem.InsertError
		if !errors.As(err, &failed) || failed.Index != 3 || failed.BatchSize != 5 || failed.AggregateID != repeated ||
			failed.AggregateType != "Order" || failed.Seq != tandem.SeqOf(1) {
			d.Errorf("got %v, want the message at index 3", err)
		}
		d.rollback(tx)
		if got := d.texts(d, "SELECT aggregate_id FROM tandem_outbox WHERE aggregate_id IN ($1, $2)", first, repeated); len(got) != 0 {
			d.Errorf("stored %q", got)
		}
	})
}

func TestAnEmptyBatchRunsNoStatement(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		outbox := d.writer(tandem.WithWakeup())
		tx := d.begin()
		d.rollback(tx)
		for _, empty := range [][]tandem.Message{nil, {}} {
			if err := outbox.InsertAll(d.Context(), tx, empty); err != nil {
				d.Errorf("got %v on a transaction already ended", err)
			}
		}
		if err := outbox.Insert(d.Context(), tx, message("order-7")); !errors.Is(err, sql.ErrTxDone) || !errors.Is(err, tandem.ErrInsert) {
			d.Errorf("one message on a transaction already ended: %v", err)
		}
	})
}

// heldLocks returns which of the aggregates are locked, through the key every other writer computes, and how
// many advisory locks there are in all. pg_locks splits the key in two halves.
const heldLocks = `
	SELECT coalesce(a.id, 'unexpected')
	FROM pg_locks l
	LEFT JOIN unnest(string_to_array($1, ',')) AS a(id)
		ON hashtext(a.id)::bigint = (l.classid::bigint << 32) | l.objid::bigint AND l.objsubid = 1
	WHERE l.locktype = 'advisory' AND l.granted AND l.pid = `

func TestAnAggregateIsLockedOnlyWhenAMessageAsksForIt(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		tx := d.begin()
		batch := []tandem.Message{locked("order-1"), message("order-2"), locked("order-3"), locked("order-1"), message("order-3")}
		if err := d.writer().InsertAll(d.Context(), tx, batch); err != nil {
			d.Fatal(err)
		}
		got := d.texts(tx, heldLocks+"pg_backend_pid() ORDER BY 1", "order-1,order-2,order-3")
		if want := []string{"order-1", "order-3"}; !slices.Equal(got, want) {
			d.Errorf("locks held on %q, want %q", got, want)
		}
	})
}

func TestABatchTakesItsLocksInTheSharedOrderBeforeAnyRow(t *testing.T) {
	// In UTF-16 the last is U+E000, and in bytes the emoji.
	const first, second, last = "z", "😀", "\ue000"

	onEveryDatabase(t, func(d *database) {
		outbox := d.writer()
		other := d.begin()
		if err := outbox.Insert(d.Context(), other, locked(last)); err != nil {
			d.Fatal(err)
		}

		tx := d.begin()
		pid := d.texts(tx, "SELECT pg_backend_pid()::text")[0]
		done := make(chan error, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		go func() {
			done <- outbox.InsertAll(ctx, tx, []tandem.Message{locked(last), locked(second), locked(first)})
		}()
		d.eventually("the batch waits for a lock", func() bool {
			return len(d.texts(d, "SELECT pid::text FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND pid = $1::int", pid)) == 1
		})

		got := d.texts(d, heldLocks+"$2::int ORDER BY a.id COLLATE \"C\"", first+","+second+","+last, pid)
		if want := []string{first, second}; !slices.Equal(got, want) {
			d.Errorf("while it waits the batch holds %q, want %q", got, want)
		}
		// Any insert, seen by this connection or not, holds a lock on the table.
		if got := d.texts(d, "SELECT mode FROM pg_locks WHERE relation = 'tandem_outbox'::regclass AND pid = $1::int", pid); len(got) != 0 {
			d.Errorf("while it waits the batch has written to the outbox: %q", got)
		}

		d.commit(other)
		if err := <-done; err != nil {
			d.Errorf("the batch failed once the lock was free: %v", err)
		}
		d.rollback(tx)
	})
}

func TestTheDeadlineBoundsTheWaitForALock(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		outbox := d.writer()
		other := d.begin()
		if err := outbox.Insert(d.Context(), other, locked("order-7")); err != nil {
			d.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(d.Context(), 200*time.Millisecond)
		defer cancel()
		err := outbox.InsertAll(ctx, d.begin(), []tandem.Message{message("order-1"), message("order-7"), locked("order-7")})
		var failed *tandem.InsertError
		if !errors.As(err, &failed) || failed.Index != 2 || failed.AggregateID != "order-7" {
			d.Errorf("got %v, want the message that asked for the lock", err)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			d.Errorf("%v hides the end of the context", err)
		}
	})
}

// listen returns a function that gives the notifications of the wakeup channel committed since its last call.
func (d *database) listen() func() []string {
	d.Helper()
	conn := connect(d.T, requiredURL(d.T, "TANDEM_TEST_POSTGRES_URL"))
	if _, err := conn.Exec(d.Context(), "LISTEN tandem_wakeup"); err != nil {
		d.Fatal(err)
	}
	// Notifications arrive in the order of the commits, so what comes before a marker sent now is all there is.
	return func() []string {
		d.Helper()
		d.exec("SELECT pg_notify('tandem_wakeup', 'marker')")
		ctx, cancel := context.WithTimeout(d.Context(), 10*time.Second)
		defer cancel()
		payloads := []string{}
		for {
			n, err := conn.WaitForNotification(ctx)
			if err != nil {
				d.Fatal(err)
			}
			if n.Payload == "marker" {
				return payloads
			}
			payloads = append(payloads, n.Payload)
		}
	}
}

func TestARelayIsWokenForEachBucketWhenTheEventsCommit(t *testing.T) {
	batch := []tandem.Message{message("order-42"), message("order-7"), message("order-42")}

	onEveryDatabase(t, func(d *database) {
		received := d.listen()
		for _, tt := range []struct {
			name      string
			opts      []tandem.Option
			committed bool
			want      []string
		}{
			{"wakeup, commit", []tandem.Option{tandem.WithWakeup()}, true, []string{"212", "59"}},
			{"wakeup, rollback", []tandem.Option{tandem.WithWakeup()}, false, []string{}},
			{"no wakeup, commit", nil, true, []string{}},
		} {
			tx := d.begin()
			if err := d.writer(tt.opts...).InsertAll(d.Context(), tx, batch); err != nil {
				d.Fatal(err)
			}
			if tt.committed {
				d.commit(tx)
			} else {
				d.rollback(tx)
			}
			got := received()
			slices.Sort(got)
			if !slices.Equal(got, tt.want) {
				d.Errorf("%s: woken for %q, want %q", tt.name, got, tt.want)
			}
		}
	})
}

func TestAWakeupThatFailsIsNotBlamedOnOneMessageOfABatch(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		// A function of the same name, found before PostgreSQL's own, stands for a database that refuses it.
		schema := d.texts(d, "SELECT current_schema()")[0]
		d.exec(`CREATE OR REPLACE FUNCTION pg_notify(text, text) RETURNS void LANGUAGE plpgsql
			AS 'BEGIN RAISE EXCEPTION USING ERRCODE = ''53400''; END'`)
		d = open(d.T, d.driver, withParameters(d.url, "search_path="+schema+",pg_catalog"))
		defer d.exec("DROP FUNCTION " + schema + ".pg_notify")
		outbox := d.writer(tandem.WithWakeup())

		for _, tt := range []struct {
			batch       []tandem.Message
			index       int
			aggregateID string
		}{
			{[]tandem.Message{message("order-1"), message("order-2")}, -1, ""},
			{[]tandem.Message{message("order-1")}, 0, "order-1"},
		} {
			tx := d.begin()
			err := outbox.InsertAll(d.Context(), tx, tt.batch)
			d.rollback(tx)
			var failed *tandem.InsertError
			if !errors.As(err, &failed) || failed.SQLState != "53400" || failed.Index != tt.index || failed.AggregateID != tt.aggregateID {
				d.Errorf("%d messages: got %v, want index %d", len(tt.batch), err, tt.index)
			}
		}
	})
}
