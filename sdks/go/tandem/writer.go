package tandem

import (
	"context"
	"database/sql"
	"errors"

	"tandem.codingful.com/sdks/go/internal/contract"
)

const (
	// DefaultBucketCount is the bucket count of a relay that sets none.
	DefaultBucketCount = contract.DefaultBucketCount
	// MaxBucketCount is the largest bucket count a deployment can have.
	MaxBucketCount = contract.MaxBucketCount
)

// Option configures a [Writer].
type Option interface {
	apply(*Writer)
}

type option func(*Writer)

func (o option) apply(w *Writer) { o(w) }

// WithBucketCount sets the bucket count, 256 when the option is not given. It must be the relay's, from 1 to
// 32767, and can never change once the database has events.
func WithBucketCount(n int) Option {
	return option(func(w *Writer) { w.bucketCount = n })
}

// WithWakeup signals the relay when a transaction with events commits, so it does not wait for its next poll.
// It shortens the latency only with a relay whose tandem.outbox.wakeup is pg-notify.
func WithWakeup() Option {
	return option(func(w *Writer) { w.wakeup = true })
}

// Writer inserts messages into the outbox. It never changes and is safe for concurrent use. Build it with
// [NewWriter], once, at startup.
type Writer struct {
	bucketCount int // 0 in a writer NewWriter did not build
	wakeup      bool
}

// NewWriter builds a writer after checking its bucket count against the one stored in the database, which it
// stores when there is none. The check runs on db, outside any transaction, and is not retried: the database
// must be reachable. Every failure is a [*ConfigurationError].
func NewWriter(ctx context.Context, db *sql.DB, opts ...Option) (*Writer, error) {
	w := &Writer{bucketCount: DefaultBucketCount}
	for _, opt := range opts {
		opt.apply(w)
	}
	problem := contract.ReconcileBucketCount(ctx, pool{db}, w.bucketCount)
	if problem == nil {
		return w, nil
	}
	err := &ConfigurationError{Configured: w.bucketCount, Stored: problem.Stored, reason: problem.Reason}
	if problem.Err != nil {
		err.cause = newCause(ctx, problem.Err)
	}
	return nil, err
}

// Insert writes a message in the caller's transaction, which it never commits or rolls back.
//
// It returns a [*MessageError] for a message that breaks a rule, which leaves the transaction usable, and an
// [*InsertError] for a statement that fails, after which the transaction must be rolled back.
func (w *Writer) Insert(ctx context.Context, tx *sql.Tx, m Message) error {
	return w.InsertAll(ctx, tx, []Message{m})
}

// InsertAll writes the messages in the order given, as [Writer.Insert] does for one. Every message is
// checked before the first statement. An empty batch does nothing.
//
// Messages with LockedWrite that belong in one transaction are best written in one call, which takes their
// locks in an order that cannot deadlock with another call.
func (w *Writer) InsertAll(ctx context.Context, tx *sql.Tx, messages []Message) error {
	if w == nil || w.bucketCount == 0 {
		return &ConfigurationError{reason: reasonNotBuilt}
	}

	rows := make([]contract.Message, len(messages))
	for i, m := range messages {
		rows[i] = m.toContract()
		if v := contract.Validate(rows[i]); v != nil {
			return &MessageError{
				Field: v.Field, Reason: v.Reason,
				Index: i, BatchSize: len(messages),
				AggregateType: m.AggregateType, AggregateID: m.AggregateID, Seq: m.Seq,
			}
		}
	}

	failure := contract.Write(ctx, transaction{tx}, rows, w.bucketCount, w.wakeup)
	if failure == nil {
		return nil
	}
	err := &InsertError{
		SQLState: sqlStateOf(failure.Err),
		Index:    failure.Index, BatchSize: len(messages),
		cause: newCause(ctx, failure.Err),
	}
	if failure.Index != contract.NoMessage {
		m := messages[failure.Index]
		err.AggregateType, err.AggregateID, err.Seq = m.AggregateType, m.AggregateID, m.Seq
	}
	return err
}

type transaction struct{ tx *sql.Tx }

func (t transaction) Exec(ctx context.Context, query string, args ...any) error {
	_, err := t.tx.ExecContext(ctx, query, args...)
	return err
}

type pool struct{ db *sql.DB }

func (p pool) Exec(ctx context.Context, query string, args ...any) error {
	_, err := p.db.ExecContext(ctx, query, args...)
	return err
}

func (p pool) QueryText(ctx context.Context, query string) (string, bool, error) {
	var text string
	err := p.db.QueryRowContext(ctx, query).Scan(&text)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return text, err == nil, err
}
