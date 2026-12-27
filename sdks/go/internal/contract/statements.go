package contract

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
)

const (
	lockSQL = `SELECT pg_advisory_xact_lock(hashtext($1))`

	insertSQL = `INSERT INTO tandem_outbox (aggregate_id, aggregate_type, type, bucket, seq,
                           payload, headers, correlation_id)
VALUES ($1, $2, $3, $4, $5, CAST($6 AS jsonb), CAST($7 AS jsonb), $8)`

	wakeupSQL = `SELECT pg_notify('tandem_wakeup', bucket::text) FROM unnest($1::int[]) AS bucket`

	readBucketCountSQL = `SELECT value FROM tandem_meta WHERE key = 'bucket_count'`
	seedBucketCountSQL = `INSERT INTO tandem_meta (key, value) VALUES ('bucket_count', $1) ON CONFLICT (key) DO NOTHING`
)

// execer runs a statement on the caller's transaction. It is unexported so that no caller of the SDK can
// pass a pool, on which the event would commit apart from the business change.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) error
}

// metaStore reaches tandem_meta outside any transaction of the caller.
type metaStore interface {
	execer
	// QueryText returns the one text value of the query, and false when it has no row.
	QueryText(ctx context.Context, sql string) (string, bool, error)
}

// NoMessage is the index of a failure that concerns every message of the call.
const NoMessage = -1

// Failure is a statement that failed, with the index of the message it was run for.
type Failure struct {
	Index int
	Err   error
}

// Write runs the statements of a call whose messages are valid: the locks, a row per message in the order
// given, and the wakeup. It stops at the first that fails.
func Write(ctx context.Context, tx execer, messages []Message, bucketCount int, wakeup bool) *Failure {
	if len(messages) == 0 {
		return nil
	}
	for _, i := range lockOrder(messages) {
		if err := tx.Exec(ctx, lockSQL, messages[i].AggregateID); err != nil {
			return &Failure{i, err}
		}
	}
	for i, m := range messages {
		if err := tx.Exec(ctx, insertSQL, rowOf(m, bucketCount)...); err != nil {
			return &Failure{i, err}
		}
	}
	if wakeup {
		if err := tx.Exec(ctx, wakeupSQL, arrayText(distinctBuckets(messages, bucketCount))); err != nil {
			if len(messages) == 1 {
				return &Failure{0, err}
			}
			return &Failure{NoMessage, err}
		}
	}
	return nil
}

// rowOf returns the values of insertSQL, as types every driver binds alike.
func rowOf(m Message, bucketCount int) []any {
	var eventType, seq, correlationID any
	if m.Type != "" {
		eventType = m.Type
	}
	if m.SeqMode == SeqApplication {
		seq = m.Seq
	}
	if id, ok := m.Headers[HeaderCorrelationID]; ok {
		correlationID = FirstRunes(id, MaxTextLength)
	}
	return []any{
		m.AggregateID, m.AggregateType, eventType, bucketOf(m.AggregateID, bucketCount), seq,
		string(m.Payload), headersText(m), correlationID,
	}
}

func headersText(m Message) string {
	// Never nil, which would be encoded as null.
	headers := make(map[string]string, len(m.Headers)+1)
	for name, value := range m.Headers {
		headers[name] = value
	}
	if m.ContentType != "" {
		headers[HeaderContentType] = m.ContentType
	}
	text, _ := json.Marshal(headers) // a map of strings always encodes
	return string(text)
}

// FirstRunes cuts a text to its first n code points.
func FirstRunes(s string, n int) string {
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}

// arrayText writes the literal of an int[], since an array type would be a driver's own.
func arrayText(numbers []int) string {
	texts := make([]string, len(numbers))
	for i, n := range numbers {
		texts[i] = strconv.Itoa(n)
	}
	return "{" + strings.Join(texts, ",") + "}"
}

// BucketCountProblem is why a writer cannot use its bucket count. Stored is the value found, empty when none
// was read, and Err the driver's error when there is one.
type BucketCountProblem struct {
	Reason string
	Stored string
	Err    error
}

// ReconcileBucketCount checks the configured count against the stored one, which it seeds when there is none.
// A bucket computed with another count would send the events of an aggregate to two workers.
func ReconcileBucketCount(ctx context.Context, meta metaStore, configured int) *BucketCountProblem {
	if configured < 1 || configured > MaxBucketCount {
		return &BucketCountProblem{Reason: "the bucket count must be between 1 and " + strconv.Itoa(MaxBucketCount)}
	}

	stored, found, err := meta.QueryText(ctx, readBucketCountSQL)
	if err == nil && !found {
		// Read again after seeding: another writer may have seeded a different count in between, and won.
		if err = meta.Exec(ctx, seedBucketCountSQL, strconv.Itoa(configured)); err == nil {
			stored, found, err = meta.QueryText(ctx, readBucketCountSQL)
		}
	}
	if err != nil {
		return &BucketCountProblem{Reason: "the bucket count could not be checked", Err: err}
	}
	if !found {
		return &BucketCountProblem{Reason: "the bucket count was not stored"}
	}

	count, err := strconv.Atoi(strings.TrimSpace(stored))
	if err != nil {
		return &BucketCountProblem{Reason: "the stored bucket count is not an integer", Stored: stored}
	}
	if count != configured {
		return &BucketCountProblem{Reason: "the bucket count differs from the stored one, which cannot change", Stored: stored}
	}
	return nil
}
