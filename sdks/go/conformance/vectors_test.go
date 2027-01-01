package conformance

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"tandem.codingful.com/sdks/go/tandem"
)

// inexpressible names the cases Go has no way to write: a Seq holds one mode.
var inexpressible = []string{"seq-two-modes"}

// repositoryRoot walks up to the directory that holds the vectors. A copy of the module outside the
// repository has none, so the test skips there, unless TANDEM_VECTORS_REQUIRED says that they must be found.
func repositoryRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "schema", "write-side")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			if os.Getenv("TANDEM_VECTORS_REQUIRED") == "1" {
				t.Fatal("no schema/write-side above the test")
			}
			t.Skip("no schema/write-side above the test")
		}
		dir = parent
	}
}

func readVectors(t *testing.T, file string, into any) {
	t.Helper()
	text, err := os.ReadFile(filepath.Join(repositoryRoot(t), "schema", "write-side", file))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(text, into); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
}

func logCount(t *testing.T, file string, ran int, skipped []string) {
	t.Helper()
	if ran == 0 {
		t.Errorf("%s: no case ran", file)
	}
	t.Logf("%s: %d cases run, skipped %q", file, ran, skipped)
}

// messageOf decodes the message of a case, and returns false when it holds something this SDK cannot send.
func messageOf(t *testing.T, name string, raw json.RawMessage) (tandem.Message, bool) {
	t.Helper()
	if slices.Contains(inexpressible, name) {
		return tandem.Message{}, false
	}
	var v struct {
		AggregateID   string            `json:"aggregate_id"`
		AggregateType string            `json:"aggregate_type"`
		Type          string            `json:"type"`
		Seq           json.RawMessage   `json:"seq"`
		LockedWrite   bool              `json:"locked_write"`
		ContentType   string            `json:"content_type"`
		Headers       map[string]string `json:"headers"`
		Payload       *string           `json:"payload"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&v); err != nil {
		t.Logf("%s: not known to this SDK: %v", name, err)
		return tandem.Message{}, false
	}

	m := tandem.Message{
		AggregateID: v.AggregateID, AggregateType: v.AggregateType, Type: v.Type,
		ContentType: v.ContentType, Headers: v.Headers, LockedWrite: v.LockedWrite,
	}
	if v.Payload != nil {
		m.Payload = []byte(*v.Payload)
	}
	var seq *struct {
		Mode  string
		Value int64
	}
	if err := json.Unmarshal(v.Seq, &seq); err != nil {
		t.Fatalf("%s: seq: %v", name, err)
	}
	switch {
	case seq == nil:
	case seq.Mode == "application":
		m.Seq = tandem.SeqOf(seq.Value)
	case seq.Mode == "none":
		m.Seq = tandem.Unsequenced()
	default:
		// Left unset, the message would be refused, and a rejection case would pass for the wrong reason.
		t.Logf("%s: not known to this SDK: seq mode %q", name, seq.Mode)
		return tandem.Message{}, false
	}
	return m, true
}

// sameJSON compares two texts as JSON values, with the numbers as they are written: a float64 cannot hold
// every seq.
func sameJSON(t *testing.T, a, b string) bool {
	t.Helper()
	var values [2]any
	for i, text := range []string{a, b} {
		decoder := json.NewDecoder(bytes.NewReader([]byte(text)))
		decoder.UseNumber()
		if err := decoder.Decode(&values[i]); err != nil {
			t.Fatalf("not JSON: %q: %v", text, err)
		}
		if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
			t.Fatalf("more than one JSON value: %q", text)
		}
	}
	return reflect.DeepEqual(values[0], values[1])
}

func TestARowIsTheOneEveryOtherWriterStores(t *testing.T) {
	type row struct {
		AggregateID   string `json:"aggregate_id"`
		AggregateType string `json:"aggregate_type"`
		Bucket        int
		Seq           *int64
		Type          *string
		CorrelationID *string `json:"correlation_id"`
	}
	var file struct {
		Cases []struct {
			Name        string
			BucketCount int `json:"bucket_count"`
			Message     json.RawMessage
			Row         struct {
				row
				Headers json.RawMessage
				Payload string
			}
		}
	}
	readVectors(t, "rows.json", &file)

	onEveryDatabase(t, func(d *database) {
		ran, skipped := 0, []string(nil)
		for _, c := range file.Cases {
			m, ok := messageOf(d.T, c.Name, c.Message)
			if !ok {
				skipped = append(skipped, c.Name)
				continue
			}
			ran++
			outbox := d.writer(tandem.WithBucketCount(c.BucketCount))
			tx := d.begin()
			if err := outbox.Insert(d.Context(), tx, m); err != nil {
				d.Errorf("rows.json %s: %v", c.Name, err)
				d.rollback(tx) // or the next case could wait for its lock
				continue
			}

			var got row
			var headers, payload string
			err := tx.QueryRowContext(d.Context(), `
				SELECT aggregate_id, aggregate_type, bucket, seq, type, correlation_id, headers::text, payload::text
				FROM tandem_outbox`).
				Scan(&got.AggregateID, &got.AggregateType, &got.Bucket, &got.Seq, &got.Type, &got.CorrelationID, &headers, &payload)
			if err != nil {
				d.Fatalf("rows.json %s: %v", c.Name, err)
			}
			d.rollback(tx)

			if !reflect.DeepEqual(got, c.Row.row) {
				d.Errorf("rows.json %s:\n%s\nwant\n%s", c.Name, asJSON(got), asJSON(c.Row.row))
			}
			if !sameJSON(d.T, headers, string(c.Row.Headers)) {
				d.Errorf("rows.json %s: headers %s, want %s", c.Name, headers, c.Row.Headers)
			}
			if !sameJSON(d.T, payload, c.Row.Payload) {
				d.Errorf("rows.json %s: payload %s, want %s", c.Name, payload, c.Row.Payload)
			}
		}
		logCount(d.T, "rows.json", ran, skipped)
	})
}

func asJSON(value any) string {
	text, _ := json.Marshal(value)
	return string(text)
}

func TestARefusedMessageLeavesTheTransactionAsItWas(t *testing.T) {
	var file struct {
		Cases []struct {
			Name, Field string
			Message     json.RawMessage
		}
	}
	readVectors(t, "rejections.json", &file)

	onEveryDatabase(t, func(d *database) {
		outbox := d.writer()
		tx := d.begin()
		ran, skipped := 0, []string(nil)
		for _, c := range file.Cases {
			m, ok := messageOf(d.T, c.Name, c.Message)
			if !ok {
				skipped = append(skipped, c.Name)
				continue
			}
			ran++
			err := outbox.Insert(d.Context(), tx, m)
			var refused *tandem.MessageError
			if !errors.As(err, &refused) || !errors.Is(err, tandem.ErrInvalidMessage) || refused.Field != c.Field {
				d.Errorf("rejections.json %s: %v, want field %s", c.Name, err, c.Field)
			}
		}
		// The query fails in a transaction that a statement has aborted.
		if stored := d.texts(tx, "SELECT aggregate_id FROM tandem_outbox"); len(stored) != 0 {
			d.Errorf("rejections.json: stored %q", stored)
		}
		logCount(d.T, "rejections.json", ran, skipped)
	})
}

func TestARowTheDatabaseRefusesIsReportedWithItsState(t *testing.T) {
	var file struct {
		Cases []struct {
			Name     string
			Messages []json.RawMessage
			Failing  int
			SQLState string `json:"sqlstate"`
		}
	}
	readVectors(t, "database-rejections.json", &file)

	onEveryDatabase(t, func(d *database) {
		outbox := d.writer()
		ran, skipped := 0, []string(nil)
	cases:
		for _, c := range file.Cases {
			var messages []tandem.Message
			for _, raw := range c.Messages {
				m, ok := messageOf(d.T, c.Name, raw)
				if !ok {
					skipped = append(skipped, c.Name)
					continue cases
				}
				messages = append(messages, m)
			}
			ran++
			tx := d.begin()
			err := outbox.InsertAll(d.Context(), tx, messages)
			d.rollback(tx)

			var failed *tandem.InsertError
			if !errors.As(err, &failed) || !errors.Is(err, tandem.ErrInsert) {
				d.Errorf("database-rejections.json %s: %v, want an insert error", c.Name, err)
				continue
			}
			if failed.SQLState != c.SQLState || failed.Index != c.Failing || failed.BatchSize != len(messages) ||
				failed.AggregateID != messages[c.Failing].AggregateID || failed.Seq != messages[c.Failing].Seq {
				d.Errorf("database-rejections.json %s: %v, want state %s for message %d", c.Name, err, c.SQLState, c.Failing)
			}
			if got, want := errors.Is(err, tandem.ErrDuplicateSeq), c.SQLState == "23505"; got != want {
				d.Errorf("database-rejections.json %s: reported as a duplicate %t, want %t", c.Name, got, want)
			}
		}
		logCount(d.T, "database-rejections.json", ran, skipped)
	})
}
