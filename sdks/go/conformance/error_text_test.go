package conformance

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"

	"tandem.codingful.com/sdks/go/tandem"
)

func TestAnErrorOfTheDatabaseNeverShowsTheContentOfTheEvent(t *testing.T) {
	const mark = "s3cret"
	headers := map[string]string{"x-tenant": mark, tandem.HeaderCorrelationID: mark}
	marked := func(payload string) tandem.Message {
		return tandem.Message{
			AggregateID: "order-7", AggregateType: "Order", Seq: tandem.SeqOf(1),
			Payload: []byte(payload), ContentType: mark, Headers: headers,
		}
	}
	valid := marked(`{"card": "` + mark + `"}`)
	tests := map[string][]tandem.Message{
		"23505": {valid, valid},
		"22P02": {marked(mark + " is not JSON")},
		"22P05": {marked(`{"` + mark + `": "\u0000"}`)},
		"22003": {marked(`{"` + mark + `": 1e200000}`)},
	}

	onEveryDatabase(t, func(d *database) {
		outbox := d.writer()
		driverQuotedIt := false
		for state, batch := range tests {
			tx := d.begin()
			err := outbox.InsertAll(d.Context(), tx, batch)
			d.rollback(tx)

			var failed *tandem.InsertError
			if !errors.As(err, &failed) || failed.SQLState != state {
				d.Errorf("%s: got %v", state, err)
				continue
			}
			for how, text := range rendered(err) {
				if strings.Contains(text, mark) {
					d.Errorf("%s: %s shows the content: %s", state, how, text)
				}
				if strings.HasPrefix(how, "Error") && !strings.Contains(text, "sqlState:"+state) {
					d.Errorf("%s: %s does not state it: %s", state, how, text)
				}
			}
			driverQuotedIt = driverQuotedIt || strings.Contains(driverText(d, err), mark)
		}
		if !driverQuotedIt {
			d.Error("no driver error quotes the content, so this test proves nothing")
		}
	})
}

func rendered(err error) map[string]string {
	var text, json bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Error("Insert failed", "error", err)
	slog.New(slog.NewJSONHandler(&json, nil)).Error("Insert failed", "error", err)
	texts := map[string]string{"Error": err.Error(), "slog text": text.String(), "slog json": json.String()}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d", "%t"} {
		texts[verb] = fmt.Sprintf(verb, err)
	}
	return texts
}

// driverText returns everything the driver's error holds, reached as a caller would.
func driverText(d *database, err error) string {
	var fromPgx *pgconn.PgError
	var fromPq *pq.Error
	switch {
	case errors.As(err, &fromPgx):
		return fmt.Sprintf("%+v", *fromPgx)
	case errors.As(err, &fromPq):
		return fmt.Sprintf("%#v", *fromPq)
	}
	d.Errorf("%v hides the driver's error", err)
	return ""
}
