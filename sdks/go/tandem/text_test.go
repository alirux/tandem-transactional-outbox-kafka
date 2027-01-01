package tandem

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

const mark = "s3cret"

// driverError is a value and not a pointer, the kind of error whose fields fmt would print.
type driverError struct{ State, Detail string }

func (e driverError) Error() string    { return e.Detail }
func (e driverError) SQLState() string { return e.State }

// renderings prints a value in every way an application may log it.
func renderings(value any) map[string]string {
	texts := map[string]string{}
	for _, verb := range "vsqdxXobceEfFgGtU" {
		for _, flags := range []string{"", "+", "#", "-40.3", " "} {
			format := "%" + flags + string(verb)
			texts[format] = fmt.Sprintf(format, value)
		}
	}
	texts["Sprint"] = fmt.Sprint(value)
	texts["Sprintln"] = fmt.Sprintln(value)

	var text, json bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Error("Insert failed", "value", value)
	slog.New(slog.NewJSONHandler(&json, nil)).Error("Insert failed", "value", value)
	texts["slog text"] = text.String()
	texts["slog json"] = json.String()
	return texts
}

func assertNoMark(t *testing.T, value any) {
	t.Helper()
	marks := []string{mark, fmt.Sprintf("%x", mark), fmt.Sprintf("%X", mark), strings.Trim(fmt.Sprintf("%d", []byte(mark)), "[]")}
	for how, text := range renderings(value) {
		for _, m := range marks {
			if strings.Contains(text, m) {
				t.Errorf("%s shows the content: %s", how, text)
			}
		}
	}
}

func markedMessage() Message {
	return Message{
		AggregateID: "order-7", AggregateType: "Order", Type: "OrderPlaced", Seq: Unsequenced(),
		Payload:     []byte(`{"card":"` + mark + `"}`),
		ContentType: "text/" + mark,
		Headers:     map[string]string{"x-tenant": mark, "correlation-id": mark, "a\nb": mark},
	}
}

func TestAPrintedMessageShowsItsIdentifiersAndNeverItsContent(t *testing.T) {
	m := markedMessage()
	want := `tandem.Message{aggregateId:order-7, aggregateType:Order, type:OrderPlaced, seq:none, lockedWrite:false, ` +
		`payloadBytes:17, headerNames:["a\nb", "correlation-id", "x-tenant"]}`

	if got := m.String(); got != want {
		t.Errorf("String:\n%s\nwant\n%s", got, want)
	}
	for how, text := range renderings(m) {
		if strings.HasPrefix(how, "%") && text != want {
			t.Errorf("%s: %s", how, text)
		}
	}
	assertNoMark(t, m)
	assertNoMark(t, &m)
	for _, verb := range []string{"%v", "%+v", "%#v", "%d", "%s"} {
		if text := fmt.Sprintf(verb, []Message{m}); strings.Contains(text, mark) || !strings.Contains(text, want) {
			t.Errorf("%s of a slice: %s", verb, text)
		}
	}
}

func TestAMessageWithoutOptionalPartsPrintsWhatItHas(t *testing.T) {
	got := Message{AggregateID: "order-7", LockedWrite: true}.String()
	want := `tandem.Message{aggregateId:order-7, seq:unset, lockedWrite:true, payloadBytes:0, headerNames:[]}`
	if got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestAnIdentifierCannotAddALineToALog(t *testing.T) {
	tests := map[string]struct{ identifier, want string }{
		"printable":     {"注文 é-7", "注文 é-7"},
		"line feed":     {"a\nlevel:ERROR", `"a\nlevel:ERROR"`},
		"terminal code": {"a\x1b[2J", `"a\x1b[2J"`},
		"line sep":      {"a\u2028b", `"a\u2028b"`},
		"bidi override": {"a\u202eb", `"a\u202eb"`},
		"not Unicode":   {"a\xffb", `"a\xffb"`},
		"too long":      {strings.Repeat("é", 256), strings.Repeat("é", 255)},
	}
	for name, tt := range tests {
		message := Message{AggregateID: tt.identifier}.String()
		if !strings.Contains(message, "{aggregateId:"+tt.want+", seq:") {
			t.Errorf("%s: %s", name, message)
		}
		for _, err := range []error{
			&MessageError{AggregateID: tt.identifier, Seq: SeqOf(1)},
			&InsertError{AggregateID: tt.identifier, Seq: SeqOf(1)},
		} {
			if !strings.HasSuffix(err.Error(), "aggregateId:"+tt.want+", seq:1") {
				t.Errorf("%s: %s", name, err)
			}
		}
	}
}

func TestAnErrorNamesTheMessageAndTheRuleOrTheState(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	live := context.Background()

	tests := []struct {
		err  error
		want string
	}{
		{&MessageError{Field: "aggregate_type", Reason: "must not be blank", BatchSize: 1, AggregateID: "order-7", Seq: Unsequenced()},
			"tandem: invalid message: aggregate_type must not be blank aggregateId:order-7, seq:none"},
		{&InsertError{SQLState: "22P02", BatchSize: 1, AggregateType: "Order", AggregateID: "order-7", Seq: Unsequenced()},
			"tandem: outbox insert failed aggregateType:Order, aggregateId:order-7, seq:none, sqlState:22P02"},
		{&InsertError{SQLState: "23505", Index: 4, BatchSize: 5, AggregateType: "Order", AggregateID: "order-7", Seq: SeqOf(1)},
			"tandem: duplicate (aggregate_id, seq) index:4, batchSize:5, aggregateType:Order, aggregateId:order-7, seq:1, sqlState:23505"},
		{&InsertError{Index: -1, BatchSize: 5, cause: newCause(live, fmt.Errorf("%s: %w", mark, context.DeadlineExceeded))},
			"tandem: outbox insert failed batchSize:5, message:unknown, cause:context deadline exceeded"},
		{&InsertError{Index: -1, BatchSize: 5, cause: newCause(ended, errors.New(mark))},
			"tandem: outbox insert failed batchSize:5, message:unknown, cause:context canceled"},
		{&InsertError{Index: -1, BatchSize: 5, cause: newCause(live, driver.ErrBadConn)},
			"tandem: outbox insert failed batchSize:5, message:unknown, cause:driver: bad connection"},
		{&InsertError{Index: -1, BatchSize: 5, cause: newCause(live, driverError{Detail: mark})},
			"tandem: outbox insert failed batchSize:5, message:unknown, cause:tandem.driverError"},
		{&ConfigurationError{Configured: 100, Stored: "256", reason: "the bucket count differs from the stored one, which cannot change"},
			"tandem: invalid configuration: the bucket count differs from the stored one, which cannot change configured:100, stored:256"},
		{&ConfigurationError{Configured: 256, reason: "the bucket count could not be checked", cause: newCause(live, driverError{"42P01", mark})},
			"tandem: invalid configuration: the bucket count could not be checked configured:256, sqlState:42P01"},
		{&ConfigurationError{reason: reasonNotBuilt},
			"tandem: invalid configuration: the writer was not built with NewWriter"},
	}
	for _, tt := range tests {
		if got := tt.err.Error(); got != tt.want {
			t.Errorf("got\n%s\nwant\n%s", got, tt.want)
		}
	}
}

func TestAPrintedErrorNeverShowsTheTextOfTheDriver(t *testing.T) {
	cause := newCause(context.Background(), driverError{"23505", "Key (total)=(" + mark + ") already exists"})
	assertNoMark(t, &InsertError{SQLState: "23505", cause: cause})
	assertNoMark(t, InsertError{SQLState: "23505", cause: cause})
	assertNoMark(t, &ConfigurationError{cause: cause})
	assertNoMark(t, ConfigurationError{cause: cause})
	assertNoMark(t, fmt.Errorf("placing the order: %w", &InsertError{cause: cause}))
}

func TestACallerReachesTheCauseOfAnErrorWhenItAsks(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for _, err := range []error{
		&InsertError{cause: newCause(ended, driverError{State: "57014"})},
		&ConfigurationError{cause: newCause(ended, driverError{State: "57014"})},
	} {
		var fromDriver driverError
		if !errors.As(err, &fromDriver) || fromDriver.State != "57014" {
			t.Errorf("%T hides the driver's error", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%T hides the end of the context", err)
		}
	}
}

func TestAnErrorMatchesTheConditionItReports(t *testing.T) {
	conditions := []error{ErrInvalidMessage, ErrInsert, ErrDuplicateSeq, ErrConfiguration}
	tests := []struct {
		err  error
		want []error
	}{
		{&MessageError{}, []error{ErrInvalidMessage}},
		{&InsertError{SQLState: "22P02"}, []error{ErrInsert}},
		{&InsertError{SQLState: "23505"}, []error{ErrInsert, ErrDuplicateSeq}},
		{&ConfigurationError{}, []error{ErrConfiguration}},
	}
	for _, tt := range tests {
		var got []error
		for _, condition := range conditions {
			if errors.Is(tt.err, condition) {
				got = append(got, condition)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(tt.want) {
			t.Errorf("%T matches %v, want %v", tt.err, got, tt.want)
		}
	}
}

// The transaction is nil, so reaching it would panic.
func TestAnInvalidMessageIsReportedWithItsPlaceInTheBatch(t *testing.T) {
	outbox := &Writer{bucketCount: DefaultBucketCount}
	valid := markedMessage()
	invalid := valid
	invalid.Seq = Seq{}

	err := outbox.InsertAll(context.Background(), (*sql.Tx)(nil), []Message{valid, invalid, valid})
	var refused *MessageError
	if !errors.As(err, &refused) {
		t.Fatalf("got %v, want a *MessageError", err)
	}
	if refused.Field != "seq" || refused.Index != 1 || refused.BatchSize != 3 || refused.AggregateID != "order-7" {
		t.Errorf("got %+v", refused)
	}
	for _, name := range []string{"SeqOf(n)", "Unsequenced()"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("%q does not name %s", err, name)
		}
	}
	assertNoMark(t, err)
}

func TestAWriterThatWasNotBuiltRefusesEveryInsert(t *testing.T) {
	for _, outbox := range []*Writer{nil, {}} {
		if err := outbox.InsertAll(context.Background(), nil, nil); !errors.Is(err, ErrConfiguration) {
			t.Errorf("got %v, want ErrConfiguration", err)
		}
	}
}
