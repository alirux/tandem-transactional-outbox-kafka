// Package tandem writes events to the outbox of Tandem inside the caller's own database/sql transaction, so
// that an event is stored exactly when the business change is. A Tandem relay then publishes them to Kafka,
// in order for each aggregate.
//
// Build one [Writer] at startup and share it:
//
//	outbox, err := tandem.NewWriter(ctx, db)
//
// and insert each event through the transaction of the change it describes:
//
//	err = outbox.Insert(ctx, tx, tandem.Message{
//		AggregateID:   order.ID,
//		AggregateType: "Order",
//		Seq:           tandem.Unsequenced(),
//		Payload:       payload,
//	})
//
// Name the fields of a Message literal, as above: a later version may add one.
//
// The package does not log. No error of it, and no Message printed with fmt or slog, shows the payload, a
// header value or the text of the driver's error.
package tandem

import (
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"

	"tandem.codingful.com/sdks/go/internal/contract"
)

// Header names the relay gives a meaning to. Any other header is published as it is.
const (
	// HeaderContentType is the media type of the payload. Message.ContentType sets it too, and wins.
	HeaderContentType = contract.HeaderContentType
	// HeaderDataSchema is the URI of the payload's schema. A value the relay could not publish is refused.
	HeaderDataSchema = contract.HeaderDataSchema
	// HeaderCorrelationID is also searchable in the Admin API, by its first 255 characters.
	HeaderCorrelationID = contract.HeaderCorrelationID
	// HeaderTraceParent and HeaderTraceState carry the W3C Trace Context.
	HeaderTraceParent = contract.HeaderTraceParent
	HeaderTraceState  = contract.HeaderTraceState
)

// Message is an event to insert. AggregateID, AggregateType, Seq and Payload are required.
//
// Printed with fmt or slog, a Message shows its identifiers, the size of its payload and the names of its
// headers, never their content. Two cases escape it, because fmt and slog do not ask the message there: one
// held in an unexported field of another struct, and a slice of messages given to the JSON handler of slog.
// json.Marshal encodes every field.
type Message struct {
	// AggregateID names the entity the event is about. Events of one aggregate are published in the order
	// they were written. At most 255 characters, not blank.
	AggregateID string
	// AggregateType is the kind of entity, from which the relay names the topic. At most 255 characters,
	// not blank.
	AggregateType string
	// Type is the CloudEvents type, at most 255 characters. When empty the relay publishes AggregateType.
	Type string
	// Seq is SeqOf(n) or Unsequenced(). There is no default.
	Seq Seq
	// Payload is the event, already JSON in UTF-8. PostgreSQL stores the parsed value, so what is published
	// has the same content and maybe another spacing or key order.
	Payload []byte
	// ContentType, when set, overrides the content-type entry of Headers.
	ContentType string
	// Headers are published with the event.
	Headers map[string]string
	// LockedWrite makes concurrent writers of this aggregate wait for each other until the transaction ends.
	LockedWrite bool
}

// Seq says how a message is numbered. Its zero value states nothing, and is refused.
type Seq struct {
	mode  contract.SeqMode
	value int64
}

// SeqOf gives the message the number of the event within its aggregate, such as the aggregate's version. The
// numbers of an aggregate must increase, and one used twice fails with [ErrDuplicateSeq].
func SeqOf(n int64) Seq {
	return Seq{contract.SeqApplication, n}
}

// Unsequenced gives the message no number, the usual choice: order does not depend on it, and consumers
// recognise a repeated event by its id.
func Unsequenced() Seq {
	return Seq{mode: contract.SeqNone}
}

// String returns the number, "none" for an unsequenced message, or "unset" when no mode was stated.
func (s Seq) String() string {
	switch s.mode {
	case contract.SeqApplication:
		return strconv.FormatInt(s.value, 10)
	case contract.SeqNone:
		return "none"
	default:
		return "unset"
	}
}

// String describes the message without its content.
func (m Message) String() string {
	names := slices.Sorted(maps.Keys(m.Headers))
	for i, name := range names {
		names[i] = strconv.Quote(cut(name))
	}
	return "tandem.Message{" + pairs{
		{"aggregateId", printable(m.AggregateID)},
		{"aggregateType", printable(m.AggregateType)},
		{"type", printable(m.Type)},
		{"seq", m.Seq.String()},
		{"lockedWrite", strconv.FormatBool(m.LockedWrite)},
		{"payloadBytes", strconv.Itoa(len(m.Payload))},
		{"headerNames", "[" + strings.Join(names, ", ") + "]"},
	}.String() + "}"
}

// Format writes String for every verb: with String alone, %d and %#v would print the payload. fmt does not
// call it for %p and for a misplaced %w, which go vet reports, and prints the fields there.
func (m Message) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, m.String())
}

// LogValue gives slog the same text as String.
func (m Message) LogValue() slog.Value {
	return slog.StringValue(m.String())
}

func (m Message) toContract() contract.Message {
	return contract.Message{
		AggregateID:   m.AggregateID,
		AggregateType: m.AggregateType,
		Type:          m.Type,
		SeqMode:       m.Seq.mode,
		Seq:           m.Seq.value,
		Payload:       m.Payload,
		ContentType:   m.ContentType,
		Headers:       m.Headers,
		LockedWrite:   m.LockedWrite,
	}
}
