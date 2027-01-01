// Package contract holds the rules a row of tandem_outbox must follow, and the statements that write it,
// without naming the database library that runs them.
//
// The rules are those of docs/write-side-sdks/HLD-write-side-sdks.md, section 4. The modules of this
// repository that share the package have versions of their own, so what it exports changes by addition only.
package contract

// Header names the relay gives a meaning to.
const (
	HeaderContentType   = "content-type"
	HeaderDataSchema    = "dataschema"
	HeaderCorrelationID = "correlation-id"
	HeaderTraceParent   = "traceparent"
	HeaderTraceState    = "tracestate"
)

// SeqMode says how a message is numbered. The zero value is "not stated", which is refused: a mode is
// never inferred from the number.
type SeqMode uint8

// The modes of a message.
const (
	SeqUnset SeqMode = iota
	SeqApplication
	SeqNone
)

// Message is an event as the rules read it. Seq means something with SeqApplication only.
type Message struct {
	AggregateID   string
	AggregateType string
	Type          string
	SeqMode       SeqMode
	Seq           int64
	Payload       []byte
	ContentType   string
	Headers       map[string]string
	LockedWrite   bool
}
