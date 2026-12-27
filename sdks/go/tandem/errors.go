package tandem

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"tandem.codingful.com/sdks/go/internal/contract"
)

// The errors of the package, for errors.Is.
var (
	// ErrInvalidMessage: a message broke a rule, no statement ran, and the transaction can go on.
	ErrInvalidMessage = errors.New("tandem: invalid message")
	// ErrInsert: a statement failed, and the transaction must be rolled back.
	ErrInsert = errors.New("tandem: outbox insert failed")
	// ErrDuplicateSeq: the aggregate already has an event with this number. The error also matches ErrInsert.
	ErrDuplicateSeq = errors.New("tandem: duplicate (aggregate_id, seq)")
	// ErrConfiguration: the writer could not be built, or was not built with NewWriter.
	ErrConfiguration = errors.New("tandem: invalid configuration")
)

const uniqueViolation = "23505"

// MessageError is a message refused before any statement. It matches [ErrInvalidMessage].
type MessageError struct {
	// Field is the part of the message at fault: aggregate_id, aggregate_type, type, content_type, seq,
	// payload, headers or dataschema. Reason is the rule it broke, and never quotes the value.
	Field, Reason string
	// Index is the position of the message in the call, from 0, and BatchSize the messages of the call.
	Index, BatchSize           int
	AggregateType, AggregateID string
	Seq                        Seq
}

func (e *MessageError) Error() string {
	return describe(fmt.Sprintf("%v: %s %s", ErrInvalidMessage, e.Field, e.Reason),
		messagePairs(e.Index, e.BatchSize, e.AggregateType, e.AggregateID, e.Seq))
}

// Is matches ErrInvalidMessage.
func (e *MessageError) Is(target error) bool {
	return target == ErrInvalidMessage
}

// InsertError is a statement that failed. It matches [ErrInsert], and [ErrDuplicateSeq] when the aggregate
// already has an event with the same number. PostgreSQL has aborted the transaction: roll it back.
//
// errors.As reaches the driver's error, whose own text may quote the values of the event.
type InsertError struct {
	// SQLState is empty when the driver gave none.
	SQLState string
	// Index is the position of the message in the call, from 0, or -1 when the failure concerns all of them.
	// BatchSize is the messages of the call.
	Index, BatchSize           int
	AggregateType, AggregateID string
	Seq                        Seq

	cause cause
}

func (e *InsertError) Error() string {
	sentence := ErrInsert
	if e.isDuplicate() {
		sentence = ErrDuplicateSeq
	}
	return describe(sentence.Error(),
		messagePairs(e.Index, e.BatchSize, e.AggregateType, e.AggregateID, e.Seq), e.cause.pairs(e.SQLState))
}

// Is matches ErrInsert, and ErrDuplicateSeq for a duplicate.
func (e *InsertError) Is(target error) bool {
	return target == ErrInsert || target == ErrDuplicateSeq && e.isDuplicate()
}

// Unwrap returns the driver's error, and the context's when the context of the call has ended.
func (e *InsertError) Unwrap() []error {
	return e.cause.chain()
}

func (e *InsertError) isDuplicate() bool {
	return e.SQLState == uniqueViolation
}

// ConfigurationError is a writer that could not be built, or was not built with [NewWriter]. It matches
// [ErrConfiguration].
//
// errors.As reaches the driver's error, when there is one.
type ConfigurationError struct {
	// Configured is the bucket count asked for, and Stored the one found in the database, empty when none was
	// read.
	Configured int
	Stored     string

	reason string
	cause  cause
}

func (e *ConfigurationError) Error() string {
	sentence := ErrConfiguration.Error()
	if e.reason != "" {
		sentence += ": " + e.reason
	}
	counts := pairs{{"stored", printable(e.Stored)}}
	if e.reason != reasonNotBuilt {
		counts = append(pairs{{"configured", strconv.Itoa(e.Configured)}}, counts...)
	}
	return describe(sentence, counts, e.cause.pairs(sqlStateOf(errors.Join(e.cause.chain()...))))
}

// Is matches ErrConfiguration.
func (e *ConfigurationError) Is(target error) bool {
	return target == ErrConfiguration
}

// Unwrap returns the driver's error, and the context's when the context of the call has ended.
func (e *ConfigurationError) Unwrap() []error {
	return e.cause.chain()
}

const reasonNotBuilt = "the writer was not built with NewWriter"

// cause returns what made a statement fail: the driver's error, and the context's when the context of the call
// has ended. A driver may report only SQLSTATE 57014 for the second, and a caller should not depend on which
// driver it uses.
//
// It is a function because fmt, asked for %d or %#v, prints the fields of an error and would show the
// driver's text, while it prints a function as an address. A nil cause is the absence of one.
type cause func() (fromDriver, fromContext error)

func newCause(ctx context.Context, err error) cause {
	ended := ctx.Err()
	return func() (error, error) { return err, ended }
}

func (c cause) chain() []error {
	if c == nil {
		return nil
	}
	fromDriver, fromContext := c()
	if fromContext == nil {
		return []error{fromDriver}
	}
	return []error{fromDriver, fromContext}
}

// pairs says why the statement failed without the driver's text, which may quote bound values: the SQLSTATE,
// or else the cause when its text is a constant, or else its type.
func (c cause) pairs(sqlState string) pairs {
	if sqlState != "" {
		return pairs{{"sqlState", printable(sqlState)}}
	}
	if c == nil {
		return nil
	}
	fromDriver, fromContext := c()
	constants := []error{context.Canceled, context.DeadlineExceeded, sql.ErrTxDone, sql.ErrConnDone, driver.ErrBadConn}
	for _, constant := range constants {
		if errors.Is(fromDriver, constant) || errors.Is(fromContext, constant) {
			return pairs{{"cause", constant.Error()}}
		}
	}
	return pairs{{"cause", fmt.Sprintf("%T", fromDriver)}}
}

// sqlStateOf reads the SQLSTATE through the method the errors of both supported drivers have.
func sqlStateOf(err error) string {
	var withState interface{ SQLState() string }
	if errors.As(err, &withState) {
		return withState.SQLState()
	}
	return ""
}

func messagePairs(index, batchSize int, aggregateType, aggregateID string, seq Seq) pairs {
	var p pairs
	if batchSize > 1 {
		if index != contract.NoMessage {
			p = append(p, pair{"index", strconv.Itoa(index)})
		}
		p = append(p, pair{"batchSize", strconv.Itoa(batchSize)})
	}
	if index == contract.NoMessage {
		return append(p, pair{"message", "unknown"})
	}
	p = append(p, pair{"aggregateType", printable(aggregateType)}, pair{"aggregateId", printable(aggregateID)})
	if seq != (Seq{}) {
		p = append(p, pair{"seq", seq.String()})
	}
	return p
}

type pair struct{ name, value string }

// pairs renders as "name:value, name:value", without the pairs whose value is empty.
type pairs []pair

func (p pairs) String() string {
	var texts []string
	for _, each := range p {
		if each.value != "" {
			texts = append(texts, each.name+":"+each.value)
		}
	}
	return strings.Join(texts, ", ")
}

func describe(sentence string, groups ...pairs) string {
	var all pairs
	for _, group := range groups {
		all = append(all, group...)
	}
	if tail := all.String(); tail != "" {
		return sentence + " " + tail
	}
	return sentence
}

// printable returns a value from outside in a form that cannot add a line to a log.
func printable(s string) string {
	s = cut(s)
	if !utf8.ValidString(s) || strings.ContainsFunc(s, func(r rune) bool { return !strconv.IsPrint(r) }) {
		return strconv.Quote(s)
	}
	return s
}

// cut bounds a value to the 255 code points an identifier can have.
func cut(s string) string {
	return contract.FirstRunes(s, contract.MaxTextLength)
}
