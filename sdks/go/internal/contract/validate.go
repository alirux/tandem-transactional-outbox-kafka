package contract

import (
	"strings"
	"unicode/utf8"
)

// MaxTextLength is the bound of the VARCHAR(255) columns, which PostgreSQL counts in code points.
const MaxTextLength = 255

// Violation is the first rule a message breaks. Reason completes a sentence that starts with Field, and
// never quotes the value.
type Violation struct {
	Field, Reason string
}

// Validate returns the first rule the message breaks, or nil. The fields are checked in a fixed order.
func Validate(m Message) *Violation {
	switch {
	case !isText(m.AggregateID):
		return &Violation{"aggregate_id", reasonNotText}
	case isBlank(m.AggregateID):
		return &Violation{"aggregate_id", reasonBlank}
	case isTooLong(m.AggregateID):
		return &Violation{"aggregate_id", reasonTooLong}

	case !isText(m.AggregateType):
		return &Violation{"aggregate_type", reasonNotText}
	case isBlank(m.AggregateType):
		return &Violation{"aggregate_type", reasonBlank}
	case isTooLong(m.AggregateType):
		return &Violation{"aggregate_type", reasonTooLong}

	case !isText(m.Type):
		return &Violation{"type", reasonNotText}
	case isTooLong(m.Type):
		return &Violation{"type", reasonTooLong}

	case !isText(m.ContentType):
		return &Violation{"content_type", reasonNotText}

	case m.SeqMode == SeqUnset:
		return &Violation{"seq", "must state a mode: Unsequenced() is the usual answer, SeqOf(n) gives the aggregate's own number"}

	case len(m.Payload) == 0:
		return &Violation{"payload", "must not be empty"}
	case !utf8.Valid(m.Payload):
		return &Violation{"payload", "must be valid UTF-8"}
	}

	// Names before values, so which one is reported does not depend on the order of the map.
	for name := range m.Headers {
		if !isText(name) {
			return &Violation{"headers", "must have names that are Unicode text without U+0000"}
		}
	}
	for _, value := range m.Headers {
		if !isText(value) {
			return &Violation{"headers", "must have values that are Unicode text without U+0000"}
		}
	}
	// An absent header reads as the empty string, which the grammar accepts.
	if !isURIReference(m.Headers[HeaderDataSchema]) {
		return &Violation{"dataschema", "must be a URI reference of RFC 3986 that the relay can publish"}
	}
	return nil
}

const (
	reasonNotText = "must be Unicode text without U+0000"
	reasonBlank   = "must not be blank"
	reasonTooLong = "must be at most 255 characters"
)

func isText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func isTooLong(s string) bool {
	return utf8.RuneCountInString(s) > MaxTextLength
}

func isBlank(s string) bool {
	for _, r := range s {
		if !isWhitespace(r) {
			return false
		}
	}
	return true
}

// isWhitespace is the closed set of the contract. unicode.IsSpace is another one: it has U+0085, U+00A0,
// U+2007 and U+202F, and lacks U+001C to U+001F.
func isWhitespace(r rune) bool {
	switch {
	case r >= 0x09 && r <= 0x0D,
		r >= 0x1C && r <= 0x20,
		r == 0x1680,
		r >= 0x2000 && r <= 0x2006,
		r >= 0x2008 && r <= 0x200A,
		r == 0x2028, r == 0x2029, r == 0x205F, r == 0x3000:
		return true
	}
	return false
}
