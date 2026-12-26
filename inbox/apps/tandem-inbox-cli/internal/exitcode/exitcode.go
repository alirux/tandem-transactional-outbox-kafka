// Package exitcode is the CLI's exit-code contract (docs/LLD-cli.md): every failure mode
// gets a distinct, documented non-zero code, keyed off the RFC 9457 ProblemDetail.type
// slug rather than the raw HTTP status alone, since two problems can share a status.
package exitcode

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Code is a process exit status. A named type, so a code can never be confused with any
// other integer a caller happens to have in hand.
type Code int

const (
	// Success means the operation completed; 2xx from the API, or a read that found nothing.
	Success Code = 0
	// UnexpectedError is internal-error (500), or any response the client can't otherwise classify.
	UnexpectedError Code = 1
	// UsageError is bad flags or arguments: cobra's own usage errors, an unknown command or
	// subcommand, a missing or malformed base URL, a missing required flag. Never a missing credential: none is required.
	UsageError Code = 2
	// Unauthorized is a 401 or a 403, whatever the body: both come from the host's security.
	Unauthorized Code = 3
	// NotFound is not-found (404).
	NotFound Code = 4
	// InvalidParameter is invalid-parameter (400), unsupported-media-type (415) or
	// not-acceptable (406).
	InvalidParameter Code = 5
	// ConfirmationRequired is consumer-stop-not-acknowledged (400), or the local --yes/TTY
	// gate that stopped the CLI before any request. 6, tandem-cli's conflicts, is unused:
	// this API has none.
	ConfirmationRequired Code = 7
	// ConnectionFailure means --base-url could not be reached at all: DNS, TCP, TLS
	// verification, or the --timeout elapsing, so there is no HTTP response to classify.
	ConnectionFailure Code = 8
	// StoreUnavailable is store-unavailable (503): the database of the marks failed, and
	// nothing was written. Worth a retry once it is back.
	StoreUnavailable Code = 9
)

// Error carries the exit code a command should terminate with, alongside the message to
// print on stderr. Recovered from any error chain by CodeOf.
type Error struct {
	Code    Code
	Message string
	Err     error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

func (e *Error) Unwrap() error { return e.Err }

// New builds an error carrying code, with a formatted message and no wrapped cause.
// Returns the error interface, never the concrete *Error: a helper handing back a typed
// nil pointer is the classic way to produce a non-nil error that wraps nothing.
func New(code Code, format string, args ...any) error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Wrap builds an error carrying code around an existing cause, for a failure the CLI
// classifies (e.g. a connection error) rather than constructs its own message for.
func Wrap(code Code, err error, format string, args ...any) error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...), Err: err}
}

// CodeOf returns the process exit code for err: Success for nil, the Code of the first
// *Error in the chain, and UsageError for anything else, every other error reaching main
// is one cobra raised itself during flag/argument parsing, before any RunE ran. Matching
// through the whole chain (errors.As, not a bare type assertion) is what keeps a code
// intact when an *Error is later wrapped by a caller.
func CodeOf(err error) Code {
	if err == nil {
		return Success
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return UsageError
}

// Report writes err to stderr, unless err is nil or carries Success itself (a command
// that already printed its own message before returning a Success-coded error purely to
// short-circuit further execution), then returns the process exit code for err. The
// single decision point main() delegates to, so it stays pure wiring around cobra.
func Report(stderr io.Writer, err error) Code {
	code := CodeOf(err)
	if err != nil && code != Success {
		_, _ = fmt.Fprintln(stderr, "Error:", err)
	}
	return code
}

// slugPrefix is the problem-type namespace of every Tandem Inbox RFC 9457 response
// (docs/HLD-admin.md section 3), never about:blank or a bare slug.
const slugPrefix = "https://tandem.codingful.com/inbox/problems/"

// Slug extracts the stable kebab-case identifier from a
// https://tandem.codingful.com/inbox/problems/{slug} problem-type URI. Anything not matching
// that shape, a future scheme change, or a non-Tandem proxy's own error page, returns
// the input unchanged, so ForProblem's switch simply falls through to its status-based
// fallback rather than panicking on an unexpected shape.
func Slug(problemType string) string {
	return strings.TrimPrefix(problemType, slugPrefix)
}

// ForProblem maps an HTTP status and RFC 9457 problem-type slug to the exit code table
// of docs/LLD-cli.md section 6. 401 and 403 are the host's, so their status decides
// whatever the body. A slug this build does not know (the contract grows additively)
// falls back to the status where it means one thing only; a 400 alone is ambiguous
// (InvalidParameter or ConfirmationRequired), so an unknown 400 is UnexpectedError.
func ForProblem(status int, problemType string) Code {
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return Unauthorized
	}
	switch Slug(problemType) {
	case "not-found":
		return NotFound
	case "invalid-parameter", "unsupported-media-type", "not-acceptable":
		return InvalidParameter
	case "consumer-stop-not-acknowledged":
		return ConfirmationRequired
	case "store-unavailable":
		return StoreUnavailable
	case "internal-error":
		return UnexpectedError
	}
	switch status {
	case http.StatusNotFound:
		return NotFound
	case http.StatusServiceUnavailable:
		return StoreUnavailable
	default:
		return UnexpectedError
	}
}
