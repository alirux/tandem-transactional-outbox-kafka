package exitcode

import (
	"bytes"
	"errors"
	"net/http"
	"testing"
)

func TestForProblem_knownSlugsMapToTheirDocumentedCode(t *testing.T) {
	cases := []struct {
		status int
		slug   string
		want   Code
	}{
		{http.StatusNotFound, "not-found", NotFound},
		{http.StatusBadRequest, "invalid-parameter", InvalidParameter},
		{http.StatusUnsupportedMediaType, "unsupported-media-type", InvalidParameter},
		{http.StatusNotAcceptable, "not-acceptable", InvalidParameter},
		{http.StatusBadRequest, "consumer-stop-not-acknowledged", ConfirmationRequired},
		{http.StatusServiceUnavailable, "store-unavailable", StoreUnavailable},
		{http.StatusInternalServerError, "internal-error", UnexpectedError},
	}
	for _, c := range cases {
		if got := ForProblem(c.status, slugPrefix+c.slug); got != c.want {
			t.Errorf("ForProblem(%d, %q) = %d, want %d", c.status, c.slug, got, c.want)
		}
	}
}

func TestForProblem_theHostsRefusalsAreUnauthorizedWhateverTheirBody(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		for _, body := range []string{"", "about:blank", slugPrefix + "not-found"} {
			if got := ForProblem(status, body); got != Unauthorized {
				t.Errorf("ForProblem(%d, %q) = %d, want %d", status, body, got, Unauthorized)
			}
		}
	}
}

func TestForProblem_unrecognizedSlugFallsBackToStatusWhereUnambiguous(t *testing.T) {
	cases := []struct {
		status int
		want   Code
	}{
		{http.StatusNotFound, NotFound},
		{http.StatusServiceUnavailable, StoreUnavailable},
	}
	for _, c := range cases {
		got := ForProblem(c.status, slugPrefix+"a-future-additive-slug")
		if got != c.want {
			t.Errorf("ForProblem(%d, future-slug) = %d, want %d", c.status, got, c.want)
		}
	}
}

func TestForProblem_ambiguousStatusFallsBackToUnexpectedRatherThanGuessing(t *testing.T) {
	got := ForProblem(http.StatusBadRequest, slugPrefix+"a-future-additive-slug")
	if got != UnexpectedError {
		t.Errorf("ForProblem(400, future-slug) = %d, want %d", got, UnexpectedError)
	}
}

func TestForProblem_nonCanonicalTypeStillFallsBackToStatus(t *testing.T) {
	got := ForProblem(http.StatusNotFound, "about:blank")
	if got != NotFound {
		t.Errorf("ForProblem(404, about:blank) = %d, want %d", got, NotFound)
	}
}

func TestSlug_stripsTheCanonicalPrefix(t *testing.T) {
	got := Slug("https://tandem.codingful.com/inbox/problems/not-found")
	if got != "not-found" {
		t.Errorf("Slug(...) = %q, want %q", got, "not-found")
	}
}

func TestCodeOf_nilErrorIsSuccess(t *testing.T) {
	if got := CodeOf(nil); got != Success {
		t.Errorf("CodeOf(nil) = %d, want %d", got, Success)
	}
}

func TestCodeOf_typedErrorReturnsItsOwnCode(t *testing.T) {
	err := New(ConnectionFailure, "could not reach %s", "https://example.invalid")
	if got := CodeOf(err); got != ConnectionFailure {
		t.Errorf("CodeOf(typed) = %d, want %d", got, ConnectionFailure)
	}
}

func TestCodeOf_bareErrorIsTreatedAsAUsageError(t *testing.T) {
	// Every RunE in internal/cmd is expected to only ever return nil or *Error; a bare
	// error reaching main can only have come from cobra's own flag/argument parsing.
	if got := CodeOf(errors.New("unknown flag: --frobnicate")); got != UsageError {
		t.Errorf("CodeOf(bare) = %d, want %d", got, UsageError)
	}
}

func TestError_messageAloneWhenNoUnderlyingErrorIsWrapped(t *testing.T) {
	err := New(UsageError, "missing base URL: pass --base-url or set %s", "TANDEM_INBOX_ADMIN_URL")
	want := "missing base URL: pass --base-url or set TANDEM_INBOX_ADMIN_URL"
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestError_appendsTheUnderlyingErrorWhenWrapped(t *testing.T) {
	cause := errors.New("dial tcp: connection refused")
	err := Wrap(ConnectionFailure, cause, "connecting to %s", "https://example.invalid")
	want := "connecting to https://example.invalid: dial tcp: connection refused"
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestWrap_preservesTheUnderlyingErrorForUnwrapping(t *testing.T) {
	cause := errors.New("dial tcp: connection refused")
	wrapped := Wrap(ConnectionFailure, cause, "connecting to %s", "https://example.invalid")

	if !errors.Is(wrapped, cause) {
		t.Errorf("errors.Is(wrapped, cause) = false, want true")
	}
	if got := CodeOf(wrapped); got != ConnectionFailure {
		t.Errorf("CodeOf(wrapped) = %d, want %d", got, ConnectionFailure)
	}
}

func TestReport_nilErrorReturnsSuccessAndPrintsNothing(t *testing.T) {
	var stderr bytes.Buffer

	if got := Report(&stderr, nil); got != Success {
		t.Errorf("Report(nil) = %d, want %d", got, Success)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
}

func TestReport_nonSuccessErrorPrintsItAndReturnsItsCode(t *testing.T) {
	var stderr bytes.Buffer
	err := New(UsageError, "missing --base-url")

	if got := Report(&stderr, err); got != UsageError {
		t.Errorf("Report(err) = %d, want %d", got, UsageError)
	}
	want := "Error: missing --base-url\n"
	if got := stderr.String(); got != want {
		t.Errorf("stderr = %q, want %q", got, want)
	}
}

func TestReport_successCodedErrorPrintsNothing(t *testing.T) {
	var stderr bytes.Buffer
	// A command may return a Success-coded *Error purely to short-circuit further
	// execution after already printing its own message, Report must not double it.
	err := New(Success, "already handled")

	if got := Report(&stderr, err); got != Success {
		t.Errorf("Report(err) = %d, want %d", got, Success)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
}
