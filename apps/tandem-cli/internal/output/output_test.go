package output

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

// errWriter fails every Write after allowed successful writes - used to exercise the
// write-error propagation path every rendering function here has, without needing a real
// broken pipe.
type errWriter struct {
	allowed int
	written int
}

func (w *errWriter) Write(p []byte) (int, error) {
	if w.written >= w.allowed {
		return 0, errors.New("broken pipe")
	}
	w.written++
	return len(p), nil
}

func TestParseMode_emptyStringIsHuman(t *testing.T) {
	mode, err := ParseMode("")
	if err != nil {
		t.Fatalf("ParseMode(\"\") error = %v", err)
	}
	if mode != Human {
		t.Errorf("mode = %v, want Human", mode)
	}
}

func TestParseMode_recognizesJSON(t *testing.T) {
	mode, err := ParseMode("json")
	if err != nil {
		t.Fatalf("ParseMode(\"json\") error = %v", err)
	}
	if mode != JSON {
		t.Errorf("mode = %v, want JSON", mode)
	}
}

func TestParseMode_rejectsUnknownValue(t *testing.T) {
	if _, err := ParseMode("yaml"); err == nil {
		t.Fatal("ParseMode(\"yaml\") = nil error, want an error")
	}
}

func TestRaw_writesBodyUnmodifiedWhenAlreadyNewlineTerminated(t *testing.T) {
	var buf bytes.Buffer
	if err := Raw(&buf, []byte("{\"a\":1}\n")); err != nil {
		t.Fatalf("Raw() error = %v", err)
	}
	if got := buf.String(); got != "{\"a\":1}\n" {
		t.Errorf("output = %q, want unmodified body", got)
	}
}

func TestRaw_appendsATrailingNewlineWhenMissing(t *testing.T) {
	var buf bytes.Buffer
	if err := Raw(&buf, []byte("{\"a\":1}")); err != nil {
		t.Fatalf("Raw() error = %v", err)
	}
	if got := buf.String(); got != "{\"a\":1}\n" {
		t.Errorf("output = %q, want a trailing newline added", got)
	}
}

func TestRaw_returnsErrorWhenTheWriteFails(t *testing.T) {
	w := &errWriter{allowed: 0}
	if err := Raw(w, []byte("{\"a\":1}\n")); err == nil {
		t.Fatal("Raw() error = nil, want the underlying write error")
	}
}

func TestRaw_returnsErrorWhenAppendingTheTrailingNewlineFails(t *testing.T) {
	// allowed:1 lets the body itself through but fails the second write - the
	// newline Raw appends because the body did not already end with one.
	w := &errWriter{allowed: 1}
	if err := Raw(w, []byte("{\"a\":1}")); err == nil {
		t.Fatal("Raw() error = nil, want the trailing-newline write error")
	}
}

func TestKeyValue_rendersEachPairAsALine(t *testing.T) {
	var buf bytes.Buffer
	err := KeyValue(&buf, [][2]string{
		{"state", "RUNNING"},
		{"bucketCount", "256"},
	})
	if err != nil {
		t.Fatalf("KeyValue() error = %v", err)
	}
	got := buf.String()
	if !strings.Contains(got, "state:") || !strings.Contains(got, "RUNNING") {
		t.Errorf("output = %q, missing the state pair", got)
	}
	if !strings.Contains(got, "bucketCount:") || !strings.Contains(got, "256") {
		t.Errorf("output = %q, missing the bucketCount pair", got)
	}
}

func TestKeyValue_returnsErrorWhenTheWriteFails(t *testing.T) {
	w := &errWriter{allowed: 0}
	err := KeyValue(w, [][2]string{{"state", "RUNNING"}})
	if err == nil {
		t.Fatal("KeyValue() error = nil, want the underlying write error")
	}
}

func TestTable_rendersHeaderAndEveryRow(t *testing.T) {
	var buf bytes.Buffer
	err := Table(&buf,
		[]string{"ID", "STATUS"},
		[][]string{
			{"1", "DONE"},
			{"2", "FAILED"},
		})
	if err != nil {
		t.Fatalf("Table() error = %v", err)
	}
	got := buf.String()
	lines := strings.Split(strings.TrimRight(got, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d lines, want 3 (header + 2 rows): %q", len(lines), got)
	}
	if !strings.Contains(lines[0], "ID") || !strings.Contains(lines[0], "STATUS") {
		t.Errorf("header line = %q, missing column names", lines[0])
	}
	if !strings.Contains(lines[1], "1") || !strings.Contains(lines[1], "DONE") {
		t.Errorf("row 1 = %q", lines[1])
	}
	if !strings.Contains(lines[2], "2") || !strings.Contains(lines[2], "FAILED") {
		t.Errorf("row 2 = %q", lines[2])
	}
}

func TestTable_returnsErrorWhenTheFirstHeaderCellWriteFails(t *testing.T) {
	w := &errWriter{allowed: 0}
	err := Table(w, []string{"ID", "STATUS"}, nil)
	if err == nil {
		t.Fatal("Table() error = nil, want the underlying write error")
	}
}

func TestTable_returnsErrorWhenTheColumnPaddingWriteFails(t *testing.T) {
	// allowed:1 lets the first header cell through but fails the padding write
	// between it and the next column.
	w := &errWriter{allowed: 1}
	err := Table(w, []string{"ID", "STATUS"}, nil)
	if err == nil {
		t.Fatal("Table() error = nil, want the column-padding write error")
	}
}

func TestTable_returnsErrorWhenARowWriteFails(t *testing.T) {
	// A single-column header fully succeeds in 2 writes (the cell, then its newline);
	// the first row's cell write is the 3rd and is where this budget runs out.
	w := &errWriter{allowed: 2}
	err := Table(w, []string{"ID"}, [][]string{{"1"}, {"2"}})
	if err == nil {
		t.Fatal("Table() error = nil, want the row write error")
	}
}

func TestTable_emptyRowsStillPrintsTheHeader(t *testing.T) {
	var buf bytes.Buffer
	if err := Table(&buf, []string{"ID"}, nil); err != nil {
		t.Fatalf("Table() error = %v", err)
	}
	if got := strings.TrimSpace(buf.String()); got != "ID" {
		t.Errorf("output = %q, want just the header", got)
	}
}

func TestTable_coloredCellsDoNotMisalignSubsequentColumns(t *testing.T) {
	// A colored cell ("true", wrapped in Red - ~9 invisible ANSI bytes) sits next to a
	// plain cell ("false") in the same column, across two rows - the exact shape that
	// breaks text/tabwriter, since it counts the invisible bytes as visible width.
	var buf bytes.Buffer
	err := Table(&buf,
		[]string{"COVERED", "OWNER"},
		[][]string{
			{Colorize("true", Red, true), "worker-1"},
			{"false", "worker-2"},
		})
	if err != nil {
		t.Fatalf("Table() error = %v", err)
	}
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d lines, want 3: %q", len(lines), buf.String())
	}
	// visibleWidth strips ANSI escapes before measuring, matching what a terminal
	// actually renders - a raw byte-offset comparison would flag the escape bytes
	// themselves as misalignment, which is not the bug this test guards against.
	ownerCol := func(line string) int { return strings.Index(ansiEscape.ReplaceAllString(line, ""), "worker-") }
	got1, got2 := ownerCol(lines[1]), ownerCol(lines[2])
	if got1 != got2 {
		t.Errorf("OWNER starts at visible column %d in row 1 but %d in row 2 - colored COVERED cell misaligned it:\n%s", got1, got2, buf.String())
	}
}

func TestCursorHint_printsHintWhenNextCursorIsPresent(t *testing.T) {
	var buf bytes.Buffer
	cursor := "abc123"
	if err := CursorHint(&buf, &cursor); err != nil {
		t.Fatalf("CursorHint() = %v, want nil", err)
	}
	if got := buf.String(); got != "next page: --cursor=abc123\n" {
		t.Errorf("output = %q", got)
	}
}

func TestCursorHint_controlCharactersInTheCursorAreShownAsText(t *testing.T) {
	var buf bytes.Buffer
	cursor := "abc\x1b]0;retitled\x07"
	if err := CursorHint(&buf, &cursor); err != nil {
		t.Fatalf("CursorHint() = %v, want nil", err)
	}
	if got := buf.String(); got != `next page: --cursor=abc\x1b]0;retitled\x07`+"\n" {
		t.Errorf("output = %q", got)
	}
}

func TestCursorHint_printsNothingWhenNextCursorIsNil(t *testing.T) {
	var buf bytes.Buffer
	if err := CursorHint(&buf, nil); err != nil {
		t.Fatalf("CursorHint() = %v, want nil", err)
	}
	if buf.Len() != 0 {
		t.Errorf("output = %q, want empty", buf.String())
	}
}

func TestCursorHint_printsNothingWhenNextCursorIsEmptyString(t *testing.T) {
	var buf bytes.Buffer
	empty := ""
	if err := CursorHint(&buf, &empty); err != nil {
		t.Fatalf("CursorHint() = %v, want nil", err)
	}
	if buf.Len() != 0 {
		t.Errorf("output = %q, want empty", buf.String())
	}
}

func TestColorize_wrapsInTheColorCodeWhenEnabled(t *testing.T) {
	got := Colorize("PENDING", Yellow, true)
	want := "\033[33mPENDING\033[0m"
	if got != want {
		t.Errorf("Colorize(...) = %q, want %q", got, want)
	}
}

func TestColorBar_onlyTheFilledCellsAreColored(t *testing.T) {
	got := ColorBar(5, 10, 10, Red, true)
	want := "\033[31m" + strings.Repeat("█", 5) + "\033[0m" + strings.Repeat("░", 5)
	if got != want {
		t.Errorf("ColorBar(5, 10, 10, Red, true) = %q, want %q", got, want)
	}
}

func TestColorBar_emitsNoEscapeCodesWhenDisabled(t *testing.T) {
	got := ColorBar(5, 10, 10, Red, false)
	want := strings.Repeat("\u2588", 5) + strings.Repeat("\u2591", 5)
	if got != want {
		t.Errorf("ColorBar(..., false) = %q, want the plain bar %q", got, want)
	}
}

func TestColorBar_emptyBarHasNoColorCodesAtAll(t *testing.T) {
	// value=0: nothing filled, so there is nothing to color - Colorize("", ...) must not
	// still emit a color/reset pair around an empty string.
	got := ColorBar(0, 10, 10, Red, true)
	if strings.Contains(got, "\033[") {
		t.Errorf("ColorBar(0, ...) = %q, want no ANSI codes when there are no filled cells", got)
	}
	if got != strings.Repeat("░", 10) {
		t.Errorf("ColorBar(0, ...) = %q, want fully empty", got)
	}
}

func TestColorize_returnsUnmodifiedWhenDisabled(t *testing.T) {
	got := Colorize("PENDING", Yellow, false)
	if got != "PENDING" {
		t.Errorf("Colorize(..., false) = %q, want the plain string unmodified", got)
	}
}

func TestColorBar_fullyFilledWhenValueEqualsScale(t *testing.T) {
	got := ColorBar(10, 10, 10, Red, false)
	if got != strings.Repeat("█", 10) {
		t.Errorf("ColorBar(10, 10, 10, Red, false) = %q, want fully filled", got)
	}
}

func TestColorBar_emptyWhenValueIsZero(t *testing.T) {
	got := ColorBar(0, 10, 10, Red, false)
	if got != strings.Repeat("░", 10) {
		t.Errorf("ColorBar(0, 10, 10, Red, false) = %q, want fully empty", got)
	}
}

func TestColorBar_halfFilledAtHalfTheScale(t *testing.T) {
	got := ColorBar(5, 10, 10, Red, false)
	want := strings.Repeat("█", 5) + strings.Repeat("░", 5)
	if got != want {
		t.Errorf("ColorBar(5, 10, 10, Red, false) = %q, want %q", got, want)
	}
}

func TestColorBar_zeroScaleRendersEmptyRatherThanDividingByZero(t *testing.T) {
	got := ColorBar(3, 0, 8, Red, false)
	if got != strings.Repeat("░", 8) {
		t.Errorf("ColorBar(3, 0, 8, Red, false) = %q, want fully empty", got)
	}
}

func TestColorBar_valueAboveMaxClampsToFull(t *testing.T) {
	got := ColorBar(999, 10, 6, Red, false)
	if got != strings.Repeat("█", 6) {
		t.Errorf("ColorBar(999, 10, 6, Red, false) = %q, want fully filled, not overflowing", got)
	}
}

func TestColorBar_negativeValueClampsToEmpty(t *testing.T) {
	got := ColorBar(-5, 10, 6, Red, false)
	if got != strings.Repeat("░", 6) {
		t.Errorf("ColorBar(-5, 10, 6, Red, false) = %q, want fully empty", got)
	}
}

func TestColorBar_zeroWidthIsEmptyString(t *testing.T) {
	if got := ColorBar(5, 10, 0, Red, false); got != "" {
		t.Errorf("ColorBar(5, 10, 0, Red, false) = %q, want empty string", got)
	}
}

// A value the server only relays (a correlation id taken from an inbound request, a broker's error
// text) must not drive the operator's terminal: an OSC sequence can retitle the window or plant a
// link, a carriage return can overwrite the line it is on. Each is shown as its escape instead.
func TestKeyValue_serverValuesCannotSendTerminalControlSequences(t *testing.T) {
	var buf bytes.Buffer
	if err := KeyValue(&buf, [][2]string{{"correlationId", "corr\x1b]0;pwned\x07-1\rok"}}); err != nil {
		t.Fatalf("KeyValue() error = %v", err)
	}
	got := buf.String()
	for _, control := range []string{"\x1b", "\x07", "\r"} {
		if strings.Contains(got, control) {
			t.Errorf("KeyValue() = %q, still carries the control character %q", got, control)
		}
	}
	if !strings.Contains(got, `corr\x1b]0;pwned\x07-1\x0dok`) {
		t.Errorf("KeyValue() = %q, want the control characters shown escaped", got)
	}
}

func TestTable_serverValuesCannotSendTerminalControlSequences(t *testing.T) {
	var buf bytes.Buffer
	// The second cell uses the single-character (C1) form of the same introducer.
	if err := Table(&buf, []string{"ID", "TYPE"}, [][]string{{"order\x1b[2Jx", "type\u009b2J"}}); err != nil {
		t.Fatalf("Table() error = %v", err)
	}
	if got := buf.String(); strings.ContainsAny(got, "\x1b\u009b") {
		t.Errorf("Table() = %q, still carries a screen-clearing sequence", got)
	}
}
