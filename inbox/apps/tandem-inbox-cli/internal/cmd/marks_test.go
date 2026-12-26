package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/exitcode"
)

const consumerFlags = "--consumer=billing --source=/orders --stream=orders --aggregate-id=order-7"

func args(s string) []string { return strings.Fields(s) }

// recorded is one request a recordingServer received.
type recorded struct {
	method, path, query string
	body                map[string]any
}

// recordingServer answers each request with the next response of its route and records the
// request, so a test asserts both what the CLI sent and what it did with the answer.
type recordingServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []recorded
}

func newRecordingServer(t *testing.T, routes map[string][]route) *recordingServer {
	t.Helper()
	rs := &recordingServer{}
	next := map[string]int{}
	rs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		rs.mu.Lock()
		rs.requests = append(rs.requests, recorded{r.Method, r.URL.Path, r.URL.RawQuery, body})
		key := r.Method + " " + r.URL.Path
		responses := routes[key]
		i := next[key]
		if i < len(responses)-1 {
			next[key] = i + 1
		}
		rs.mu.Unlock()
		if len(responses) == 0 {
			http.NotFound(w, r)
			return
		}
		serveFixture(w, responses[i])
	}))
	t.Cleanup(rs.Close)
	return rs
}

func (rs *recordingServer) sent() []recorded {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return append([]recorded(nil), rs.requests...)
}

func TestMarksGet_humanShowsTheMarkItsWindowPositionAndAge(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, "mark.json"}}})
	stdout, _, code := execute(t, server.URL, args("marks get "+consumerFlags)...)
	if code != exitcode.Success {
		t.Fatalf("exit code = %d", code)
	}
	for _, want := range []string{"mark:", "42", "recentIds:", "42, 41, 40", "partition 3, offset 1042",
		"2026-11-22T10:15:30Z (", " ago)"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout misses %q:\n%s", want, stdout)
		}
	}
	got := server.sent()[0].query
	for _, want := range []string{"consumer=billing", "source=%2Forders", "stream=orders", "aggregateId=order-7"} {
		if !strings.Contains(got, want) {
			t.Errorf("query %q misses %q", got, want)
		}
	}
}

func TestMarksGet_humanShowsTheSkippedIdsOnlyWhenThereAreAny(t *testing.T) {
	for fixture, want := range map[string]bool{"mark_skipped.json": true, "mark.json": false} {
		server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, fixture}}})
		stdout, _, _ := execute(t, server.URL, args("marks get "+consumerFlags)...)
		if got := strings.Contains(stdout, "skippedIds:"); got != want {
			t.Errorf("%s: skipped ids shown = %v, want %v:\n%s", fixture, got, want, stdout)
		}
		if want && !strings.Contains(stdout, "45, 1732000000000") {
			t.Errorf("%s: stdout misses the skipped ids:\n%s", fixture, stdout)
		}
	}
}

func TestMarksGetWatch_humanShowsTheSkippedIdsOnlyWhenThereAreAny(t *testing.T) {
	for fixture, want := range map[string]bool{"mark_skipped.json": true, "mark.json": false} {
		server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, fixture}}})
		stdout, _, err := watchUntilCancelled(t, server.URL, 130*time.Millisecond, "--interval", "20ms")
		if err != nil {
			t.Fatalf("Execute() error = %v", err)
		}
		if got := strings.Contains(stdout, "45, 1732000000000"); got != want {
			t.Errorf("%s: skipped ids shown = %v, want %v:\n%s", fixture, got, want, stdout)
		}
	}
}

func TestMarksGet_jsonIsTheBodyUnchangedWithoutHTMLEscaping(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, "mark_markup.json"}}})
	stdout, _, _ := execute(t, server.URL, append(args("marks get "+consumerFlags), "--output", "json")...)
	if !strings.Contains(stdout, "<b>order-7</b> & co") {
		t.Errorf("json output must be the body unchanged, got %q", stdout)
	}
}

func TestMarksGet_humanEscapesTheControlCharactersOfServerValues(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, "mark_markup.json"}}})
	stdout, _, _ := execute(t, server.URL, args("marks get "+consumerFlags)...)
	if strings.ContainsAny(stdout, "\x1b\x07") {
		t.Errorf("a server value drove the terminal: %q", stdout)
	}
	if !strings.Contains(stdout, `\x1b]0;pwned`) {
		t.Errorf("the escape should be shown escaped, got %q", stdout)
	}
}

func TestMarksGet_aMissingSelectorFlagIsAUsageErrorBeforeAnyRequest(t *testing.T) {
	server := newRecordingServer(t, nil)
	_, stderr, code := execute(t, server.URL, args("marks get --consumer=billing --source=/orders --stream=orders")...)
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
	_ = stderr
	if n := len(server.sent()); n != 0 {
		t.Errorf("sent %d requests, want none", n)
	}
}

func TestMarksGet_notFoundExitsWithItsCode(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{404, "not_found.json"}}})
	_, _, code := execute(t, server.URL, args("marks get "+consumerFlags)...)
	if code != exitcode.NotFound {
		t.Errorf("exit code = %d, want %d", code, exitcode.NotFound)
	}
}

func TestMarks_aStoreFailureExitsWithItsOwnCode(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{503, "store_unavailable.json"}}})
	_, _, code := execute(t, server.URL, args("marks get "+consumerFlags)...)
	if code != exitcode.StoreUnavailable {
		t.Errorf("exit code = %d, want %d", code, exitcode.StoreUnavailable)
	}
}

func TestMarks_theHostsRefusalExitsUnauthorizedWhateverItsBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("<html>no</html>"))
	}))
	defer server.Close()
	_, _, code := execute(t, server.URL, args("marks get "+consumerFlags)...)
	if code != exitcode.Unauthorized {
		t.Errorf("exit code = %d, want %d", code, exitcode.Unauthorized)
	}
}

func TestMarksSkip_withYesSendsTheSkipWithItsReason(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"POST /marks/skip": {{200, "mark.json"}}})
	_, _, code := execute(t, server.URL, append(args("marks skip "+consumerFlags+" --event-id=42 --yes"),
		"--reason", "INC-7 poison event")...)
	if code != exitcode.Success {
		t.Fatalf("exit code = %d", code)
	}
	body := server.sent()[0].body
	if body["eventId"] != float64(42) || body["reason"] != "INC-7 poison event" || body["source"] != "/orders" {
		t.Errorf("skip sent %v", body)
	}
}

func TestMarksSkip_withoutYesAndATerminalRefusesBeforeAnyRequest(t *testing.T) {
	server := newRecordingServer(t, nil)
	_, _, code := execute(t, server.URL, append(args("marks skip "+consumerFlags+" --event-id=42"),
		"--reason", "poison")...)
	if code != exitcode.ConfirmationRequired {
		t.Errorf("exit code = %d, want %d", code, exitcode.ConfirmationRequired)
	}
	if n := len(server.sent()); n != 0 {
		t.Errorf("sent %d requests, want none", n)
	}
}

func TestMarksSkip_needsAReason(t *testing.T) {
	_, _, code := executeNoServer(t, append([]string{"--base-url", "http://unused.invalid"},
		args("marks skip "+consumerFlags+" --event-id=42 --yes")...)...)
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
}

func TestMarksReset_dryRunCountsWithoutAcknowledging(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"POST /marks/reset": {{200, "result_dry.json"}}})
	stdout, _, code := execute(t, server.URL, append(args("marks reset --consumer=billing --source=/orders --from-id=40 --dry-run"),
		"--reason", "bug 42")...)
	if code != exitcode.Success {
		t.Fatalf("exit code = %d", code)
	}
	body := server.sent()[0].body
	if body["dryRun"] != true || body["acknowledgeConsumerStopped"] != false || body["fromId"] != float64(40) {
		t.Errorf("dry run sent %v", body)
	}
	if _, has := body["stream"]; has {
		t.Errorf("a reset by source sent a stream: %v", body)
	}
	if !strings.Contains(stdout, "marks:") || !strings.Contains(stdout, "3") {
		t.Errorf("stdout = %s", stdout)
	}
}

func TestMarksReset_yesIsTheAcknowledgementOfTheStoppedConsumer(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"POST /marks/reset": {{200, "result_done.json"}}})
	_, _, code := execute(t, server.URL, append(args(
		"marks reset --consumer=billing --source=/orders --stream=orders --aggregate-id=order-7 --from-id=40 --yes"),
		"--reason", "bug 42")...)
	if code != exitcode.Success {
		t.Fatalf("exit code = %d", code)
	}
	sent := server.sent()
	if len(sent) != 1 {
		t.Fatalf("sent %d requests, want the write alone", len(sent))
	}
	body := sent[0].body
	if body["dryRun"] != false || body["acknowledgeConsumerStopped"] != true || body["aggregateId"] != "order-7" {
		t.Errorf("reset sent %v", body)
	}
}

func TestMarksReset_withoutYesAndATerminalRefusesBeforeAnyRequest(t *testing.T) {
	server := newRecordingServer(t, nil)
	_, stderr, code := execute(t, server.URL, append(args("marks reset --consumer=billing --source=/orders --from-id=40"),
		"--reason", "bug")...)
	if code != exitcode.ConfirmationRequired {
		t.Errorf("exit code = %d, want %d", code, exitcode.ConfirmationRequired)
	}
	if n := len(server.sent()); n != 0 {
		t.Errorf("sent %d requests, want none", n)
	}
	_ = stderr
}

func TestMarksReset_anAggregateNeedsItsStream(t *testing.T) {
	_, _, code := executeNoServer(t, append([]string{"--base-url", "http://unused.invalid"}, append(args(
		"marks reset --consumer=billing --source=/orders --aggregate-id=order-7 --from-id=40 --yes"),
		"--reason", "bug")...)...)
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
}

func TestMarksReset_onATerminalSendsTheDryRunShowsTheLatestWriteThenAsks(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"POST /marks/reset": {{200, "result_dry.json"}, {200, "result_done.json"}}})
	app := terminalApp(t, server.URL, "y\n")
	cmd := newMarksResetCmd()
	cmd.SetArgs(append(args("--consumer=billing --source=/orders --from-id=40"), "--reason", "bug"))
	cmd.SetContext(withApp(context.Background(), app))
	if err := cmd.Execute(); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	sent := server.sent()
	if len(sent) != 2 || sent[0].body["dryRun"] != true || sent[1].body["acknowledgeConsumerStopped"] != true {
		t.Fatalf("want the dry run then the acknowledged write, sent %v", sent)
	}
	prompt := app.IO.Err.(*bytes.Buffer).String()
	for _, want := range []string{"3 marks would be changed", "last written 2026-11-22T10:15:30Z", "Every instance of the consumer is stopped"} {
		if !strings.Contains(prompt, want) {
			t.Errorf("prompt misses %q:\n%s", want, prompt)
		}
	}
}

func TestMarksDelete_aDeclinedQuestionWritesNothing(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"POST /marks/delete": {{200, "result_dry.json"}}})
	app := terminalApp(t, server.URL, "n\n")
	cmd := newMarksDeleteCmd()
	cmd.SetArgs(append(args("--consumer=billing"), "--reason", "rebuilt"))
	cmd.SetContext(withApp(context.Background(), app))
	err := cmd.Execute()
	if exitcode.CodeOf(err) != exitcode.ConfirmationRequired {
		t.Fatalf("error = %v, want ConfirmationRequired", err)
	}
	if sent := server.sent(); len(sent) != 1 || sent[0].body["dryRun"] != true {
		t.Errorf("want the dry run only, sent %v", sent)
	}
}

func TestMarksDelete_aServerRefusalOfTheAcknowledgementExitsAsAConfirmation(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"POST /marks/delete": {{400, "consumer_stop.json"}}})
	_, _, code := execute(t, server.URL, append(args("marks delete --consumer=billing --yes"), "--reason", "rebuilt")...)
	if code != exitcode.ConfirmationRequired {
		t.Errorf("exit code = %d, want %d", code, exitcode.ConfirmationRequired)
	}
}

func TestLastWriteNote_aRecentWriteWarnsThatTheConsumerMayRun(t *testing.T) {
	now := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	recent := now.Add(-5 * time.Second)
	old := now.Add(-2 * time.Hour)
	if got := lastWriteNote(appWithColor(false), &recent, now); !strings.Contains(got, "may still be running") {
		t.Errorf("recent: %q", got)
	}
	if got := lastWriteNote(appWithColor(true), &recent, now); !strings.Contains(got, "\033[31m") {
		t.Errorf("recent with color should be red: %q", got)
	}
	if got := lastWriteNote(appWithColor(false), &old, now); strings.Contains(got, "may still") {
		t.Errorf("old: %q", got)
	}
	if got := lastWriteNote(appWithColor(false), nil, now); got != "no mark is selected" {
		t.Errorf("none: %q", got)
	}
}

func TestMarksGetWatch_humanRedrawsTheMarkUntilCancelled(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, "mark.json"}}})
	stdout, _, err := watchUntilCancelled(t, server.URL, 130*time.Millisecond, "--interval", "20ms")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if n := strings.Count(stdout, "Tandem Inbox mark:"); n < 2 {
		t.Errorf("want several frames, got %d:\n%s", n, stdout)
	}
	if !strings.Contains(stdout, "since the watch started: +0") {
		t.Errorf("stdout = %s", stdout)
	}
	if strings.Contains(stdout, "\033[") {
		t.Errorf("off a terminal frames must not move the cursor: %q", stdout)
	}
}

func TestMarksGetWatch_jsonAFailedRequestGoesToStderrAndTheLoopGoesOn(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{500, "problem_internal_error.json"}}})
	stdout, stderr, err := watchUntilCancelled(t, server.URL, 130*time.Millisecond, "--interval", "20ms", "--output", "json")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if stdout != "" {
		t.Errorf("stdout must stay clean, got %q", stdout)
	}
	if n := strings.Count(stderr, "Error:"); n < 2 {
		t.Errorf("want the loop to go on past the failure, got %d errors:\n%s", n, stderr)
	}
}

func TestMarksGetWatch_aResponseThisBuildCannotReadStopsTheLoop(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, "malformed.json"}}})
	if _, _, err := watchUntilCancelled(t, server.URL, 200*time.Millisecond, "--interval", "20ms"); err == nil {
		t.Fatal("want an error from the unreadable response")
	}
}

func TestMarksGetWatch_jsonStopsWhenStdoutCannotBeWritten(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{200, "mark.json"}}})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	root := NewRootCmd()
	root.SetContext(ctx)
	root.SetOut(failWriter{})
	root.SetErr(&bytes.Buffer{})
	root.SetArgs(append([]string{"--base-url", server.URL}, append(args("marks get "+consumerFlags),
		"--watch", "--interval", "20ms", "--output", "json")...))
	if err := root.Execute(); err == nil {
		t.Fatal("want an error when stdout cannot be written")
	}
}

func TestMarksGetWatch_givesUpWithTheLastErrorWhenEveryReadingFailsForTheErrorTimeout(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{500, "problem_internal_error.json"}}})
	start := time.Now()
	stdout, _, err := watchUntilCancelled(t, server.URL, 10*time.Second, "--interval", "20ms", "--error-timeout", "100ms")
	if err == nil {
		t.Fatal("want the last error once the watch gives up")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("the watch ran %v, want it to give up after its error timeout", elapsed)
	}
	if code := exitcode.CodeOf(err); code != exitcode.UnexpectedError {
		t.Errorf("exit code = %d, want the last error's, %d", code, exitcode.UnexpectedError)
	}
	if !strings.Contains(err.Error(), "no answer for 100ms, the watch gives up (--error-timeout)") {
		t.Errorf("err = %v", err)
	}
	if !strings.Contains(stdout, "Retrying every 20ms, giving up at ") {
		t.Errorf("a failing frame should say when the watch gives up: %s", stdout)
	}
}

func TestMarksGetWatch_aReadingThatSucceedsStartsTheErrorTimeoutAgain(t *testing.T) {
	// Fails, answers, fails again: never 100ms of failures in a row, so it runs until cancelled.
	routes := []route{}
	for range 200 {
		routes = append(routes, route{500, "problem_internal_error.json"}, route{500, "problem_internal_error.json"},
			route{200, "mark.json"})
	}
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": routes})
	if _, _, err := watchUntilCancelled(t, server.URL, 400*time.Millisecond, "--interval", "20ms",
		"--error-timeout", "100ms"); err != nil {
		t.Fatalf("Execute() error = %v, want the watch to keep going", err)
	}
}

func TestMarksGetWatch_jsonGivesUpWithStdoutClean(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{500, "problem_internal_error.json"}}})
	stdout, stderr, err := watchUntilCancelled(t, server.URL, 10*time.Second, "--interval", "20ms", "--error-timeout", "100ms",
		"--output", "json")
	if err == nil || stdout != "" || !strings.Contains(stderr, "giving up at") {
		t.Errorf("err = %v, stdout = %q, stderr = %q", err, stdout, stderr)
	}
}

func TestMarksGetWatch_aZeroErrorTimeoutRetriesUntilInterrupted(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/aggregate": {{500, "problem_internal_error.json"}}})
	stdout, _, err := watchUntilCancelled(t, server.URL, 200*time.Millisecond, "--interval", "20ms", "--error-timeout", "0")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if !strings.Contains(stdout, "Retrying every 20ms until Ctrl+C.") {
		t.Errorf("stdout = %s", stdout)
	}
}

func TestMarksGetWatch_aNegativeErrorTimeoutIsAUsageError(t *testing.T) {
	_, _, code := executeNoServer(t, append([]string{"--base-url", "http://unused.invalid"},
		append(args("marks get "+consumerFlags), "--watch", "--error-timeout", "-1s")...)...)
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
}

func TestMarksGetWatch_aNonPositiveIntervalIsAUsageError(t *testing.T) {
	_, _, code := executeNoServer(t, append([]string{"--base-url", "http://unused.invalid"},
		append(args("marks get "+consumerFlags), "--watch", "--interval", "0s")...)...)
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func watchUntilCancelled(t *testing.T, baseURL string, after time.Duration, extra ...string) (string, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), after)
	defer cancel()
	root := NewRootCmd()
	root.SetContext(ctx)
	var out, errOut bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(append([]string{"--base-url", baseURL}, append(append(args("marks get "+consumerFlags), "--watch"),
		extra...)...))
	err := root.Execute()
	return out.String(), errOut.String(), err
}

// terminalApp is an App that believes it is on a terminal, answering prompts from answer.
func terminalApp(t *testing.T, baseURL, answer string) *App {
	t.Helper()
	c, err := client.NewClient(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	return &App{Client: c, IO: IOStreams{In: strings.NewReader(answer), Out: &bytes.Buffer{}, Err: &bytes.Buffer{},
		TTY: true}}
}
