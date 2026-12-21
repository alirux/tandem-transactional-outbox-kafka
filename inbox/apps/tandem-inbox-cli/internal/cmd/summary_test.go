package cmd

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/exitcode"
)

func TestMarksSummary_humanShowsTotalsStreamsPartitionsAndTheLatestOperation(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/summary": {{200, "summary.json"}}})
	stdout, _, code := execute(t, server.URL, args("marks summary --consumer=billing")...)
	if code != exitcode.Success {
		t.Fatalf("exit code = %d", code)
	}
	for _, want := range []string{"marks:", "1250", "writtenLastMinute:", "37",
		"2026-11-22T10:20:08Z (2s ago)", "#12 RESET by bob, 2026-11-22T09:20:10Z (1h0m0s ago): bug 42 fixed",
		"SOURCE", "LAST_MINUTE", "/pay", "payments", "(30s ago)", "HIGHEST_OFFSET", "5000", "4200",
		"LAST_APPLIED", "2026-11-22T10:16:00Z (4m10s ago)"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout misses %q:\n%s", want, stdout)
		}
	}
	if got := server.sent()[0].query; got != "consumer=billing" {
		t.Errorf("query = %q", got)
	}
}

func TestMarksSummary_jsonIsTheBodyUnchanged(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/summary": {{200, "summary.json"}}})
	stdout, _, _ := execute(t, server.URL, args("marks summary --consumer=billing --output json")...)
	if !strings.Contains(stdout, `"futureField":true`) {
		t.Errorf("json output must be the body unchanged, got %q", stdout)
	}
}

func TestMarksSummary_aConsumerNameWithNoMarkShowsZeros(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/summary": {{200, "summary_empty.json"}}})
	stdout, _, code := execute(t, server.URL, args("marks summary --consumer=billing")...)
	if code != exitcode.Success || !strings.Contains(stdout, "marks:") || strings.Contains(stdout, "SOURCE") {
		t.Errorf("exit code = %d, stdout:\n%s", code, stdout)
	}
}

func TestMarksSummary_needsAConsumer(t *testing.T) {
	_, _, code := executeNoServer(t, "--base-url", "http://unused.invalid", "marks", "summary")
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
}

func TestMarksSummaryWatch_drawsBarsAndTheOffsetRateFromTheSecondFrame(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /marks/summary": {
		{200, "summary.json"}, {200, "summary_later.json"}}})
	stdout, _, err := watchSummaryUntilCancelled(t, server.URL, 130*time.Millisecond, "--interval", "20ms")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if n := strings.Count(stdout, "Tandem Inbox summary:"); n < 2 {
		t.Fatalf("want several frames, got %d:\n%s", n, stdout)
	}
	for _, want := range []string{`Consumer "billing": 1250 marks, 37 written in the last minute`,
		"Latest operation: #", "WRITTEN IN THE LAST MINUTE", "/orders orders", "█", "APPLIED/S", "LAST_APPLIED",
		"4m20s ago", // partition 1 applied nothing since 10:16:00 while partition 0 moved
		"25.0",      // partition 0 moved 250 offsets in 10 s of the store's clock
		"0.0"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout misses %q:\n%s", want, stdout)
		}
	}
}

func TestMarksSummaryWatch_aNonPositiveIntervalIsAUsageError(t *testing.T) {
	_, _, code := executeNoServer(t, "--base-url", "http://unused.invalid", "marks", "summary",
		"--consumer=billing", "--watch", "--interval", "0s")
	if code != exitcode.UsageError {
		t.Errorf("exit code = %d, want %d", code, exitcode.UsageError)
	}
}

func TestSummaryDashboard_showsTheMostActiveRowsInTheirOwnOrder(t *testing.T) {
	summary := func(readAt time.Time, offset func(i int) int64) client.MarksSummary {
		s := client.MarksSummary{Consumer: "billing", ReadAt: readAt}
		for i := 0; i < dashboardRows+5; i++ {
			var written int64 = 1
			if i == dashboardRows+4 {
				written = 50 // the last stream by name is the busiest
			}
			s.Streams = append(s.Streams, client.StreamMarks{Source: "/s", Stream: fmt.Sprintf("t%02d", i),
				WrittenLastMinute: written, LastWriteAt: readAt,
				Partitions: []client.PartitionOffset{{Partition: 0, HighestOffset: offset(i), LastWriteAt: readAt}}})
		}
		return s
	}
	t0 := time.Now()
	before := summary(t0, func(int) int64 { return 100 })
	// only t24's partition moves between the frames
	after := summary(t0.Add(10*time.Second), func(i int) int64 {
		if i == dashboardRows+4 {
			return 600
		}
		return 100
	})
	var b strings.Builder
	writeSummaryDashboard(&b, appWithColor(false), after, &before)
	frame := b.String()
	for _, want := range []string{"and 5 quieter streams", "and 5 slower partitions", "/s t24", "50.0"} {
		if !strings.Contains(frame, want) {
			t.Errorf("frame misses %q:\n%s", want, frame)
		}
	}
	if strings.Contains(frame, "/s t19 ") {
		t.Errorf("a quiet stream beyond the first twenty is shown:\n%s", frame)
	}
	if strings.Index(frame, "/s t18") > strings.Index(frame, "/s t24") {
		t.Errorf("the rows must keep their order:\n%s", frame)
	}
}

func TestSummaryDashboard_aPartitionHeldWhileItsStreamMovesIsYellowAndAlwaysShown(t *testing.T) {
	t0 := time.Now()
	summary := func(readAt time.Time, moving int64) client.MarksSummary {
		s := client.MarksSummary{Consumer: "billing", ReadAt: readAt}
		st := client.StreamMarks{Source: "/s", Stream: "orders", WrittenLastMinute: 40, LastWriteAt: readAt}
		for p := int32(0); p < dashboardRows+3; p++ {
			po := client.PartitionOffset{Partition: p, HighestOffset: moving, LastWriteAt: readAt}
			if p == dashboardRows+2 { // the last by number, held for five minutes
				po = client.PartitionOffset{Partition: p, HighestOffset: 7, LastWriteAt: t0.Add(-5 * time.Minute)}
			}
			st.Partitions = append(st.Partitions, po)
		}
		s.Streams = []client.StreamMarks{st}
		return s
	}
	before := summary(t0, 100)
	after := summary(t0.Add(10*time.Second), 200)
	var b strings.Builder
	writeSummaryDashboard(&b, appWithColor(true), after, &before)
	frame := b.String()
	held := fmt.Sprintf("orders  %d", dashboardRows+2)
	if !strings.Contains(frame, held) {
		t.Fatalf("the held partition must be among the rows shown, though it is the slowest:\n%s", frame)
	}
	if !strings.Contains(frame, "\033[33m5m10s ago") {
		t.Errorf("the held partition's last application should be yellow:\n%q", frame)
	}
	if strings.Count(frame, "\033[33m") != 2 {
		t.Errorf("only the held partition and its note are yellow:\n%q", frame)
	}
	note := fmt.Sprintf("Held: partition orders %d has applied nothing for over a minute", dashboardRows+2)
	if !strings.Contains(strings.Join(strings.Fields(frame), " "), note) {
		t.Errorf("a note should say why it is yellow:\n%s", frame)
	}
}

func TestSummaryDashboard_aStreamWithNoRecentWriteHoldsNoPartition(t *testing.T) {
	// Nothing arrives at all: every partition is old, none is held behind the others.
	t0 := time.Now()
	s := client.MarksSummary{Consumer: "billing", ReadAt: t0, Streams: []client.StreamMarks{{Source: "/s",
		Stream: "orders", LastWriteAt: t0.Add(-time.Hour), Partitions: []client.PartitionOffset{
			{Partition: 0, HighestOffset: 5, LastWriteAt: t0.Add(-time.Hour)}}}}}
	var b strings.Builder
	writeSummaryDashboard(&b, appWithColor(true), s, nil)
	if strings.Contains(b.String(), "\033[33m") {
		t.Errorf("an idle stream is not held:\n%q", b.String())
	}
}

func watchSummaryUntilCancelled(t *testing.T, baseURL string, after time.Duration, extra ...string) (string, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), after)
	defer cancel()
	root := NewRootCmd()
	root.SetContext(ctx)
	var out, errOut bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(append([]string{"--base-url", baseURL, "marks", "summary", "--consumer=billing", "--watch"}, extra...))
	err := root.Execute()
	return out.String(), errOut.String(), err
}

func TestSummaryDashboard_explainsAStillPartitionSoonAfterAReset(t *testing.T) {
	t0 := time.Now()
	frame := func(op *client.Operation, offsetAfter int64) string {
		s := func(readAt time.Time, offset int64) client.MarksSummary {
			return client.MarksSummary{Consumer: "billing", ReadAt: readAt, LatestOperation: op,
				Streams: []client.StreamMarks{{Source: "/s", Stream: "orders", LastWriteAt: readAt,
					Partitions: []client.PartitionOffset{{Partition: 0, HighestOffset: offset, LastWriteAt: readAt}}}}}
		}
		before := s(t0, 100)
		var b strings.Builder
		writeSummaryDashboard(&b, appWithColor(false), s(t0.Add(10*time.Second), offsetAfter), &before)
		return b.String()
	}
	reset := &client.Operation{Kind: client.RESET, MarksChanged: 3, PerformedAt: t0.Add(-2 * time.Minute)}
	if got := frame(reset, 100); !strings.Contains(got, "A reset 2m10s ago lowered marks.") ||
		!strings.Contains(got, "duplicates, which write nothing") {
		t.Errorf("want the hint after a recent reset with a still partition:\n%s", got)
	}
	for name, got := range map[string]string{
		"partitions moving": frame(reset, 150),
		"an old reset": frame(&client.Operation{Kind: client.RESET, MarksChanged: 3,
			PerformedAt: t0.Add(-2 * time.Hour)}, 100),
		"a reset that lowered nothing": frame(&client.Operation{Kind: client.RESET,
			PerformedAt: t0.Add(-time.Minute)}, 100),
		"a skip":       frame(&client.Operation{Kind: client.SKIP, PerformedAt: t0.Add(-time.Minute)}, 100),
		"no operation": frame(nil, 100),
	} {
		if strings.Contains(got, "A reset") {
			t.Errorf("%s: no hint expected:\n%s", name, got)
		}
	}
}

func TestHeldNote_namesEveryHeldPartition(t *testing.T) {
	if got := heldNote([]partitionRate{{stream: "orders", partition: 1}}); got != "" {
		t.Errorf("no held partition, got %q", got)
	}
	got := heldNote([]partitionRate{{stream: "orders", partition: 1, held: true}, {stream: "orders", partition: 2},
		{stream: "payments", partition: 0, held: true}})
	if !strings.HasPrefix(got, "Held: partitions orders 1, payments 0 have applied nothing") {
		t.Errorf("got %q", got)
	}
}
