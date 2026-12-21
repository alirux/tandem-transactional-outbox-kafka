package cmd

import (
	"strings"
	"testing"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/exitcode"
)

func TestOperationsList_humanTableWithTheNextCursorHint(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /operations": {{200, "operation_page.json"}}})
	stdout, _, code := execute(t, server.URL, "operations", "list", "--consumer", "billing", "--limit", "3")
	if code != exitcode.Success {
		t.Fatalf("exit code = %d", code)
	}
	for _, want := range []string{"RESET", "SKIP", "REWIND", "/orders / orders / order-7", "41 -> 42", "alice",
		"every mark", "next page: --cursor=10"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout misses %q:\n%s", want, stdout)
		}
	}
	if q := server.sent()[0].query; !strings.Contains(q, "limit=3") || !strings.Contains(q, "consumer=billing") {
		t.Errorf("query = %q", q)
	}
}

func TestOperationsList_jsonIsTheBodyUnchanged(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /operations": {{200, "operation_page.json"}}})
	stdout, _, _ := execute(t, server.URL, "operations", "list", "--consumer", "billing", "--output", "json")
	if !strings.Contains(stdout, `"nextCursor":"10"`) || strings.Contains(stdout, "next page") {
		t.Errorf("stdout = %s", stdout)
	}
}

func TestOperationsList_sendsTheCursorAndOmitsTheDefaultLimit(t *testing.T) {
	server := newRecordingServer(t, map[string][]route{"GET /operations": {{200, "operation_page.json"}}})
	execute(t, server.URL, "operations", "list", "--consumer", "billing", "--cursor", "10")
	q := server.sent()[0].query
	if !strings.Contains(q, "cursor=10") || strings.Contains(q, "limit=") {
		t.Errorf("query = %q", q)
	}
}

func TestKindCell_coloursSkipYellowAndResetDeleteRedOnly(t *testing.T) {
	if got := kindCell(appWithColor(true), "SKIP"); !strings.Contains(got, "\033[33m") {
		t.Errorf("SKIP = %q", got)
	}
	for _, k := range []string{"RESET", "DELETE"} {
		if got := kindCell(appWithColor(true), k); !strings.Contains(got, "\033[31m") {
			t.Errorf("%s = %q", k, got)
		}
	}
	if got := kindCell(appWithColor(true), "REWIND"); got != "REWIND" {
		t.Errorf("an unknown kind must stay plain, got %q", got)
	}
	if got := kindCell(appWithColor(false), "SKIP"); got != "SKIP" {
		t.Errorf("without color = %q", got)
	}
}
