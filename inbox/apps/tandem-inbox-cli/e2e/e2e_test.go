//go:build e2e

// Package e2e runs the built tandem-inbox-cli against the standalone Admin API server and PostgreSQL
// (docs/LLD-cli.md section 8): what the unit tests' canned responses cannot prove, that the CLI and the
// server speak the same contract.
package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const baseURL = "http://127.0.0.1:18080/tandem-inbox/admin/v1"

func TestMain(m *testing.M) {
	for _, name := range []string{"TANDEM_INBOX_ADMIN_URL", "TANDEM_INBOX_ADMIN_TOKEN", "TANDEM_INBOX_ADMIN_API_KEY",
		"TANDEM_INBOX_ADMIN_CA_CERT", "HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"} {
		_ = os.Unsetenv(name)
	}
	if out, err := compose("up", "-d", "--wait", "--wait-timeout", "180"); err != nil {
		fmt.Fprintf(os.Stderr, "docker compose up failed: %v\n%s\n", err, out)
		logs, _ := compose("logs", "--no-color")
		fmt.Fprintln(os.Stderr, logs)
		_, _ = compose("down", "-v")
		os.Exit(1)
	}
	code := m.Run()
	if code != 0 {
		logs, _ := compose("logs", "--no-color", "admin")
		fmt.Fprintln(os.Stderr, logs)
	}
	_, _ = compose("down", "-v")
	os.Exit(code)
}

func compose(args ...string) (string, error) {
	out, err := exec.Command("docker", append([]string{"compose", "-f", "compose.yaml"}, args...)...).CombinedOutput()
	return string(out), err
}

// cli runs the built binary with the given arguments and returns its stdout, stderr and exit code.
func cli(t *testing.T, args ...string) (string, string, int) {
	t.Helper()
	binary, err := filepath.Abs("../bin/tandem-inbox-cli")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, append([]string{"--base-url", baseURL}, args...)...)
	var stdout, stderr strings.Builder
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	code := 0
	if exit, ok := err.(*exec.ExitError); ok {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatalf("running %v: %v", args, err)
	}
	return stdout.String(), stderr.String(), code
}

func jsonOf(t *testing.T, s string) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, s)
	}
	return v
}

var aggregate = []string{"--consumer", "billing", "--source", "/orders", "--stream", "orders", "--aggregate-id", "order-7"}

func TestTheCommandsDriveTheServer(t *testing.T) {
	out, stderr, code := cli(t, append(append([]string{"marks", "get"}, aggregate...), "--output", "json")...)
	if code != 0 || jsonOf(t, out)["mark"] != float64(5) {
		t.Fatalf("get: code %d, %s %s", code, out, stderr)
	}

	// The seed was written an hour ago: one mark, none in the last minute, offset 105 on partition 0.
	out, stderr, code = cli(t, "marks", "summary", "--consumer", "billing", "--output", "json")
	if code != 0 || !strings.Contains(out, `"marks":1,"writtenLastMinute":0`) ||
		!strings.Contains(out, `"partitions":[{"partition":0,"highestOffset":105,"lastWriteAt":`) {
		t.Fatalf("summary: code %d, %s %s", code, out, stderr)
	}

	out, stderr, code = cli(t, append(append([]string{"marks", "skip"}, aggregate...),
		"--event-id", "6", "--reason", "e2e poison", "--yes", "--output", "json")...)
	if code != 0 || jsonOf(t, out)["mark"] != float64(5) || !strings.Contains(out, `"skippedIds":[6]`) {
		t.Fatalf("skip: code %d, %s %s", code, out, stderr)
	}

	out, stderr, code = cli(t, "marks", "reset", "--consumer", "billing", "--source", "/orders", "--from-id", "4",
		"--reason", "e2e reprocess", "--dry-run", "--output", "json")
	if code != 0 || jsonOf(t, out)["marks"] != float64(1) || jsonOf(t, out)["lastWriteAt"] == nil {
		t.Fatalf("reset dry run: code %d, %s %s", code, out, stderr)
	}

	_, _, code = cli(t, "marks", "reset", "--consumer", "billing", "--source", "/orders", "--from-id", "4",
		"--reason", "e2e reprocess")
	if code != 7 {
		t.Fatalf("a reset without --yes off a terminal must exit 7, got %d", code)
	}

	out, stderr, code = cli(t, "marks", "reset", "--consumer", "billing", "--source", "/orders", "--from-id", "4",
		"--reason", "e2e reprocess", "--yes", "--output", "json")
	if code != 0 || jsonOf(t, out)["marks"] != float64(1) {
		t.Fatalf("reset: code %d, %s %s", code, out, stderr)
	}

	out, _, _ = cli(t, append(append([]string{"marks", "get"}, aggregate...), "--output", "json")...)
	if jsonOf(t, out)["mark"] != float64(3) || strings.Contains(out, "skippedIds") {
		t.Fatalf("after the reset the mark should be 3 and the skip undone: %s", out)
	}

	out, stderr, code = cli(t, "operations", "list", "--consumer", "billing")
	if code != 0 {
		t.Fatalf("operations: code %d, %s", code, stderr)
	}
	for _, want := range []string{"RESET", "SKIP", "unauthenticated", "e2e reprocess", "e2e poison"} {
		if !strings.Contains(out, want) {
			t.Errorf("operations list misses %q:\n%s", want, out)
		}
	}

	_, _, code = cli(t, "marks", "get", "--consumer", "billing", "--source", "/orders", "--stream", "orders",
		"--aggregate-id", "none")
	if code != 4 {
		t.Errorf("an aggregate with no mark must exit 4, got %d", code)
	}
}
