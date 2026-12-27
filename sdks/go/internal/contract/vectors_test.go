package contract

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// inexpressible names the cases Go has no way to write: a Seq holds one mode.
var inexpressible = []string{"seq-two-modes"}

// readVectors decodes a file of schema/write-side. A copy of the module outside the repository has none, so
// the test skips there, unless TANDEM_VECTORS_REQUIRED says that they must be found.
func readVectors(t *testing.T, file string, into any) {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		text, err := os.ReadFile(filepath.Join(dir, "schema", "write-side", file))
		if err == nil {
			if err := json.Unmarshal(text, into); err != nil {
				t.Fatalf("%s: %v", file, err)
			}
			return
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			if os.Getenv("TANDEM_VECTORS_REQUIRED") == "1" {
				t.Fatalf("no schema/write-side/%s above the test", file)
			}
			t.Skipf("no schema/write-side/%s above the test", file)
		}
		dir = parent
	}
}

func logCount(t *testing.T, file string, ran int, skipped []string) {
	t.Helper()
	if ran == 0 {
		t.Errorf("%s: no case ran", file)
	}
	t.Logf("%s: %d cases run, skipped %q", file, ran, skipped)
}

type vectorMessage struct {
	AggregateID   string            `json:"aggregate_id"`
	AggregateType string            `json:"aggregate_type"`
	Type          string            `json:"type"`
	Seq           json.RawMessage   `json:"seq"`
	LockedWrite   bool              `json:"locked_write"`
	ContentType   string            `json:"content_type"`
	Headers       map[string]string `json:"headers"`
	Payload       *string           `json:"payload"`
}

// messageOf decodes the message of a case, and returns false when it holds something this SDK cannot send.
func messageOf(t *testing.T, name string, raw json.RawMessage) (Message, bool) {
	t.Helper()
	if slices.Contains(inexpressible, name) {
		return Message{}, false
	}
	var v vectorMessage
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&v); err != nil {
		t.Logf("%s: not known to this SDK: %v", name, err)
		return Message{}, false
	}

	m := Message{
		AggregateID: v.AggregateID, AggregateType: v.AggregateType, Type: v.Type,
		ContentType: v.ContentType, Headers: v.Headers, LockedWrite: v.LockedWrite,
	}
	if v.Payload != nil {
		m.Payload = []byte(*v.Payload)
	}
	var seq *struct {
		Mode  string
		Value int64
	}
	if err := json.Unmarshal(v.Seq, &seq); err != nil {
		t.Fatalf("%s: seq: %v", name, err)
	}
	if seq != nil {
		mode, known := map[string]SeqMode{"application": SeqApplication, "none": SeqNone}[seq.Mode]
		if !known {
			// Left unset, the message would be refused, and a rejection case would pass for the wrong reason.
			t.Logf("%s: not known to this SDK: seq mode %q", name, seq.Mode)
			return Message{}, false
		}
		m.SeqMode, m.Seq = mode, seq.Value
	}
	return m, true
}
