package contract

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestAnAggregateHasTheBucketEveryOtherWriterGivesIt(t *testing.T) {
	var file struct {
		MaxBucketCount int `json:"max_bucket_count"`
		Cases          []struct {
			Name        string
			AggregateID string `json:"aggregate_id"`
			BucketCount int    `json:"bucket_count"`
			Hash        string
			Bucket      int
		}
	}
	readVectors(t, "bucket.json", &file)

	if MaxBucketCount != file.MaxBucketCount {
		t.Errorf("largest bucket count is %d, want %d", MaxBucketCount, file.MaxBucketCount)
	}
	for _, c := range file.Cases {
		if got := fmt.Sprintf("%016x", hashOf(c.AggregateID)); got != c.Hash {
			t.Errorf("bucket.json %s: hash %s, want %s", c.Name, got, c.Hash)
		}
		if got := bucketOf(c.AggregateID, c.BucketCount); got != c.Bucket {
			t.Errorf("bucket.json %s: bucket %d, want %d", c.Name, got, c.Bucket)
		}
	}
	logCount(t, "bucket.json", len(file.Cases), nil)
}

func TestLocksAreTakenOnceEachInTheOrderOfEveryOtherWriter(t *testing.T) {
	var file struct {
		Cases []struct {
			Name     string
			Messages []struct {
				AggregateID string `json:"aggregate_id"`
				LockedWrite bool   `json:"locked_write"`
			}
			LockOrder []string `json:"lock_order"`
		}
	}
	readVectors(t, "lock-order.json", &file)

	for _, c := range file.Cases {
		var messages []Message
		for _, m := range c.Messages {
			messages = append(messages, Message{AggregateID: m.AggregateID, LockedWrite: m.LockedWrite})
		}
		got := []string{}
		for _, i := range lockOrder(messages) {
			got = append(got, messages[i].AggregateID)
		}
		if !slices.Equal(got, c.LockOrder) {
			t.Errorf("lock-order.json %s: %q, want %q", c.Name, got, c.LockOrder)
		}
	}
	logCount(t, "lock-order.json", len(file.Cases), nil)
}

func TestALockIsAttributedToTheFirstMessageThatAsksForIt(t *testing.T) {
	messages := []Message{
		{AggregateID: "b"}, {AggregateID: "b", LockedWrite: true}, {AggregateID: "a", LockedWrite: true},
		{AggregateID: "b", LockedWrite: true},
	}
	if got := lockOrder(messages); !slices.Equal(got, []int{2, 1}) {
		t.Errorf("messages %v, want [2 1]", got)
	}
}

func TestAMessageThatBreaksARuleIsRefusedForTheFieldAtFault(t *testing.T) {
	var file struct {
		Cases []struct {
			Name, Field string
			Message     json.RawMessage
		}
	}
	readVectors(t, "rejections.json", &file)

	ran, skipped := 0, []string(nil)
	for _, c := range file.Cases {
		m, ok := messageOf(t, c.Name, c.Message)
		if !ok {
			skipped = append(skipped, c.Name)
			continue
		}
		ran++
		if v := Validate(m); v == nil || v.Field != c.Field {
			t.Errorf("rejections.json %s: %+v, want field %s", c.Name, v, c.Field)
		}
	}
	logCount(t, "rejections.json", ran, skipped)
}

func TestTextThatIsNotUnicodeIsRefusedForTheFieldAtFault(t *testing.T) {
	var file struct {
		BaseMessage json.RawMessage `json:"base_message"`
		Cases       []struct {
			Name, Field string
			Bytes       *string
		}
	}
	readVectors(t, "not-unicode.json", &file)

	ran, onlyUTF16 := 0, 0
	for _, c := range file.Cases {
		// The utf16 cases are for languages whose strings hold code units.
		if c.Bytes == nil {
			onlyUTF16++
			continue
		}
		m, ok := messageOf(t, "base_message", file.BaseMessage)
		if !ok {
			t.Fatal("not-unicode.json: the base message cannot be sent")
		}
		if v := Validate(m); v != nil {
			t.Fatalf("not-unicode.json: the base message is refused: %+v", v)
		}
		raw, err := hex.DecodeString(*c.Bytes)
		if err != nil {
			t.Fatalf("not-unicode.json %s: %v", c.Name, err)
		}

		field, side := c.Field, ""
		switch value := string(raw); c.Field {
		case "aggregate_id":
			m.AggregateID = value
		case "aggregate_type":
			m.AggregateType = value
		case "type":
			m.Type = value
		case "content_type":
			m.ContentType = value
		case "payload":
			m.Payload = raw
		case "header_name":
			field, side = "headers", "names"
			m.Headers = map[string]string{value: "acme"}
		case "header_value":
			field, side = "headers", "values"
			m.Headers = map[string]string{"x-tenant": value}
		default:
			t.Fatalf("not-unicode.json %s: unknown field %s", c.Name, c.Field)
		}
		ran++
		if v := Validate(m); v == nil || v.Field != field || !strings.Contains(v.Reason, side) {
			t.Errorf("not-unicode.json %s: %+v, want field %s", c.Name, v, field)
		}
	}
	logCount(t, "not-unicode.json", ran, []string{fmt.Sprintf("%d utf16 cases, which a Go string cannot hold", onlyUTF16)})
}

func TestTheFieldsOfAMessageAreCheckedInAFixedOrder(t *testing.T) {
	broken := Message{
		AggregateID: " ", AggregateType: "\x80", Type: "\x00", ContentType: "\x80",
		Headers: map[string]string{"\x80": "\x80", HeaderDataSchema: " "},
	}
	repairs := []struct {
		field  string
		repair func()
	}{
		{"aggregate_id", func() { broken.AggregateID = "order-7" }},
		{"aggregate_type", func() { broken.AggregateType = "Order" }},
		{"type", func() { broken.Type = "" }},
		{"content_type", func() { broken.ContentType = "" }},
		{"seq", func() { broken.SeqMode = SeqNone }},
		{"payload", func() { broken.Payload = []byte("{}") }},
		{"headers", func() { delete(broken.Headers, "\x80") }},
		{"dataschema", func() { delete(broken.Headers, HeaderDataSchema) }},
	}
	for _, r := range repairs {
		if v := Validate(broken); v == nil || v.Field != r.field {
			t.Fatalf("%+v, want field %s", v, r.field)
		}
		r.repair()
	}
	if v := Validate(broken); v != nil {
		t.Errorf("refused once repaired: %+v", v)
	}
}

func TestHeadersAreStoredAsAnObjectAndLeftAsTheCallerGaveThem(t *testing.T) {
	theirs := map[string]string{HeaderContentType: "text/plain", "x-tenant": "a<b"}
	tests := []struct {
		name string
		m    Message
		want map[string]string
	}{
		{"none", Message{}, map[string]string{}},
		{"a content type alone", Message{ContentType: "text/xml"}, map[string]string{HeaderContentType: "text/xml"}},
		{"both", Message{ContentType: "text/xml", Headers: theirs},
			map[string]string{HeaderContentType: "text/xml", "x-tenant": "a<b"}},
	}
	for _, tt := range tests {
		var got map[string]string
		if err := json.Unmarshal([]byte(headersText(tt.m)), &got); err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		if got == nil || !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
	if theirs[HeaderContentType] != "text/plain" {
		t.Error("the caller's headers were changed")
	}
}

// PostgreSQL drops repeated notifications of a transaction, so a listener cannot tell this apart.
func TestTheWakeupNamesEachBucketOnce(t *testing.T) {
	messages := []Message{{AggregateID: "order-7"}, {AggregateID: "order-42"}, {AggregateID: "order-7"}}
	if got := arrayText(distinctBuckets(messages, 256)); got != "{59,212}" {
		t.Errorf("buckets %s, want {59,212}", got)
	}
}
