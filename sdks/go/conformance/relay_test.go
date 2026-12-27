package conformance

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"tandem.codingful.com/sdks/go/tandem"
)

// TestTheRelayPublishesTheEventOfEveryOtherWriter needs the services of the e2e profile of compose.yaml, on
// an outbox and a broker that hold nothing yet.
func TestTheRelayPublishesTheEventOfEveryOtherWriter(t *testing.T) {
	broker := requiredURL(t, "TANDEM_TEST_KAFKA_BROKER")
	d := open(t, "pgx", requiredURL(t, "TANDEM_TEST_POSTGRES_URL"))

	type event struct {
		Topic, Key string
		Headers    map[string]string
		Body       string
	}
	type destination struct{ topic, key string }
	type expectation struct {
		name      string
		published event
		callerID  string // the ce_id header of the message, which the event must not carry
	}
	var file struct {
		Cases []struct {
			Name      string
			Message   json.RawMessage
			Published event
		}
	}
	readVectors(t, "envelope.json", &file)

	outbox, err := tandem.NewWriter(t.Context(), d.DB)
	if err != nil {
		t.Fatal(err)
	}
	// The relay keeps the order of a key within its topic, and nothing else is assumed.
	expected := map[destination][]expectation{}
	topics := map[string]bool{}
	ran, skipped := 0, []string(nil)
	for _, c := range file.Cases {
		m, ok := messageOf(t, c.Name, c.Message)
		if !ok {
			skipped = append(skipped, c.Name)
			continue
		}
		ran++
		tx := d.begin()
		if err := outbox.Insert(t.Context(), tx, m); err != nil {
			t.Fatalf("envelope.json %s: %v", c.Name, err)
		}
		d.commit(tx)
		to := destination{c.Published.Topic, c.Published.Key}
		expected[to] = append(expected[to], expectation{c.Name, c.Published, m.Headers["ce_id"]})
		topics[c.Published.Topic] = true
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics(slices.Collect(maps.Keys(topics))...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	ids := map[string]string{}
	check := func(r *kgo.Record) {
		to := destination{r.Topic, string(r.Key)}
		if len(expected[to]) == 0 {
			t.Errorf("no case expects an event on %s for %s: %s", r.Topic, r.Key, r.Value)
			return
		}
		want := expected[to][0]
		expected[to] = expected[to][1:]

		headers := map[string]string{}
		for _, h := range r.Headers {
			if _, repeated := headers[h.Key]; repeated {
				t.Errorf("envelope.json %s: header %q is published twice", want.name, h.Key)
			}
			headers[h.Key] = string(h.Value)
		}
		id := headers["ce_id"]
		switch other, repeated := ids[id]; {
		case id == "":
			t.Errorf("envelope.json %s: the event has no id", want.name)
		case repeated:
			t.Errorf("envelope.json %s: the event has the id %s, already that of %s", want.name, id, other)
		case id == want.callerID:
			t.Errorf("envelope.json %s: the event has the id of the caller's header, %s", want.name, id)
		}
		ids[id] = want.name
		if headers["ce_time"] == "" {
			t.Errorf("envelope.json %s: the event has no time", want.name)
		}
		delete(headers, "ce_id")
		delete(headers, "ce_time")
		if !maps.Equal(headers, want.published.Headers) {
			t.Errorf("envelope.json %s: headers\n%s\nwant\n%s", want.name, asJSON(headers), asJSON(want.published.Headers))
		}
		if !sameJSON(t, string(r.Value), want.published.Body) {
			t.Errorf("envelope.json %s: body %s, want %s", want.name, r.Value, want.published.Body)
		}
	}

	received := 0
	poll := func(wait time.Duration) int {
		ctx, cancel := context.WithTimeout(t.Context(), wait)
		defer cancel()
		records := consumer.PollFetches(ctx).Records()
		for _, r := range records {
			check(r)
		}
		return len(records)
	}
	for deadline := time.Now().Add(time.Minute); received < ran && time.Now().Before(deadline); {
		received += poll(time.Second)
	}
	for to, missing := range expected {
		for _, e := range missing {
			t.Errorf("envelope.json %s: nothing published on %s for %s", e.name, to.topic, to.key)
		}
	}
	// Once every row is delivered an event too many is on its topic already, and this poll finds it.
	d.eventually("the relay marks every row as delivered", func() bool {
		return len(d.texts(d, "SELECT id::text FROM tandem_outbox WHERE status <> 2")) == 0
	})
	poll(2 * time.Second)
	logCount(t, "envelope.json", ran, skipped)
}
