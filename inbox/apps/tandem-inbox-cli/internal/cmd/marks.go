package cmd

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/exitcode"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/output"
)

// recentWrite is how recent a write to the selected marks must be for the CLI to warn that
// the consumer may still be running (docs/LLD-cli.md section 4).
const recentWrite = time.Minute

// selector holds the flags naming marks; the contract's field names in kebab case.
type selector struct {
	consumer, source, stream, aggregateID string
}

func (s *selector) bind(cmd *cobra.Command, aggregate bool) {
	f := cmd.Flags()
	f.StringVar(&s.consumer, "consumer", "", "the consumer name (by default the Kafka consumer group)")
	f.StringVar(&s.source, "source", "", "the producer's ce_source, as the consumer read it")
	f.StringVar(&s.stream, "stream", "", "the stream the consumer read (by default the topic)")
	f.StringVar(&s.aggregateID, "aggregate-id", "", "the aggregate's id, as the consumer read it")
	_ = cmd.MarkFlagRequired("consumer")
	_ = cmd.MarkFlagRequired("source")
	if aggregate {
		_ = cmd.MarkFlagRequired("stream")
		_ = cmd.MarkFlagRequired("aggregate-id")
	}
}

func (s *selector) describe() string {
	var b strings.Builder
	fmt.Fprintf(&b, "consumer %q, source %q", s.consumer, s.source)
	if s.stream != "" {
		fmt.Fprintf(&b, ", stream %q", s.stream)
	}
	if s.aggregateID != "" {
		fmt.Fprintf(&b, ", aggregate %q", s.aggregateID)
	}
	return output.Printable(b.String())
}

func newMarksCmd() *cobra.Command {
	marks := &cobra.Command{
		Use:   "marks",
		Short: "Read and act on the high-water marks of a consumer name",
		Long: "Read the mark of an aggregate or the state of a consumer name's marks, skip a poison " +
			"event, reset marks to reprocess events, " +
			"or delete every mark of a consumer name. Every write is recorded with its reason and " +
			"the operator the Admin API authenticated.",
	}
	marks.AddCommand(newMarksGetCmd(), newMarksSummaryCmd(), newMarksSkipCmd(), newMarksResetCmd(), newMarksDeleteCmd())
	return refuseUnknownSubcommands(marks)
}

func newMarksGetCmd() *cobra.Command {
	var sel selector
	var watch bool
	var every watchEvery
	cmd := &cobra.Command{
		Use:   "get",
		Short: "Show the mark of one aggregate",
		Long: "Shows the mark of one aggregate for one consumer name: the highest event id applied, the " +
			"last ids applied or skipped, the ids skipped above the mark when there are any, the broker position of the last applied record and the time of the " +
			"mark's last write. With --watch it is redrawn every --interval until interrupted: how a " +
			"reprocessing is followed, the mark climbing back from the reset point. When every reading " +
			"fails for --error-timeout (30s by default), the watch gives up with the last error.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			params := &client.GetMarkParams{Consumer: sel.consumer, Source: sel.source, Stream: sel.stream,
				AggregateId: sel.aggregateID}
			if watch {
				if err := every.validate(); err != nil {
					return err
				}
				return watchMark(cmd, app, params, every)
			}
			body, err := do(app.Client.GetMark(cmd.Context(), params))
			if err != nil {
				return err
			}
			return renderObject(app, body, markPairs)
		},
	}
	sel.bind(cmd, true)
	addWatchFlags(cmd, "mark", 2*time.Second, &watch, &every)
	return cmd
}

func newMarksSkipCmd() *cobra.Command {
	var sel selector
	var eventID int64
	var reason string
	cmd := &cobra.Command{
		Use:   "skip",
		Short: "Skip one event of an aggregate",
		Long: "Refuses --event-id from now on, so that the retrying consumer sees the event as an ordinary " +
			"duplicate and moves on. The mark stays where it is: the other events of the aggregate are " +
			"applied as before. The event's effect is never applied: to apply it later, reset the marks " +
			"from its id and move the offsets back. Runs while the consumer runs. " +
			"Asks for confirmation on a terminal; elsewhere it needs --yes.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			if err := confirm(app, fmt.Sprintf("Skip event %d of %s? Its effect will never be applied.",
				eventID, sel.describe())); err != nil {
				return err
			}
			body, err := do(app.Client.SkipEvent(cmd.Context(), client.SkipRequest{
				Consumer: sel.consumer, Source: sel.source, Stream: sel.stream, AggregateId: sel.aggregateID,
				EventId: eventID, Reason: reason,
			}))
			if err != nil {
				return err
			}
			return renderObject(app, body, markPairs)
		},
	}
	sel.bind(cmd, true)
	cmd.Flags().Int64Var(&eventID, "event-id", 0, "the ce_id of the event to skip")
	cmd.Flags().StringVar(&reason, "reason", "", "why, written in the audit trail")
	_ = cmd.MarkFlagRequired("event-id")
	_ = cmd.MarkFlagRequired("reason")
	return cmd
}

func newMarksResetCmd() *cobra.Command {
	var sel selector
	var fromID int64
	var reason string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Reset marks so that events are applied again",
		Long: "Lowers to --from-id minus one every selected mark above it, so that the events from " +
			"--from-id on are applied again once the offsets are moved back. Selects a source, " +
			"optionally narrowed to a stream, optionally to one aggregate of it. Undoes the skips from " +
			"--from-id on. Never raises a mark.\n\n" +
			"Every instance of the consumer must be stopped first. On a terminal the CLI sends the dry " +
			"run, shows how many marks would be changed and when they were last written, and asks; " +
			"elsewhere --yes states that the consumer is stopped. --dry-run only counts.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			if sel.aggregateID != "" && sel.stream == "" {
				return exitcode.New(exitcode.UsageError, "--aggregate-id needs --stream")
			}
			request := client.ResetRequest{Consumer: sel.consumer, Source: sel.source, FromId: fromID, Reason: reason}
			if sel.stream != "" {
				request.Stream = &sel.stream
			}
			if sel.aggregateID != "" {
				request.AggregateId = &sel.aggregateID
			}
			preview := func(dry bool) ([]byte, error) {
				request.DryRun = &dry
				ack := !dry
				request.AcknowledgeConsumerStopped = &ack
				return do(app.Client.ResetMarks(cmd.Context(), request))
			}
			return writeOperation(cmd, app, dryRun, "changed", fmt.Sprintf("reset of %s from id %d",
				sel.describe(), fromID), preview)
		},
	}
	sel.bind(cmd, false)
	cmd.Flags().Int64Var(&fromID, "from-id", 0, "the first event id to apply again")
	cmd.Flags().StringVar(&reason, "reason", "", "why, written in the audit trail")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only count the marks the reset would change")
	_ = cmd.MarkFlagRequired("from-id")
	_ = cmd.MarkFlagRequired("reason")
	return cmd
}

func newMarksDeleteCmd() *cobra.Command {
	var consumer, reason string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Delete every mark of a consumer name",
		Long: "Removes every mark of a consumer name, for the cleanup after a rebuild under a new name. " +
			"A consumer that reads again under this name applies every event it receives as new.\n\n" +
			"Every instance of the consumer must be stopped first. On a terminal the CLI sends the dry " +
			"run, shows how many marks would be removed and when they were last written, and asks; " +
			"elsewhere --yes states that the consumer is stopped. --dry-run only counts.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			request := client.DeleteRequest{Consumer: consumer, Reason: reason}
			preview := func(dry bool) ([]byte, error) {
				request.DryRun = &dry
				ack := !dry
				request.AcknowledgeConsumerStopped = &ack
				return do(app.Client.DeleteMarks(cmd.Context(), request))
			}
			return writeOperation(cmd, app, dryRun, "removed", fmt.Sprintf("delete of every mark of consumer %q",
				output.Printable(consumer)), preview)
		},
	}
	cmd.Flags().StringVar(&consumer, "consumer", "", "the consumer name")
	cmd.Flags().StringVar(&reason, "reason", "", "why, written in the audit trail")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only count the marks the delete would remove")
	_ = cmd.MarkFlagRequired("consumer")
	_ = cmd.MarkFlagRequired("reason")
	return cmd
}

// writeOperation runs a reset or a delete (docs/LLD-cli.md section 4): a dry run as asked;
// with --yes the write at once, --yes being the acknowledgement of the stopped consumer; on
// a terminal the dry run first, then the question with its count and the age of the latest
// write; elsewhere a refusal before any request.
func writeOperation(cmd *cobra.Command, app *App, dryRun bool, verb, what string,
	send func(dry bool) ([]byte, error)) error {
	if dryRun {
		body, err := send(true)
		if err != nil {
			return err
		}
		return renderObject(app, body, resultPairs)
	}
	if !app.Yes {
		if !app.IO.CanPrompt() {
			return exitcode.New(exitcode.ConfirmationRequired,
				"refusing the %s without --yes: not attached to a terminal; --yes states that every "+
					"instance of the consumer is stopped", what)
		}
		body, err := send(true)
		if err != nil {
			return err
		}
		result, err := decode[client.MarksResult](body)
		if err != nil {
			return err
		}
		_, _ = fmt.Fprintf(app.IO.Err, "%s: %d marks would be %s; %s.\n", capitalize(what), result.Marks, verb,
			lastWriteNote(app, result.LastWriteAt, time.Now()))
		if err := promptYesNo(app, "Every instance of the consumer is stopped. Proceed?",
			"refusing: confirmation needed"); err != nil {
			return err
		}
	}
	body, err := send(false)
	if err != nil {
		return err
	}
	return renderObject(app, body, resultPairs)
}

// lastWriteNote says when the selected marks were last written, in red with a warning when
// it is recent enough that the consumer may still be running.
func lastWriteNote(app *App, lastWrite *time.Time, now time.Time) string {
	if lastWrite == nil {
		return "no mark is selected"
	}
	note := "last written " + age(*lastWrite, now)
	if now.Sub(*lastWrite) < recentWrite {
		return output.Colorize(note+": the consumer may still be running", output.Red, app.IO.Color)
	}
	return note
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// age renders a time as RFC 3339 in UTC with how long ago it was.
func age(t, now time.Time) string {
	return fmt.Sprintf("%s (%s)", t.UTC().Format(time.RFC3339), ago(t, now))
}

// ago is how long before now t was, to the second: "4m12s ago".
func ago(t, now time.Time) string {
	d := now.Sub(t).Round(time.Second)
	if d < 0 {
		d = 0
	}
	return d.String() + " ago"
}

func markPairs(_ *App, m client.MarkView) [][2]string {
	pairs := [][2]string{
		{"consumer", m.Consumer},
		{"source", m.Source},
		{"stream", m.Stream},
		{"aggregateId", m.AggregateId},
		{"mark", fmt.Sprint(m.Mark)},
		{"recentIds", joinIDs(m.RecentIds)},
	}
	if m.SkippedIds != nil && len(*m.SkippedIds) > 0 {
		pairs = append(pairs, [2]string{"skippedIds", joinIDs(*m.SkippedIds)})
	}
	if m.Position != nil {
		pairs = append(pairs, [2]string{"position", fmt.Sprintf("partition %d, offset %d", m.Position.Partition,
			m.Position.Offset)})
	}
	return append(pairs, [2]string{"updatedAt", age(m.UpdatedAt, time.Now())})
}

func joinIDs(ids []int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = fmt.Sprint(id)
	}
	return strings.Join(parts, ", ")
}

func resultPairs(app *App, r client.MarksResult) [][2]string {
	return [][2]string{
		{"dryRun", fmt.Sprint(r.DryRun)},
		{"marks", fmt.Sprint(r.Marks)},
		{"lastWriteAt", lastWriteNote(app, r.LastWriteAt, time.Now())},
	}
}
