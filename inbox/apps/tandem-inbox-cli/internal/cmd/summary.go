package cmd

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/output"
)

// dashboardRows is the most streams, and the most partitions, a --watch frame shows: a
// frame taller than the terminal cannot be redrawn in place. --output json has them all.
const dashboardRows = 20

func newMarksSummaryCmd() *cobra.Command {
	var consumer string
	var watchIt bool
	var every watchEvery
	cmd := &cobra.Command{
		Use:   "summary",
		Short: "Show the state of a consumer name's marks",
		Long: "Shows the state of a consumer name's inbox at a glance: how many marks it has, how many " +
			"were written in the last minute, when the latest was written, the same per source and " +
			"stream, the highest offset applied on each partition, and the latest operation. With " +
			"--watch it becomes a live dashboard, redrawn every --interval until interrupted, with the " +
			"writes of the last minute as bars and how fast each partition's offset moves. The server " +
			"reads every mark of the consumer name for each summary, so the interval is 5s by default. " +
			"When every reading fails for --error-timeout (30s by default), the watch gives up with the last error.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			params := &client.GetMarksSummaryParams{Consumer: consumer}
			if watchIt {
				if err := every.validate(); err != nil {
					return err
				}
				return watchSummary(cmd, app, params, every)
			}
			body, err := do(app.Client.GetMarksSummary(cmd.Context(), params))
			if err != nil {
				return err
			}
			if app.Output == output.JSON {
				return writeErr(output.Raw(app.IO.Out, body))
			}
			s, err := decode[client.MarksSummary](body)
			if err != nil {
				return err
			}
			var b strings.Builder
			writeSummary(&b, app, s)
			_, err = app.IO.Out.Write([]byte(b.String()))
			return writeErr(err)
		},
	}
	cmd.Flags().StringVar(&consumer, "consumer", "", "the consumer name (by default the Kafka consumer group)")
	_ = cmd.MarkFlagRequired("consumer")
	addWatchFlags(cmd, "summary", 5*time.Second, &watchIt, &every)
	return cmd
}

// writeSummary renders one summary: its totals as key: value lines, the streams as a table,
// the partitions as a table. Ages are measured from readAt, the store's clock, so a skew of
// the local clock does not show.
func writeSummary(w *strings.Builder, app *App, s client.MarksSummary) {
	pairs := summaryPairs(app, s)
	_ = output.KeyValue(w, pairs)
	if len(s.Streams) > 0 {
		w.WriteString("\n")
		streamRows := make([][]string, 0, len(s.Streams))
		var partitionRows [][]string
		for _, st := range s.Streams {
			streamRows = append(streamRows, []string{st.Source, st.Stream, fmt.Sprint(st.Marks),
				fmt.Sprint(st.WrittenLastMinute), age(st.LastWriteAt, s.ReadAt)})
			for _, p := range st.Partitions {
				partitionRows = append(partitionRows, []string{st.Stream, fmt.Sprint(p.Partition),
					fmt.Sprint(p.HighestOffset), age(p.LastWriteAt, s.ReadAt)})
			}
		}
		_ = output.Table(w, []string{"SOURCE", "STREAM", "MARKS", "LAST_MINUTE", "LAST_WRITE"}, streamRows)
		if len(partitionRows) > 0 {
			w.WriteString("\n")
			_ = output.Table(w, []string{"STREAM", "PARTITION", "HIGHEST_OFFSET", "LAST_APPLIED"}, partitionRows)
		}
	}
	if s.StreamsTruncated {
		fmt.Fprintf(w, "\nOnly the first %d sources and streams are listed.\n", len(s.Streams))
	}
}

func summaryPairs(app *App, s client.MarksSummary) [][2]string {
	pairs := [][2]string{
		{"consumer", s.Consumer},
		{"marks", fmt.Sprint(s.Marks)},
		{"writtenLastMinute", fmt.Sprint(s.WrittenLastMinute)},
		{"lastWriteAt", optional(s.LastWriteAt, func(t time.Time) string { return age(t, s.ReadAt) })},
	}
	if s.LatestOperation != nil {
		pairs = append(pairs, [2]string{"latestOperation", operationLine(app, *s.LatestOperation, s.ReadAt)})
	}
	return pairs
}

// operationLine renders an operation on one line: its id, kind, operator, age and reason.
func operationLine(app *App, o client.Operation, now time.Time) string {
	return fmt.Sprintf("#%d %s by %s, %s: %s", o.Id, kindCell(app, string(o.Kind)), output.Printable(o.Operator),
		age(o.PerformedAt, now), output.Printable(o.Reason))
}

// watchSummary is the live dashboard of a consumer name (docs/LLD-cli.md section 2.2).
func watchSummary(cmd *cobra.Command, app *App, params *client.GetMarksSummaryParams, every watchEvery) error {
	var previous *client.MarksSummary
	return watch(cmd, app, every, "summary", func(ctx context.Context) ([]byte, error) {
		return do(app.Client.GetMarksSummary(ctx, params))
	}, func(w *strings.Builder, body []byte) error {
		s, err := decode[client.MarksSummary](body)
		if err != nil {
			return err
		}
		writeSummaryDashboard(w, app, s, previous)
		previous = &s
		return nil
	})
}

// writeSummaryDashboard renders a frame: the totals on one line, a bar per stream of the
// marks written in the last minute (the consumer's activity, on the scale of the busiest
// stream), then each partition's highest offset with how fast it moved since the previous
// frame (APPLIED/S) and how long ago a record was last applied there (LAST_APPLIED), both on
// the store's clock. A partition held behind while the rest of its stream moves, in yellow,
// is what a record its consumer cannot apply looks like (docs/LLD-cli.md section 2.2).
func writeSummaryDashboard(w *strings.Builder, app *App, s client.MarksSummary, previous *client.MarksSummary) {
	last := "never"
	if s.LastWriteAt != nil {
		last = age(*s.LastWriteAt, s.ReadAt)
	}
	// The name is quoted, as in the confirmations of reset and delete: a value, not a word of the
	// sentence. %q also escapes what Printable would.
	fmt.Fprintf(w, "Consumer %q: %d marks, %d written in the last minute, last write %s\n",
		s.Consumer, s.Marks, s.WrittenLastMinute, last)
	if s.LatestOperation != nil {
		fmt.Fprintf(w, "Latest operation: %s\n", operationLine(app, *s.LatestOperation, s.ReadAt))
	}
	if len(s.Streams) == 0 {
		w.WriteString("\nNo mark yet.\n")
		return
	}

	streams := mostActive(s.Streams, func(st client.StreamMarks) float64 { return float64(st.WrittenLastMinute) })
	var scale int64
	labels := make([]string, len(streams))
	labelWidth, valueWidth := 0, 0
	for i, st := range streams {
		scale = max(scale, st.WrittenLastMinute)
		labels[i] = output.Printable(st.Source + " " + st.Stream)
		labelWidth = max(labelWidth, len(labels[i]))
		valueWidth = max(valueWidth, len(fmt.Sprint(st.WrittenLastMinute)))
	}
	w.WriteString("\nWRITTEN IN THE LAST MINUTE\n")
	for i, st := range streams {
		fmt.Fprintf(w, "%-*s  %s  %*d\n", labelWidth, labels[i],
			output.ColorBar(st.WrittenLastMinute, scale, barWidth, output.Green, app.IO.Color),
			valueWidth, st.WrittenLastMinute)
	}
	if more := len(s.Streams) - len(streams); more > 0 {
		fmt.Fprintf(w, "and %d quieter streams\n", more)
	}

	all := partitionRates(s, previous)
	if len(all) == 0 {
		return
	}
	// A held partition is the row to see: it comes first among those a frame keeps.
	partitions := mostActive(all, func(p partitionRate) float64 {
		if p.held {
			return math.Inf(1)
		}
		return p.rate
	})
	rows := make([][]string, len(partitions))
	for i, p := range partitions {
		rows[i] = p.row(app)
	}
	w.WriteString("\n")
	_ = output.Table(w, []string{"STREAM", "PARTITION", "HIGHEST_OFFSET", "APPLIED/S", "LAST_APPLIED"}, rows)
	if more := len(all) - len(partitions); more > 0 {
		fmt.Fprintf(w, "and %d slower partitions\n", more)
	}
	if note := heldNote(all); note != "" {
		fmt.Fprintf(w, "\n%s\n", output.Colorize(wrapWords(note, errorWidth), output.Yellow, app.IO.Color))
	}
	if hint := resetHint(s, all); hint != "" {
		fmt.Fprintf(w, "\n%s\n", wrapWords(hint, errorWidth))
	}
}

// heldNote says in words what a yellow LAST_APPLIED means, naming the held partitions:
// the colour alone is a warning without a reason. Empty when none is held.
func heldNote(partitions []partitionRate) string {
	var held []string
	for _, p := range partitions {
		if p.held {
			held = append(held, fmt.Sprintf("%s %d", output.Printable(p.stream), p.partition))
		}
	}
	switch len(held) {
	case 0:
		return ""
	case 1:
		return fmt.Sprintf("Held: partition %s has applied nothing for over a minute while the rest of its "+
			"stream moves on. A record there likely fails at every attempt and is retried in place: the "+
			"consumer's WARN log \"attempt failed\" names it, and marks skip passes over it.", held[0])
	default:
		return fmt.Sprintf("Held: partitions %s have applied nothing for over a minute while the rest of "+
			"their streams moves on. A record on each likely fails at every attempt and is retried in place: "+
			"the consumer's WARN log \"attempt failed\" names them, and marks skip passes over them.",
			strings.Join(held, ", "))
	}
}

// resetHintWindow is how long after a reset the dashboard explains a still APPLIED/S.
const resetHintWindow = time.Hour

// resetHint explains a partition whose APPLIED/S is 0.0 soon after a reset: the consumer
// may be reading again events it already applied, which are duplicates and write nothing,
// so the marks cannot show it working. A guess from the latest operation, not a reading:
// the marks keep no trace of a duplicate, and offsets moved without a reset go unseen
// (docs/LLD-cli.md section 2.2). Empty when it does not apply.
func resetHint(s client.MarksSummary, partitions []partitionRate) string {
	op := s.LatestOperation
	if op == nil || op.Kind != client.RESET || op.MarksChanged == 0 || s.ReadAt.Sub(op.PerformedAt) > resetHintWindow {
		return ""
	}
	for _, p := range partitions {
		if p.known && p.rate == 0 {
			return fmt.Sprintf("A reset %s changed marks. While the consumer reads those events again, "+
				"the ones it had already applied are duplicates, which write nothing: APPLIED/S stays at 0.0 "+
				"until it reaches events it applies. The group's lag in Kafka shows whether it is reading.",
				ago(op.PerformedAt, s.ReadAt))
		}
	}
	return ""
}

// mostActive keeps the dashboardRows items with the highest activity, in their own order:
// which rows a frame shows follows the traffic, where each row sits does not, so a row
// moves only when it enters or leaves the frame (docs/LLD-cli.md section 2.2). Ties keep
// the earlier items.
func mostActive[T any](items []T, activity func(T) float64) []T {
	if len(items) <= dashboardRows {
		return items
	}
	order := make([]int, len(items))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return activity(items[order[a]]) > activity(items[order[b]]) })
	keep := order[:dashboardRows]
	sort.Ints(keep)
	out := make([]T, len(keep))
	for i, k := range keep {
		out[i] = items[k]
	}
	return out
}

// barWidth is the cell width of every bar of the dashboard.
const barWidth = 30

// partitionRate is one partition's row of a frame; known is false on the first frame, or
// when the partition is new, and its rate is then blank. held is true when nothing was
// applied on the partition for longer than the recent window while its stream had writes
// in it: the other partitions move, this one waits.
type partitionRate struct {
	stream    string
	partition int32
	offset    int64
	rate      float64
	known     bool
	last      string
	held      bool
}

// recentWindow is the server's "last minute" (writtenLastMinute).
const recentWindow = time.Minute

func (p partitionRate) row(app *App) []string {
	rate := ""
	if p.known {
		rate = fmt.Sprintf("%.1f", p.rate)
		if p.rate > 0 {
			rate = output.Colorize(rate, output.Green, app.IO.Color)
		}
	}
	last := p.last
	if p.held {
		last = output.Colorize(last, output.Yellow, app.IO.Color)
	}
	return []string{p.stream, fmt.Sprint(p.partition), fmt.Sprint(p.offset), rate, last}
}

// partitionRates lists each partition's highest offset and how fast it moved since the
// previous frame, in the order of the streams then the partitions.
func partitionRates(s client.MarksSummary, previous *client.MarksSummary) []partitionRate {
	before := map[string]int64{}
	var elapsed float64
	if previous != nil {
		elapsed = s.ReadAt.Sub(previous.ReadAt).Seconds()
		for _, st := range previous.Streams {
			for _, p := range st.Partitions {
				before[partitionKey(st, p)] = p.HighestOffset
			}
		}
	}
	var rates []partitionRate
	for _, st := range s.Streams {
		for _, p := range st.Partitions {
			r := partitionRate{stream: st.Stream, partition: p.Partition, offset: p.HighestOffset,
				last: ago(p.LastWriteAt, s.ReadAt),
				held: st.WrittenLastMinute > 0 && s.ReadAt.Sub(p.LastWriteAt) > recentWindow}
			if old, ok := before[partitionKey(st, p)]; ok && elapsed > 0 {
				r.rate, r.known = float64(p.HighestOffset-old)/elapsed, true
			}
			rates = append(rates, r)
		}
	}
	return rates
}

func partitionKey(st client.StreamMarks, p client.PartitionOffset) string {
	return fmt.Sprintf("%s\x00%s\x00%d", st.Source, st.Stream, p.Partition)
}
