package cmd

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/alirux/tandem-inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-inbox/apps/tandem-inbox-cli/internal/exitcode"
	"github.com/alirux/tandem-inbox/apps/tandem-inbox-cli/internal/output"
)

// dashboardRows is the most streams, and the most partitions, a --watch frame shows: a
// frame taller than the terminal cannot be redrawn in place. --output json has them all.
const dashboardRows = 20

func newMarksSummaryCmd() *cobra.Command {
	var consumer string
	var watchIt bool
	var interval time.Duration
	cmd := &cobra.Command{
		Use:   "summary",
		Short: "Show the state of a consumer name's marks",
		Long: "Shows the state of a consumer name's inbox at a glance: how many marks it has, how many " +
			"were written in the last minute, when the latest was written, the same per source and " +
			"stream, the highest offset applied on each partition, and the latest operation. With " +
			"--watch it becomes a live dashboard, redrawn every --interval until interrupted, with the " +
			"writes of the last minute as bars and how fast each partition's offset moves. The server " +
			"reads every mark of the consumer name for each summary, so the interval is 5s by default.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			params := &client.GetMarksSummaryParams{Consumer: consumer}
			if watchIt {
				if interval <= 0 {
					return exitcode.New(exitcode.UsageError, "--interval must be greater than zero")
				}
				return watchSummary(cmd, app, params, interval)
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
	cmd.Flags().BoolVar(&watchIt, "watch", false, "redraw the summary every --interval until interrupted")
	cmd.Flags().DurationVar(&interval, "interval", 5*time.Second, "how often --watch reads the summary")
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
					fmt.Sprint(p.HighestOffset)})
			}
		}
		_ = output.Table(w, []string{"SOURCE", "STREAM", "MARKS", "LAST_MINUTE", "LAST_WRITE"}, streamRows)
		if len(partitionRows) > 0 {
			w.WriteString("\n")
			_ = output.Table(w, []string{"STREAM", "PARTITION", "HIGHEST_OFFSET"}, partitionRows)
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
func watchSummary(cmd *cobra.Command, app *App, params *client.GetMarksSummaryParams, interval time.Duration) error {
	var previous *client.MarksSummary
	return watch(cmd, app, interval, "summary", func(ctx context.Context) ([]byte, error) {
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
// frame, measured on the store's clock. A stream at zero and offsets that stop moving are
// what a stopped or stuck consumer looks like.
func writeSummaryDashboard(w *strings.Builder, app *App, s client.MarksSummary, previous *client.MarksSummary) {
	last := "never"
	if s.LastWriteAt != nil {
		last = age(*s.LastWriteAt, s.ReadAt)
	}
	fmt.Fprintf(w, "consumer %s: %d marks, %d written in the last minute, last write %s\n",
		output.Printable(s.Consumer), s.Marks, s.WrittenLastMinute, last)
	if s.LatestOperation != nil {
		fmt.Fprintf(w, "latest operation: %s\n", operationLine(app, *s.LatestOperation, s.ReadAt))
	}
	if len(s.Streams) == 0 {
		w.WriteString("\nNo mark yet.\n")
		return
	}

	var scale int64
	labels := make([]string, len(s.Streams))
	labelWidth, valueWidth := 0, 0
	for i, st := range s.Streams {
		scale = max(scale, st.WrittenLastMinute)
		labels[i] = output.Printable(st.Source + " " + st.Stream)
		labelWidth = max(labelWidth, len(labels[i]))
		valueWidth = max(valueWidth, len(fmt.Sprint(st.WrittenLastMinute)))
	}
	w.WriteString("\nWRITTEN IN THE LAST MINUTE\n")
	for i, st := range s.Streams {
		if i == dashboardRows {
			fmt.Fprintf(w, "and %d more streams\n", len(s.Streams)-i)
			break
		}
		fmt.Fprintf(w, "%-*s  %s  %*d\n", labelWidth, labels[i],
			output.ColorBar(st.WrittenLastMinute, scale, barWidth, output.Green, app.IO.Color),
			valueWidth, st.WrittenLastMinute)
	}

	rows := partitionRows(app, s, previous)
	if len(rows) == 0 {
		return
	}
	w.WriteString("\n")
	shown := rows
	if len(rows) > dashboardRows {
		shown = rows[:dashboardRows]
	}
	_ = output.Table(w, []string{"STREAM", "PARTITION", "HIGHEST_OFFSET", "OFFSETS/S"}, shown)
	if len(rows) > len(shown) {
		fmt.Fprintf(w, "and %d more partitions\n", len(rows)-len(shown))
	}
}

// barWidth is the cell width of every bar of the dashboard.
const barWidth = 30

// partitionRows lists each partition's highest offset and its rate since the previous
// frame: blank on the first frame, or when the partition is new.
func partitionRows(app *App, s client.MarksSummary, previous *client.MarksSummary) [][]string {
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
	var rows [][]string
	for _, st := range s.Streams {
		for _, p := range st.Partitions {
			rate := ""
			if old, ok := before[partitionKey(st, p)]; ok && elapsed > 0 {
				perSecond := float64(p.HighestOffset-old) / elapsed
				rate = fmt.Sprintf("%.1f", perSecond)
				if perSecond > 0 {
					rate = output.Colorize(rate, output.Green, app.IO.Color)
				}
			}
			rows = append(rows, []string{st.Stream, fmt.Sprint(p.Partition), fmt.Sprint(p.HighestOffset), rate})
		}
	}
	return rows
}

func partitionKey(st client.StreamMarks, p client.PartitionOffset) string {
	return fmt.Sprintf("%s\x00%s\x00%d", st.Source, st.Stream, p.Partition)
}
