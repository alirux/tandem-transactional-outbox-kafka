package cmd

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/exitcode"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/output"
)

// watchMark reads the mark every interval and redraws it, with how far it moved since the
// watch started (docs/LLD-cli.md section 2.1).
func watchMark(cmd *cobra.Command, app *App, params *client.GetMarkParams, every watchEvery) error {
	var first *int64
	return watch(cmd, app, every, "mark", func(ctx context.Context) ([]byte, error) {
		return do(app.Client.GetMark(ctx, params))
	}, func(w *strings.Builder, body []byte) error {
		mark, err := decode[client.MarkView](body)
		if err != nil {
			return err
		}
		if first == nil {
			first = &mark.Mark
		}
		writeMarkFrame(w, app, mark, *first)
		return nil
	})
}

// watchEvery is how a watch runs: a reading every interval, until interrupted or until the
// readings have failed for errorTimeout without a break (0 never gives up).
type watchEvery struct {
	interval     time.Duration
	errorTimeout time.Duration
}

// defaultErrorTimeout is how long a watch keeps retrying a server that does not answer
// before it gives up: long enough for a restart, short enough not to print the same error
// for the rest of the day.
const defaultErrorTimeout = 30 * time.Second

// addWatchFlags registers --watch, --interval and --error-timeout on a command that has a
// live view; validate checks them once the flags are parsed.
func addWatchFlags(cmd *cobra.Command, what string, interval time.Duration, watchIt *bool, every *watchEvery) {
	cmd.Flags().BoolVar(watchIt, "watch", false, "redraw the "+what+" every --interval until interrupted")
	cmd.Flags().DurationVar(&every.interval, "interval", interval, "how often --watch reads the "+what)
	cmd.Flags().DurationVar(&every.errorTimeout, "error-timeout", defaultErrorTimeout,
		"how long --watch retries while every reading fails before it gives up; 0 retries until Ctrl+C")
}

func (e watchEvery) validate() error {
	if e.interval <= 0 {
		return exitcode.New(exitcode.UsageError, "--interval must be greater than zero")
	}
	if e.errorTimeout < 0 {
		return exitcode.New(exitcode.UsageError, "--error-timeout must not be negative")
	}
	return nil
}

// watch reads with fetch every interval until the context is cancelled (Ctrl+C, or a
// deadline a test set) and draws each answer with render, as tandem-cli's outbox dashboard
// (docs/LLD-cli.md section 2.1). With --output json each answer is written unchanged on a
// line of its own. A failed request is shown in place of that frame, with when the watch
// gives up, and the loop goes on; once the readings have failed for errorTimeout without a
// break, it returns the last error, with that error's exit code. A reading that succeeds
// starts the count again. Otherwise this returns nil (a clean stop) or an error for a
// problem that will not fix itself: an answer this build cannot read, or an output that
// cannot be written.
func watch(cmd *cobra.Command, app *App, every watchEvery, what string,
	fetch func(ctx context.Context) ([]byte, error), render func(w *strings.Builder, body []byte) error) error {
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
	defer stop()

	dash := &dashboardWriter{w: app.IO.Out, inPlace: app.Output == output.Human && app.IO.TTY}
	ticker := time.NewTicker(every.interval)
	defer ticker.Stop()
	var failingSince time.Time

	for {
		body, err := fetch(ctx)
		if err != nil && ctx.Err() != nil {
			return nil
		}
		if err == nil {
			failingSince = time.Time{}
		} else {
			now := time.Now()
			if failingSince.IsZero() {
				failingSince = now
			}
			if every.errorTimeout > 0 && now.Sub(failingSince) >= every.errorTimeout {
				return exitcode.Wrap(exitcode.CodeOf(err), err,
					"no answer for %s, the watch gives up (--error-timeout)", every.errorTimeout)
			}
		}
		retry := retryNote(every, failingSince)
		switch {
		// A failure in JSON mode goes to stderr, never stdout: stdout is a stream of JSON
		// lines, and the frame's text would corrupt it on the first hiccup.
		case err != nil && app.Output == output.JSON:
			_, _ = fmt.Fprintf(app.IO.Err, "Error: %v (%s)\n", err, retry)
		case err != nil:
			if derr := dash.Draw(watchFrame(what, every.interval, func(w *strings.Builder) {
				fmt.Fprintf(w, "%s\n\n%s.\n", wrapWords("Error: "+err.Error(), errorWidth), upperFirst(retry))
			})); derr != nil {
				return derr
			}
		case app.Output == output.JSON:
			if werr := writeErr(output.Raw(app.IO.Out, body)); werr != nil {
				return werr
			}
		default:
			var b strings.Builder
			if rerr := render(&b, body); rerr != nil {
				return rerr
			}
			if derr := dash.Draw(watchFrame(what, every.interval, func(w *strings.Builder) {
				w.WriteString(b.String())
			})); derr != nil {
				return derr
			}
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// retryNote says what a failing watch does next: retry, and give up at what time.
func retryNote(every watchEvery, failingSince time.Time) string {
	if every.errorTimeout == 0 {
		return fmt.Sprintf("retrying every %s until Ctrl+C", every.interval)
	}
	return fmt.Sprintf("retrying every %s, giving up at %s (--error-timeout)", every.interval,
		failingSince.Add(every.errorTimeout).Format("15:04:05"))
}

// errorWidth is the width an error is wrapped at in a frame: a frame is drawn with the
// terminal's line wrap off, so a longer line would be cut at the terminal's edge, and the
// cause of an error is at its end. 80 columns is what every terminal is assumed to have.
const errorWidth = 78

// wrapWords breaks s at spaces into lines of at most width characters; a word longer than
// width (a URL) stays whole on a line of its own.
func wrapWords(s string, width int) string {
	var b strings.Builder
	line := 0
	for i, word := range strings.Fields(s) {
		switch {
		case i == 0:
		case line+1+len(word) > width:
			b.WriteString("\n")
			line = 0
		default:
			b.WriteString(" ")
			line++
		}
		b.WriteString(word)
		line += len(word)
	}
	return b.String()
}

func upperFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// watchFrame builds one frame's text: a header with the time, then body.
func watchFrame(what string, interval time.Duration, body func(w *strings.Builder)) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Tandem Inbox %s: %s (every %s, Ctrl+C to stop)\n\n",
		what, time.Now().Format("2006-01-02 15:04:05"), interval)
	body(&b)
	return b.String()
}

// writeMarkFrame renders the mark and how far it moved since the watch started: the
// difference of the marks, not a count of events, since ids need not be contiguous.
func writeMarkFrame(w *strings.Builder, app *App, mark client.MarkView, first int64) {
	pairs := markPairs(app, mark)
	pairs = append(pairs, [2]string{"since the watch started", fmt.Sprintf("%+d", mark.Mark-first)})
	width := 0
	for _, p := range pairs {
		width = max(width, len(p[0])+1)
	}
	for _, p := range pairs {
		fmt.Fprintf(w, "%-*s %s\n", width, p[0]+":", output.Printable(p[1]))
	}
}

// wrapOff and wrapOn turn the terminal's automatic line wrap off and back on (DECAWM).
const (
	wrapOff = "\033[?7l"
	wrapOn  = "\033[?7h"
)

// cutMark ends every line of a frame drawn in place, and shows an ellipsis only when the
// line was cut at the terminal's edge. With the wrap off a line that is too long leaves its
// last character in the last column, so a cut list of ids would end with a number that is
// not one of them. It needs no terminal width, which the standard library does not give:
// write the ellipsis, step back one column, delete the character there. After a line that
// fits, the character deleted is the ellipsis itself; at the edge the cursor could not move
// past the ellipsis, so it is the one before, and the ellipsis stays. A line that fills the
// last column exactly is marked too.
const cutMark = "\u2026\b\033[P"

// dashboardWriter redraws successive frames in place on a real terminal: move the cursor
// up by exactly the previous frame's line count, then erase from there to the end of the
// screen, before printing the new one. Never a full-screen clear, which would also wipe what
// was on screen before --watch started. A frame is written with the terminal's line wrap
// off: a line wider than the terminal is cut at its edge instead of taking two lines, so
// the count of newlines is the count of lines the frame takes, and the next redraw lands
// on its first line; cutMark shows where. Off a terminal (inPlace false), frames follow one another.
type dashboardWriter struct {
	w       io.Writer
	inPlace bool
	lines   int
}

func (d *dashboardWriter) Draw(frame string) error {
	if d.inPlace && d.lines > 0 {
		if _, err := fmt.Fprintf(d.w, "\033[%dA\033[J", d.lines); err != nil {
			return exitcode.Wrap(exitcode.UnexpectedError, err, "writing output")
		}
	}
	if d.inPlace {
		frame = wrapOff + strings.ReplaceAll(frame, "\n", cutMark+"\n") + wrapOn
	}
	if _, err := io.WriteString(d.w, frame); err != nil {
		return exitcode.Wrap(exitcode.UnexpectedError, err, "writing output")
	}
	d.lines = strings.Count(frame, "\n")
	return nil
}
