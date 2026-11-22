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

	"github.com/alirux/tandem-inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-inbox/apps/tandem-inbox-cli/internal/exitcode"
	"github.com/alirux/tandem-inbox/apps/tandem-inbox-cli/internal/output"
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

// watchEvery is how a watch runs: a reading every interval, for at most duration (0 until
// interrupted).
type watchEvery struct {
	interval time.Duration
	duration time.Duration
}

// defaultWatchDuration is how long a watch runs unless --duration says otherwise: a
// forgotten watch stops asking the server by itself.
const defaultWatchDuration = 10 * time.Minute

// addWatchFlags registers --watch, --interval and --duration on a command that has a live
// view; validate checks them once the flags are parsed.
func addWatchFlags(cmd *cobra.Command, what string, interval time.Duration, watchIt *bool, every *watchEvery) {
	cmd.Flags().BoolVar(watchIt, "watch", false, "redraw the "+what+" every --interval until --duration or Ctrl+C")
	cmd.Flags().DurationVar(&every.interval, "interval", interval, "how often --watch reads the "+what)
	cmd.Flags().DurationVar(&every.duration, "duration", defaultWatchDuration,
		"how long --watch runs before it stops by itself; 0 runs until Ctrl+C")
}

func (e watchEvery) validate() error {
	if e.interval <= 0 {
		return exitcode.New(exitcode.UsageError, "--interval must be greater than zero")
	}
	if e.duration < 0 {
		return exitcode.New(exitcode.UsageError, "--duration must not be negative")
	}
	return nil
}

// watch reads with fetch every interval until the context is cancelled (Ctrl+C, or a
// deadline a test set) or the watch's duration is over, and draws each answer with render,
// as tandem-cli's outbox dashboard (docs/LLD-cli.md section 2.1). With --output json each
// answer is written unchanged on a line of its own. A failed request is shown in place of
// that frame and the loop goes on, so this only returns nil (a clean stop) or an error for
// a problem that will not fix itself: an answer this build cannot read, or an output that
// cannot be written.
func watch(cmd *cobra.Command, app *App, every watchEvery, what string,
	fetch func(ctx context.Context) ([]byte, error), render func(w *strings.Builder, body []byte) error) error {
	parent, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
	defer stop()
	ctx := parent
	var until time.Time
	if every.duration > 0 {
		until = time.Now().Add(every.duration)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(parent, until)
		defer cancel()
	}
	// done ends the loop cleanly; when the duration is what ended it, it says so, on stderr
	// in json mode so that stdout stays a stream of answers.
	done := func() error {
		if parent.Err() != nil || until.IsZero() {
			return nil
		}
		to := app.IO.Out
		if app.Output == output.JSON {
			to = app.IO.Err
		}
		_, _ = fmt.Fprintf(to, "Stopped after %s: --duration sets how long a watch runs, 0 until Ctrl+C.\n", every.duration)
		return nil
	}

	dash := &dashboardWriter{w: app.IO.Out, inPlace: app.Output == output.Human && app.IO.TTY}
	ticker := time.NewTicker(every.interval)
	defer ticker.Stop()

	for {
		body, err := fetch(ctx)
		switch {
		case err != nil && ctx.Err() != nil:
			return done()
		// A failure in JSON mode goes to stderr, never stdout: stdout is a stream of JSON
		// lines, and the frame's text would corrupt it on the first hiccup.
		case err != nil && app.Output == output.JSON:
			_, _ = fmt.Fprintf(app.IO.Err, "Error: %v\n", err)
		case err != nil:
			if derr := dash.Draw(watchFrame(what, every.interval, until, func(w *strings.Builder) {
				fmt.Fprintf(w, "Error: %v\n", err)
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
			if derr := dash.Draw(watchFrame(what, every.interval, until, func(w *strings.Builder) {
				w.WriteString(b.String())
			})); derr != nil {
				return derr
			}
		}

		select {
		case <-ctx.Done():
			return done()
		case <-ticker.C:
		}
	}
}

// watchFrame builds one frame's text: a header with the time and, when the watch has a
// duration, when it stops by itself, then body.
func watchFrame(what string, interval time.Duration, until time.Time, body func(w *strings.Builder)) string {
	var b strings.Builder
	stops := ""
	if !until.IsZero() {
		stops = ", until " + until.Format("15:04:05")
	}
	fmt.Fprintf(&b, "Tandem Inbox %s: %s (every %s%s, Ctrl+C to stop)\n\n",
		what, time.Now().Format("2006-01-02 15:04:05"), interval, stops)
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

// dashboardWriter redraws successive frames in place on a real terminal: move the cursor
// up by exactly the previous frame's line count, then erase from there to the end of the
// screen, before printing the new one. Never a full-screen clear, which would also wipe what
// was on screen before --watch started. A frame is written with the terminal's line wrap
// off: a line wider than the terminal is cut at its edge instead of taking two lines, so
// the count of newlines is the count of lines the frame takes, and the next redraw lands
// on its first line. Off a terminal (inPlace false), frames follow one another.
// wrapOff and wrapOn turn the terminal's automatic line wrap off and back on (DECAWM).
const (
	wrapOff = "\033[?7l"
	wrapOn  = "\033[?7h"
)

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
		frame = wrapOff + frame + wrapOn
	}
	if _, err := io.WriteString(d.w, frame); err != nil {
		return exitcode.Wrap(exitcode.UnexpectedError, err, "writing output")
	}
	d.lines = strings.Count(frame, "\n")
	return nil
}
