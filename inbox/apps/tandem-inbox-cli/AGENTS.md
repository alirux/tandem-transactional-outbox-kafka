# AGENTS.md: tandem-inbox-cli

Read the root `AGENTS.md` first. Design: `docs/LLD-cli.md`; reference implementation: `../apps/tandem-cli`
and `../docs/LLD-cli.md`. This file is the record of the mistakes made on
this CLI and on tandem-cli, each with the rule that keeps it from coming back. Add an entry whenever the user
finds a defect the tests did not.

## Mistakes made, and the rule each left

1. **Green tests, broken screen.** The defects of the live views were found by the user running them in a
   real terminal against a real consumer, not by the unit tests, which compared strings.
   Rule: a change to anything drawn on a terminal (watch, dashboard, help, logo) is not done until it has
   run as a built binary in a real terminal against the live Spring example
   (`examples/tandem-inbox-sample-spring/run.sh --live`), in a narrow and a wide window, and through a
   resize. Say in the recap if this was not done.

2. **Wrapped lines broke the in-place redraw.** The redraw moves the cursor up by the count of newlines of
   the previous frame; a line wider than the terminal wraps onto two rows, the cursor stopped short and the
   old header stayed on screen at every frame.
   Rule: frames are written with line wrap off (DECAWM, `\033[?7l` ... `\033[?7h`), restored on every
   exit path, and a test draws a line longer than any terminal. Any cursor arithmetic assumes one newline is
   one row only when wrap is off.

3. **A watch that never gave up.** Copied from tandem-cli, `--watch` retried until Ctrl+C and printed
   `connection refused` forever once the server was gone. A first fix put a time limit on every watch, which
   was not what was wanted: the limit is on failures, not on a healthy watch.
   Rule: every loop against a server gives up after `--error-timeout` of failed readings in a row (`30s` by
   default, `0` never), says on each failing frame when, and ends with the last error and its exit code; a
   reading that succeeds starts the count again. Ask before turning a request into a limit of another kind.

4. **Unbounded rows in a live view.** A summary with many streams outgrew the screen and rows jumped.
   Rule: a live view caps its rows (the most active), keeps them in a stable order, and a row moves only when
   it enters or leaves the frame.

5. **Carried from tandem-cli's corrections**, each with a test here: an error during a watch in json mode
   went to stdout and broke decoding (errors follow the output mode, on stderr in json); control characters
   escaped in human output; JSON not HTML escaped; the proxy environment honoured; tests clear
   `TANDEM_INBOX_ADMIN_*`, `NO_COLOR`, `TERM` and the proxy variables so a developer's shell never changes
   a result; an interrupted animation leaves the terminal in its normal state.

6. **Alignment with tandem-cli taken as a reason.** Alignment is the default, not a constraint: when
   tandem-cli's behaviour is a flaw (3 above), fix it here, record it in `docs/decisions.md` (section LLD-cli) and
   note that tandem-cli could take the same change. A change to tandem-cli is a commit of its own.

7. **Completion tested where the shell does not call it.** A test proved that `completion bash` needs no
   `--base-url`, but on TAB the shell runs cobra's hidden `__complete` (or `__completeNoDesc`), which the
   connection check still blocked: tab completion failed with `missing base URL` until the URL was set.
   Found by tandem-cli (#58), which had the same gap.
   Rule: a command exempted from the connection check is tested through the command the user's shell
   actually runs, and a change to `needsApp` is checked with the built binary (`__complete` with no
   environment).

8. **A cut line that showed a false id.** With the wrap off, every character past the edge overwrites the last
   column, so a long list of ids ended with a number that was not in it (`99902` for `999001, ... 999012`).
   Rule: a line drawn in place ends with `cutMark`, which shows an ellipsis when the line is cut; tests on
   cut lines compare what the terminal shows (`screen` in `dashboard_writer_test.go`), not the bytes.

## Checklist of a change to a command

- Flag help, the command's `Long`, `docs/LLD-cli.md` and `guide/cli.md` change together; then `make docs`
  (rewrites `guide/cli-reference/`) and, after a contract change, `make generate`; CI fails on drift.
- `make lint` and `make test` (race detector); `go test -tags e2e ./e2e` when the change touches a request.
- Point 1 above for anything drawn on a terminal.
