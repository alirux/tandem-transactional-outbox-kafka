package cmd

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/client"
	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/output"
)

func newOperationsCmd() *cobra.Command {
	operations := &cobra.Command{
		Use:   "operations",
		Short: "Read the audit trail of the operations on the marks",
	}
	operations.AddCommand(newOperationsListCmd())
	return refuseUnknownSubcommands(operations)
}

func newOperationsListCmd() *cobra.Command {
	var consumer, cursor string
	var limit int32
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the operations made on the marks of a consumer name, newest first",
		Long: "Lists every skip, reset and delete made on the marks of a consumer name, through the Admin " +
			"API, the Java API or the Spring recoverer, newest first, with who made it and why. A page " +
			"that has a next one ends with the --cursor to read it; pages are never followed by themselves.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			app := appFrom(cmd)
			params := &client.ListOperationsParams{Consumer: consumer}
			if cmd.Flags().Changed("limit") {
				params.Limit = &limit
			}
			if cursor != "" {
				params.Cursor = &cursor
			}
			body, err := do(app.Client.ListOperations(cmd.Context(), params))
			if err != nil {
				return err
			}
			if app.Output == output.JSON {
				return writeErr(output.Raw(app.IO.Out, body))
			}
			page, err := decode[client.OperationPage](body)
			if err != nil {
				return err
			}
			header := []string{"ID", "KIND", "SELECTED", "EVENT", "MARK", "CHANGED", "OPERATOR", "PERFORMED", "REASON"}
			if err := writeErr(output.Table(app.IO.Out, header, rows(app, page.Items, operationRow))); err != nil {
				return err
			}
			return writeErr(output.CursorHint(app.IO.Out, page.NextCursor))
		},
	}
	cmd.Flags().StringVar(&consumer, "consumer", "", "the consumer name")
	cmd.Flags().Int32Var(&limit, "limit", 50, "the largest number of operations in the page, 1 to 500")
	cmd.Flags().StringVar(&cursor, "cursor", "", "the cursor a previous page ended with")
	_ = cmd.MarkFlagRequired("consumer")
	return cmd
}

func operationRow(app *App, o client.Operation) []string {
	selected := optional(o.Source, func(s string) string { return s })
	if o.Stream != nil {
		selected += " / " + *o.Stream
	}
	if o.AggregateId != nil {
		selected += " / " + *o.AggregateId
	}
	if selected == "" {
		selected = "every mark"
	}
	mark := optional(o.MarkAfter, func(v int64) string { return fmt.Sprint(v) })
	if o.MarkBefore != nil {
		mark = fmt.Sprintf("%d -> %s", *o.MarkBefore, mark)
	}
	return []string{
		fmt.Sprint(o.Id),
		kindCell(app, string(o.Kind)),
		selected,
		optional(o.EventId, func(v int64) string { return fmt.Sprint(v) }),
		mark,
		fmt.Sprint(o.MarksChanged),
		o.Operator,
		o.PerformedAt.UTC().Format("2006-01-02T15:04:05Z"),
		o.Reason,
	}
}

// kindCell colors the kind of an operation: a skip loses an effect (yellow), a reset or a
// delete rewrites many marks (red). A kind added later stays plain.
func kindCell(app *App, kind string) string {
	switch kind {
	case "SKIP":
		return output.Colorize(kind, output.Yellow, app.IO.Color)
	case "RESET", "DELETE":
		return output.Colorize(kind, output.Red, app.IO.Color)
	default:
		return kind
	}
}
