// Command gendocs regenerates the command reference of the user guide,
// guide/cli-reference/, from the live cobra command tree, so the manual cannot drift from
// the flags and descriptions (docs/LLD-cli.md section 7). Not shipped; run with `make
// docs` from the module root. CI regenerates it and fails on a difference.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra/doc"

	"github.com/alirux/tandem-transactional-outbox-kafka/inbox/apps/tandem-inbox-cli/internal/cmd"
)

const outDir = "../../guide/cli-reference"

func main() {
	root := cmd.NewRootCmd()
	cmd.PrepareForDocGeneration(root)

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "gendocs:", err)
		os.Exit(1)
	}
	if err := doc.GenMarkdownTree(root, outDir); err != nil {
		fmt.Fprintln(os.Stderr, "gendocs:", err)
		os.Exit(1)
	}
	if err := colonSeparators(outDir); err != nil {
		fmt.Fprintln(os.Stderr, "gendocs:", err)
		os.Exit(1)
	}
}

// colonSeparators writes cobra's "link<TAB> - summary" lines as "link: summary": the guide
// uses no dash as punctuation.
func colonSeparators(dir string) error {
	pages, err := filepath.Glob(filepath.Join(dir, "*.md"))
	if err != nil {
		return err
	}
	for _, page := range pages {
		text, err := os.ReadFile(page)
		if err != nil {
			return err
		}
		fixed := strings.ReplaceAll(string(text), ")\t - ", "): ")
		if err := os.WriteFile(page, []byte(fixed), 0o644); err != nil {
			return err
		}
	}
	return nil
}
