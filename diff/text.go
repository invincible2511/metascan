package diff

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// WriteText writes a human-readable report grouped by dataset.
func (r Report) WriteText(w io.Writer) error {
	bw := bufio.NewWriter(w)
	if len(r.Changes) == 0 {
		fmt.Fprintln(bw, "No schema changes.")
		return bw.Flush()
	}
	fmt.Fprintf(bw, "%s, %d breaking\n", plural(len(r.Changes), "change"), r.BreakingCount())
	current := ""
	for i, c := range r.Changes {
		if i == 0 || c.Dataset != current {
			current = c.Dataset
			fmt.Fprintf(bw, "\n%s\n", current)
		}
		fmt.Fprintf(bw, "  %s\n", c)
	}
	return bw.Flush()
}

// String renders the change on one line, without the dataset name.
func (c Change) String() string {
	var b strings.Builder
	switch c.Action {
	case Added:
		b.WriteString("+ ")
	case Removed:
		b.WriteString("- ")
	default:
		b.WriteString("~ ")
	}
	b.WriteString(strings.ReplaceAll(string(c.Object), "_", " "))
	if c.Name != "" {
		b.WriteString(" " + c.Name)
	}
	switch {
	case c.Action == Added && c.New != "":
		b.WriteString(": " + c.New)
	case c.Action == Removed && c.Old != "":
		b.WriteString(": " + c.Old)
	case c.Action == Modified:
		b.WriteString(":")
		if c.Attribute != "" {
			b.WriteString(" " + c.Attribute)
		}
		b.WriteString(" " + orNone(c.Old) + " -> " + orNone(c.New))
	}
	if c.Breaking {
		b.WriteString("  [breaking]")
	}
	return b.String()
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}
