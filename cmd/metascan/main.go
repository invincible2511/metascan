// Command metascan extracts schema metadata from PostgreSQL, MySQL and Kafka
// into a portable JSON snapshot, and compares snapshots to detect schema drift.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"
)

// Exit codes follow diff(1): 0 no relevant changes, 1 changes found, 2 trouble.
const (
	exitOK      = 0
	exitChanges = 1
	exitError   = 2
)

// version is set with -ldflags "-X main.version=..." by release builds.
var version = ""

const usage = `metascan extracts schema metadata to JSON and detects schema drift.

Usage:
  metascan extract --source postgres|mysql|kafka [flags]
  metascan diff [flags] OLD.json NEW.json
  metascan version

Run "metascan <command> -h" for the flags of a command.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitError
	}
	switch cmd, rest := args[0], args[1:]; cmd {
	case "extract":
		return runExtract(rest, stdout, stderr)
	case "diff":
		return runDiff(rest, stdout, stderr)
	case "version", "--version", "-version":
		fmt.Fprintln(stdout, "metascan", buildVersion())
		return exitOK
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usage)
		return exitOK
	default:
		fmt.Fprintf(stderr, "metascan: unknown command %q\n\n%s", cmd, usage)
		return exitError
	}
}

func buildVersion() string {
	if version != "" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
		return bi.Main.Version
	}
	return "(devel)"
}

// parseArgs parses flags that may appear before or after positional
// arguments, so "metascan diff a.json b.json --json" works. Arguments after
// "--" are always positional.
func parseArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, flagError{err}
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return positional, nil
		}
		consumed := len(args) - len(rest)
		if consumed > 0 && args[consumed-1] == "--" {
			return append(positional, rest...), nil
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
}

// flagError marks errors that the flag package has already printed.
type flagError struct{ err error }

func (e flagError) Error() string { return e.err.Error() }
func (e flagError) Unwrap() error { return e.err }

// fail reports err and returns the matching exit code. Help requests exit 0.
func fail(stderr io.Writer, err error) int {
	if errors.Is(err, flag.ErrHelp) {
		return exitOK
	}
	var fe flagError
	if !errors.As(err, &fe) {
		fmt.Fprintln(stderr, "metascan:", err)
	}
	return exitError
}
