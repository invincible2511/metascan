package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/diff"
)

type diffConfig struct {
	oldPath, newPath string
	json             bool
	failOn           string
}

func parseDiff(args []string, stderr io.Writer) (diffConfig, error) {
	var cfg diffConfig
	fs := flag.NewFlagSet("diff", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), "Usage: metascan diff [flags] OLD.json NEW.json\n\n"+
			"Exit status is 0 when no change matches --fail-on, 1 when one does, 2 on error.\n\nFlags:\n")
		fs.PrintDefaults()
	}
	fs.BoolVar(&cfg.json, "json", false, "print the report as JSON")
	fs.StringVar(&cfg.failOn, "fail-on", "breaking", "exit 1 on: breaking, any or none")

	positional, err := parseArgs(fs, args)
	if err != nil {
		return cfg, err
	}
	if len(positional) != 2 {
		return cfg, fmt.Errorf("diff: want 2 snapshot files, got %d", len(positional))
	}
	cfg.oldPath, cfg.newPath = positional[0], positional[1]
	switch cfg.failOn {
	case "breaking", "any", "none":
	default:
		return cfg, fmt.Errorf("diff: --fail-on must be breaking, any or none, not %q", cfg.failOn)
	}
	return cfg, nil
}

func runDiff(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseDiff(args, stderr)
	if err != nil {
		return fail(stderr, err)
	}
	before, err := metascan.ReadFile(cfg.oldPath)
	if err != nil {
		return fail(stderr, err)
	}
	after, err := metascan.ReadFile(cfg.newPath)
	if err != nil {
		return fail(stderr, err)
	}
	if before.Source.Type != after.Source.Type {
		fmt.Fprintf(stderr, "metascan: warning: comparing %s snapshot with %s snapshot\n", before.Source.Type, after.Source.Type)
	}

	report := diff.Compare(before, after)
	if cfg.json {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		err = enc.Encode(struct {
			Breaking bool `json:"breaking"`
			diff.Report
		}{report.HasBreaking(), report})
	} else {
		err = report.WriteText(stdout)
	}
	if err != nil {
		return fail(stderr, err)
	}

	switch {
	case cfg.failOn == "breaking" && report.HasBreaking(),
		cfg.failOn == "any" && len(report.Changes) > 0:
		return exitChanges
	}
	return exitOK
}
