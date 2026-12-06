package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/kafka"
	"github.com/invincible2511/metascan/mysql"
	"github.com/invincible2511/metascan/postgres"
)

// dsnEnv lets CI pass credentials without putting them on the command line.
const dsnEnv = "METASCAN_DSN"

type extractConfig struct {
	source          string
	dsn             string
	schemas         []string
	brokers         []string
	tls             bool
	includeInternal bool
	allConfigs      bool
	output          string
	noTimestamp     bool
	timeout         time.Duration
}

// listFlag accepts comma-separated values and may be repeated.
type listFlag []string

func (l *listFlag) String() string { return strings.Join(*l, ",") }

func (l *listFlag) Set(v string) error {
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			*l = append(*l, s)
		}
	}
	return nil
}

func parseExtract(args []string, stderr io.Writer, getenv func(string) string) (extractConfig, error) {
	var cfg extractConfig
	fs := flag.NewFlagSet("extract", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), "Usage: metascan extract --source postgres|mysql|kafka [flags]\n\nFlags:\n")
		fs.PrintDefaults()
	}
	fs.StringVar(&cfg.source, "source", "", "source type: postgres, mysql or kafka (required)")
	fs.StringVar(&cfg.dsn, "dsn", "", "connection string for postgres or mysql (default $"+dsnEnv+")")
	schemas := (*listFlag)(&cfg.schemas)
	fs.Var(schemas, "schema", "schema (postgres) or database (mysql) to include; comma-separated or repeated (default all)")
	brokers := (*listFlag)(&cfg.brokers)
	fs.Var(brokers, "brokers", "kafka seed brokers as host:port; comma-separated or repeated")
	fs.BoolVar(&cfg.tls, "tls", false, "connect to kafka over TLS using the system roots")
	fs.BoolVar(&cfg.includeInternal, "include-internal", false, "include internal kafka topics")
	fs.BoolVar(&cfg.allConfigs, "all-configs", false, "record every kafka topic config, not only topic-level overrides")
	fs.StringVar(&cfg.output, "o", "-", "output file, or - for stdout")
	fs.StringVar(&cfg.output, "output", "-", "same as -o")
	fs.BoolVar(&cfg.noTimestamp, "no-timestamp", false, "omit extracted_at so snapshots are reproducible in version control")
	fs.DurationVar(&cfg.timeout, "timeout", 5*time.Minute, "overall extraction timeout")

	positional, err := parseArgs(fs, args)
	if err != nil {
		return cfg, err
	}
	if len(positional) > 0 {
		return cfg, fmt.Errorf("extract: unexpected argument %q", positional[0])
	}
	if cfg.dsn == "" {
		cfg.dsn = getenv(dsnEnv)
	}

	switch cfg.source {
	case "":
		return cfg, errors.New("extract: --source is required")
	case "postgres", "mysql":
		if cfg.dsn == "" {
			return cfg, fmt.Errorf("extract: --dsn or $%s is required for %s", dsnEnv, cfg.source)
		}
	case "kafka":
		if len(cfg.brokers) == 0 {
			return cfg, errors.New("extract: --brokers is required for kafka")
		}
	default:
		return cfg, fmt.Errorf("extract: unknown source %q (want postgres, mysql or kafka)", cfg.source)
	}
	if cfg.timeout <= 0 {
		return cfg, errors.New("extract: --timeout must be positive")
	}
	return cfg, nil
}

// newConnector is a variable so tests can substitute a fake source.
var newConnector = func(cfg extractConfig) metascan.Connector {
	switch cfg.source {
	case "postgres":
		return &postgres.Connector{DSN: cfg.dsn, Schemas: cfg.schemas}
	case "mysql":
		return &mysql.Connector{DSN: cfg.dsn, Databases: cfg.schemas}
	default:
		c := &kafka.Connector{Brokers: cfg.brokers, IncludeInternal: cfg.includeInternal, AllConfigs: cfg.allConfigs}
		if cfg.tls {
			c.Options = append(c.Options, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
		}
		return c
	}
}

func runExtract(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseExtract(args, stderr, os.Getenv)
	if err != nil {
		return fail(stderr, err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()

	cat, err := newConnector(cfg).Extract(ctx)
	if err != nil {
		return fail(stderr, err)
	}
	if cfg.noTimestamp {
		cat.ExtractedAt = time.Time{}
	}
	if cfg.output == "-" {
		err = metascan.Encode(stdout, cat)
	} else {
		err = metascan.WriteFile(cfg.output, cat)
	}
	if err != nil {
		return fail(stderr, err)
	}
	if cfg.output != "-" {
		fmt.Fprintf(stderr, "wrote %d datasets to %s\n", len(cat.Datasets), cfg.output)
	}
	return exitOK
}
