# metascan: extract PostgreSQL, MySQL and Kafka schema metadata to JSON and detect schema drift in CI

metascan is a small Go library and CLI that exports the schema of PostgreSQL, MySQL and Kafka into one portable JSON format, and compares two snapshots to report schema drift. Use it to feed a data catalog, document a database, give an LLM accurate schema context, or fail a CI build when a migration introduces a breaking change.

- One model for every source: datasets (tables, views, topics) with fields, types, nullability, defaults, comments, primary keys, foreign keys and indexes.
- Stable, sorted JSON with a `schema_version`, so snapshots can be committed and reviewed like code.
- `metascan diff` classifies every change as breaking or non-breaking and exits non-zero on breaking changes.
- Read-only: it only queries system catalogs and the Kafka admin API.

## Install

```sh
go install github.com/invincible2511/metascan/cmd/metascan@latest
```

Requires Go 1.25 or later. The library has no cgo dependencies.

## Export PostgreSQL schema to JSON

```sh
export METASCAN_DSN='postgres://reader:secret@db.internal:5432/app?sslmode=require'
metascan extract --source postgres --schema public,billing -o snapshot.json
```

The DSN can also be passed with `--dsn`; the environment variable keeps credentials out of shell history and CI logs. `--schema` is optional and may be repeated. PostgreSQL 12 or later is supported.

## Export MySQL schema to JSON

```sh
metascan extract --source mysql --dsn 'reader:secret@tcp(db.internal:3306)/' --schema app -o snapshot.json
```

For MySQL, `--schema` selects databases. MySQL 8.0.13 or later is supported.

## List Kafka topics and configs as JSON

```sh
metascan extract --source kafka --brokers kafka-1:9092,kafka-2:9092 -o topics.json
```

Each topic records its partition count, replication factor and topic-level config overrides. Add `--all-configs` to include inherited defaults, `--include-internal` for topics such as `__consumer_offsets`, and `--tls` for TLS listeners.

Other `extract` flags: `--no-timestamp` omits `extracted_at` so a snapshot only changes when the schema does, and `--timeout` (default 5m) bounds the run.

## Compare two schema snapshots

```sh
metascan diff old.json new.json
```

```text
4 changes, 2 breaking

shop.customers
  - field name: character varying(100)  [breaking]

shop.orders
  ~ field status: type character varying(20) -> text  [breaking]
  + field coupon: text

shop.refunds
  + dataset: table
```

Add `--json` for machine-readable output. Flags may come before or after the file names.

| Exit code | Meaning |
|-----------|---------|
| 0 | No change matched `--fail-on` |
| 1 | A change matched `--fail-on` (`breaking` by default; `any` or `none` also accepted) |
| 2 | Usage error, unreadable snapshot or extraction failure |

### What counts as breaking

| Change | Breaking |
|--------|----------|
| Dataset removed, or its kind changed (table to view) | yes |
| Field removed, or its type changed | yes |
| Field changed from nullable to NOT NULL | yes |
| NOT NULL field without a default added to a table | yes |
| Default dropped from a NOT NULL field | yes |
| Primary key added, removed or changed | yes |
| Foreign key added or changed; unique index added or changed | yes |
| Dataset or nullable field added; NOT NULL to nullable | no |
| Default, comment, non-unique index, topic partitions, replication or configs changed | no |

Field order is ignored. The rules take the view of existing readers and writers of a dataset; if they do not fit your policy, use `--json` and apply your own.

## Detect schema drift in CI

Commit a snapshot next to your migrations. In CI, apply the migrations to a fresh database, extract again, and compare. This GitHub Actions job fails a pull request whose migrations make a breaking change:

```yaml
name: schema-drift
on: pull_request

jobs:
  drift:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:17
        env:
          POSTGRES_PASSWORD: postgres
        ports: ["5432:5432"]
        options: >-
          --health-cmd pg_isready --health-interval 5s --health-timeout 5s --health-retries 10
    env:
      METASCAN_DSN: postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with:
          go-version: "1.25"
      - run: go install github.com/invincible2511/metascan/cmd/metascan@latest
      - name: Apply migrations
        run: ./scripts/migrate.sh   # replace with your migration tool
      - run: metascan extract --source postgres --schema public --no-timestamp -o current.json
      - run: metascan diff schema/snapshot.json current.json
```

When a breaking change is intended, regenerate `schema/snapshot.json` in the same pull request so reviewers see the change in the diff. Pin a released version instead of `@latest` once one exists.

## Library usage

```go
package main

import (
	"context"
	"log"
	"os"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/diff"
	"github.com/invincible2511/metascan/postgres"
)

func main() {
	ctx := context.Background()

	var src metascan.Connector = &postgres.Connector{DSN: os.Getenv("DATABASE_URL"), Schemas: []string{"public"}}
	current, err := src.Extract(ctx)
	if err != nil {
		log.Fatal(err)
	}

	baseline, err := metascan.ReadFile("schema/snapshot.json")
	if err != nil {
		log.Fatal(err)
	}

	report := diff.Compare(baseline, current)
	if err := report.WriteText(os.Stdout); err != nil {
		log.Fatal(err)
	}
	if report.HasBreaking() {
		os.Exit(1)
	}
}
```

Every connector implements `metascan.Connector`:

```go
type Connector interface {
	Name() string
	Extract(ctx context.Context) (Catalog, error)
}
```

`mysql.Connector{DSN, Databases}` and `kafka.Connector{Brokers, IncludeInternal, AllConfigs, Options}` work the same way. `kafka.Connector.Options` accepts franz-go client options, which is how to configure SASL. A new source only needs to implement the interface.

## JSON model reference

```json
{
  "schema_version": "1",
  "source": { "type": "postgres", "name": "app", "version": "17.2" },
  "extracted_at": "2026-12-06T10:00:00Z",
  "datasets": [
    {
      "namespace": "public",
      "name": "orders",
      "kind": "table",
      "description": "One row per checkout",
      "fields": [
        { "name": "id", "type": "bigint", "nullable": false, "default": "nextval('orders_id_seq'::regclass)", "position": 1 },
        { "name": "total", "type": "numeric(12,2)", "nullable": true, "description": "Gross amount", "position": 2 }
      ],
      "primary_key": ["id"],
      "foreign_keys": [
        { "name": "orders_customer_fk", "columns": ["customer_id"], "referenced_dataset": "public.customers", "referenced_columns": ["id"] }
      ],
      "indexes": [
        { "name": "orders_pkey", "columns": ["id"], "unique": true, "method": "btree" }
      ]
    },
    {
      "name": "payments",
      "kind": "topic",
      "topic": { "partitions": 6, "replication_factor": 3, "configs": { "retention.ms": "604800000" } }
    }
  ]
}
```

| Field | Notes |
|-------|-------|
| `schema_version` | `"1"`. Changes only when existing readers would break; new optional fields are added without a bump. Unknown fields are ignored on read. |
| `source` | `type` is the connector name. `name` is the database (PostgreSQL, MySQL) or cluster ID (Kafka). |
| `extracted_at` | UTC, omitted with `--no-timestamp`. |
| `datasets[].namespace` | PostgreSQL schema or MySQL database; empty for Kafka. A dataset is identified by namespace and name. |
| `datasets[].kind` | `table`, `view`, `materialized_view`, `foreign_table` or `topic`. |
| `fields[].type` | The type as the database spells it, including modifiers (`character varying(100)`, `bigint unsigned`). |
| `fields[].default` | Absent means no default; `""` is an empty-string default. Identity, auto-increment and generated columns describe their generator here, for example `generated always as identity`. |
| `indexes[].columns` | Column names, or expressions for expression indexes. MySQL prefix indexes appear as `name(10)`. |
| `indexes[].predicate` | WHERE clause of a PostgreSQL partial index. |
| `properties` | Source-specific extras, currently MySQL `engine` and `collation`. |

Datasets are sorted by namespace and name, fields by position, keys and indexes by name.

## Limitations

- Sources: PostgreSQL, MySQL and Kafka only. MariaDB is untested and reports defaults differently.
- PostgreSQL partitions are folded into their parent table; check constraints, triggers, sequences, functions, enums and other user-defined types are not extracted (columns of those types show the type name).
- MySQL check constraints, triggers and routines are not extracted.
- Kafka has no record schemas, so topics have no fields. Schema Registry is not supported. The CLI supports plaintext and TLS; SASL is available only through the library (`kafka.Connector.Options`).
- Renames are reported as a removal plus an addition.
- Extraction reads system catalogs, so the role only needs to connect; objects it cannot use are still listed in PostgreSQL.

## FAQ

**How do I detect breaking schema changes before they reach production?**
Commit a snapshot, extract from a database with the new migrations applied, and run `metascan diff`. It exits 1 on breaking changes. See [Detect schema drift in CI](#detect-schema-drift-in-ci).

**Does metascan read or copy table data?**
No. It queries only `pg_catalog`, `information_schema` and the Kafka admin API.

**Why does it use pg_catalog instead of information_schema for PostgreSQL?**
Only pg_catalog exposes full type modifiers, comments, index definitions and partition parents, and information_schema hides objects the role has no privileges on.

**Can I use the JSON as LLM context?**
Yes. The output is compact, sorted and includes column comments, which are usually the most useful context. Filter with `--schema` to keep it small.

**How is this different from pg_dump --schema-only?**
pg_dump produces DDL for one database to recreate it. metascan produces a structured, source-neutral model that is easier to diff, query and feed to other tools, and it covers MySQL and Kafka with the same format.

## Development

```sh
go vet ./...
go test ./...
```

Integration tests start PostgreSQL, MySQL and Kafka with [testcontainers-go](https://golang.testcontainers.org/) when Docker is available and skip otherwise. To run them against existing servers instead, set `METASCAN_TEST_POSTGRES_DSN`, `METASCAN_TEST_MYSQL_DSN` (the user needs CREATE and DROP DATABASE) or `METASCAN_TEST_KAFKA_BROKERS`. They create and drop a `metascan_it` schema or database, so do not point them at a database you care about. The Kafka connector also has a test against franz-go's in-process fake cluster that runs without Docker.

If containers fail with `reaper: ... "Started" matched 0 times` (seen with Docker Desktop on Windows), set `TESTCONTAINERS_RYUK_DISABLED=true`; the tests still remove their containers when they finish.

## License

MIT. See [LICENSE](LICENSE).
