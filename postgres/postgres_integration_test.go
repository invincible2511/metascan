package postgres_test

import (
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/diff"
	"github.com/invincible2511/metascan/postgres"
)

const schema = "metascan_it"

// testDSN returns a database to test against: the one named by
// METASCAN_TEST_POSTGRES_DSN, or a throwaway container when Docker is
// available. Otherwise the test is skipped.
func testDSN(ctx context.Context, t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test skipped in -short mode")
	}
	if dsn := os.Getenv("METASCAN_TEST_POSTGRES_DSN"); dsn != "" {
		return dsn
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctr, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		tcpostgres.WithDatabase("app"),
		tcpostgres.BasicWaitStrategies(),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	return dsn
}

func exec(ctx context.Context, t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatalf("%v\n%s", err, sql)
	}
}

func TestExtract(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	dsn := testDSN(ctx, t)

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE") })

	exec(ctx, t, conn, `
DROP SCHEMA IF EXISTS metascan_it CASCADE;
CREATE SCHEMA metascan_it;
SET search_path = metascan_it;

CREATE TABLE customers (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email      text NOT NULL,
    name       varchar(100),
    created_at timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE customers IS 'People who place orders';
COMMENT ON COLUMN customers.email IS 'Login address';
CREATE UNIQUE INDEX customers_email_key ON customers (lower(email));

CREATE TABLE orders (
    id          bigserial,
    region      text NOT NULL,
    customer_id bigint NOT NULL,
    total       numeric(12,2),
    PRIMARY KEY (id, region),
    CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES customers (id)
);
CREATE INDEX orders_unpriced_idx ON orders (customer_id) WHERE total IS NULL;

CREATE VIEW big_orders AS SELECT id, total FROM orders WHERE total > 100;
CREATE MATERIALIZED VIEW order_totals AS SELECT customer_id, sum(total) AS total FROM orders GROUP BY customer_id;

CREATE TABLE events (id int NOT NULL, at date NOT NULL) PARTITION BY RANGE (at);
CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
RESET search_path;`)

	c := &postgres.Connector{DSN: dsn, Schemas: []string{schema}}
	before, err := c.Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := before.Validate(); err != nil {
		t.Fatal(err)
	}

	var names []string
	for _, d := range before.Datasets {
		names = append(names, d.Name)
	}
	if want := []string{"big_orders", "customers", "events", "order_totals", "orders"}; !reflect.DeepEqual(names, want) {
		t.Errorf("datasets = %v, want %v (partitions must be excluded)", names, want)
	}

	customers, _ := before.Dataset(schema, "customers")
	if customers.Kind != metascan.KindTable || customers.Description != "People who place orders" {
		t.Errorf("customers = %+v", customers)
	}
	wantFields := []metascan.Field{
		{Name: "id", Type: "bigint", Default: ptr("generated always as identity"), Position: 1},
		{Name: "email", Type: "text", Description: "Login address", Position: 2},
		{Name: "name", Type: "character varying(100)", Nullable: true, Position: 3},
		{Name: "created_at", Type: "timestamp with time zone", Default: ptr("now()"), Position: 4},
	}
	if !reflect.DeepEqual(customers.Fields, wantFields) {
		t.Errorf("customers fields:\n got: %s\nwant: %s", fieldsString(customers.Fields), fieldsString(wantFields))
	}
	if !reflect.DeepEqual(customers.PrimaryKey, []string{"id"}) {
		t.Errorf("customers primary key = %v", customers.PrimaryKey)
	}
	wantIdx := []metascan.Index{
		{Name: "customers_email_key", Columns: []string{"lower(email)"}, Unique: true, Method: "btree"},
		{Name: "customers_pkey", Columns: []string{"id"}, Unique: true, Method: "btree"},
	}
	if !reflect.DeepEqual(customers.Indexes, wantIdx) {
		t.Errorf("customers indexes = %+v", customers.Indexes)
	}

	orders, _ := before.Dataset(schema, "orders")
	if !reflect.DeepEqual(orders.PrimaryKey, []string{"id", "region"}) {
		t.Errorf("orders primary key = %v", orders.PrimaryKey)
	}
	wantFK := []metascan.ForeignKey{{Name: "orders_customer_fk", Columns: []string{"customer_id"}, ReferencedDataset: "metascan_it.customers", ReferencedColumns: []string{"id"}}}
	if !reflect.DeepEqual(orders.ForeignKeys, wantFK) {
		t.Errorf("orders foreign keys = %+v", orders.ForeignKeys)
	}
	if f, _ := orders.Field("total"); f.Type != "numeric(12,2)" || !f.Nullable {
		t.Errorf("orders.total = %+v", f)
	}
	if f, _ := orders.Field("id"); f.Default == nil || *f.Default != "nextval('metascan_it.orders_id_seq'::regclass)" {
		t.Errorf("orders.id default = %v", deref(f.Default))
	}
	var partial metascan.Index
	for _, ix := range orders.Indexes {
		if ix.Name == "orders_unpriced_idx" {
			partial = ix
		}
	}
	if partial.Predicate != "total IS NULL" || partial.Unique {
		t.Errorf("partial index = %+v", partial)
	}

	if v, _ := before.Dataset(schema, "big_orders"); v.Kind != metascan.KindView || len(v.Fields) != 2 {
		t.Errorf("big_orders = %+v", v)
	}
	if v, _ := before.Dataset(schema, "order_totals"); v.Kind != metascan.KindMaterializedView {
		t.Errorf("order_totals kind = %q", v.Kind)
	}
	if before.Source.Type != "postgres" || before.Source.Name == "" || before.Source.Version == "" {
		t.Errorf("source = %+v", before.Source)
	}

	exec(ctx, t, conn, `
ALTER TABLE metascan_it.customers DROP COLUMN name;
ALTER TABLE metascan_it.orders ADD COLUMN note text;`)
	after, err := c.Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	report := diff.Compare(before, after)
	if !report.HasBreaking() || len(report.Changes) != 2 {
		t.Errorf("drift report = %+v", report.Changes)
	}
}

func TestExtractBadDSN(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := (&postgres.Connector{}).Extract(ctx); err == nil {
		t.Error("expected error for empty DSN")
	}
	if _, err := (&postgres.Connector{DSN: "postgres://nobody@127.0.0.1:1/x?connect_timeout=2"}).Extract(ctx); err == nil {
		t.Error("expected error for unreachable server")
	}
}

func ptr(s string) *string { return &s }

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func fieldsString(fs []metascan.Field) string {
	var out string
	for _, f := range fs {
		out += "\n  " + f.Name + " " + f.Type + " nullable=" + map[bool]string{true: "y", false: "n"}[f.Nullable] +
			" default=" + deref(f.Default) + " desc=" + f.Description
	}
	return out
}
