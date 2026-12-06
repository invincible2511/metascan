package mysql_test

import (
	"context"
	"database/sql"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcmysql "github.com/testcontainers/testcontainers-go/modules/mysql"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/diff"
	"github.com/invincible2511/metascan/mysql"
)

const database = "metascan_it"

// testDSN returns a server to test against: the one named by
// METASCAN_TEST_MYSQL_DSN (the user needs CREATE and DROP DATABASE), or a
// throwaway container when Docker is available. Otherwise the test is skipped.
func testDSN(ctx context.Context, t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test skipped in -short mode")
	}
	if dsn := os.Getenv("METASCAN_TEST_MYSQL_DSN"); dsn != "" {
		return dsn
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctr, err := tcmysql.Run(ctx, "mysql:8.4",
		tcmysql.WithUsername("root"),
		tcmysql.WithPassword("test"),
		tcmysql.WithDatabase("app"),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := ctr.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return dsn
}

func execAll(ctx context.Context, t *testing.T, db *sql.DB, stmts ...string) {
	t.Helper()
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%v\n%s", err, s)
		}
	}
}

func TestExtract(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	dsn := testDSN(ctx, t)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	t.Cleanup(func() { _, _ = db.Exec("DROP DATABASE IF EXISTS " + database) })

	execAll(ctx, t, db,
		"DROP DATABASE IF EXISTS metascan_it",
		"CREATE DATABASE metascan_it",
		`CREATE TABLE metascan_it.customers (
			id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			email      VARCHAR(255) NOT NULL COMMENT 'Login address',
			name       VARCHAR(100) NULL,
			status     VARCHAR(16) NOT NULL DEFAULT 'active',
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			email_domain VARCHAR(255) AS (SUBSTRING_INDEX(email, '@', -1)) VIRTUAL,
			PRIMARY KEY (id),
			UNIQUE KEY customers_email_key (email),
			KEY customers_name_prefix (name(10))
		) ENGINE=InnoDB COMMENT='People who place orders'`,
		`CREATE TABLE metascan_it.orders (
			id          BIGINT UNSIGNED NOT NULL,
			region      CHAR(2) NOT NULL,
			customer_id BIGINT UNSIGNED NOT NULL,
			total       DECIMAL(12,2) NULL,
			PRIMARY KEY (id, region),
			CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES metascan_it.customers (id)
		) ENGINE=InnoDB`,
		`CREATE VIEW metascan_it.big_orders AS SELECT id, total FROM metascan_it.orders WHERE total > 100`,
	)

	c := &mysql.Connector{DSN: dsn, Databases: []string{database}}
	before, err := c.Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := before.Validate(); err != nil {
		t.Fatal(err)
	}

	var names []string
	for _, d := range before.Datasets {
		names = append(names, d.ID())
	}
	if want := []string{"metascan_it.big_orders", "metascan_it.customers", "metascan_it.orders"}; !reflect.DeepEqual(names, want) {
		t.Errorf("datasets = %v, want %v", names, want)
	}

	customers, _ := before.Dataset(database, "customers")
	if customers.Kind != metascan.KindTable || customers.Description != "People who place orders" || customers.Properties["engine"] != "InnoDB" {
		t.Errorf("customers = %+v", customers)
	}
	wantFields := []metascan.Field{
		{Name: "id", Type: "bigint unsigned", Default: ptr("auto_increment"), Position: 1},
		{Name: "email", Type: "varchar(255)", Description: "Login address", Position: 2},
		{Name: "name", Type: "varchar(100)", Nullable: true, Position: 3},
		{Name: "status", Type: "varchar(16)", Default: ptr("active"), Position: 4},
		{Name: "created_at", Type: "datetime", Default: ptr("CURRENT_TIMESTAMP"), Position: 5},
		{Name: "email_domain", Type: "varchar(255)", Nullable: true, Position: 6,
			Default: ptr("generated always as (substring_index(`email`,_utf8mb4\\'@\\',-(1))) virtual")},
	}
	for i, want := range wantFields {
		if i >= len(customers.Fields) {
			t.Errorf("missing field %s", want.Name)
			continue
		}
		got := customers.Fields[i]
		if want.Name == "email_domain" {
			// The stored expression text varies between server versions.
			if got.Default == nil || got.Name != want.Name || !got.Nullable {
				t.Errorf("email_domain = %+v", got)
			}
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("field %d:\n got: %+v (default %s)\nwant: %+v (default %s)", i, got, deref(got.Default), want, deref(want.Default))
		}
	}
	if !reflect.DeepEqual(customers.PrimaryKey, []string{"id"}) {
		t.Errorf("customers primary key = %v", customers.PrimaryKey)
	}
	wantIdx := []metascan.Index{
		{Name: "PRIMARY", Columns: []string{"id"}, Unique: true, Method: "btree"},
		{Name: "customers_email_key", Columns: []string{"email"}, Unique: true, Method: "btree"},
		{Name: "customers_name_prefix", Columns: []string{"name(10)"}, Method: "btree"},
	}
	if !reflect.DeepEqual(customers.Indexes, wantIdx) {
		t.Errorf("customers indexes = %+v", customers.Indexes)
	}

	orders, _ := before.Dataset(database, "orders")
	if !reflect.DeepEqual(orders.PrimaryKey, []string{"id", "region"}) {
		t.Errorf("orders primary key = %v", orders.PrimaryKey)
	}
	wantFK := []metascan.ForeignKey{{Name: "orders_customer_fk", Columns: []string{"customer_id"}, ReferencedDataset: "metascan_it.customers", ReferencedColumns: []string{"id"}}}
	if !reflect.DeepEqual(orders.ForeignKeys, wantFK) {
		t.Errorf("orders foreign keys = %+v", orders.ForeignKeys)
	}

	view, _ := before.Dataset(database, "big_orders")
	if view.Kind != metascan.KindView || view.Description != "" || len(view.Fields) != 2 {
		t.Errorf("big_orders = %+v", view)
	}
	if before.Source.Type != "mysql" || before.Source.Version == "" {
		t.Errorf("source = %+v", before.Source)
	}

	execAll(ctx, t, db,
		"ALTER TABLE metascan_it.customers DROP COLUMN name",
		"ALTER TABLE metascan_it.orders ADD COLUMN note TEXT NULL",
	)
	after, err := c.Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	report := diff.Compare(before, after)
	// name is removed together with its prefix index.
	if !report.HasBreaking() || len(report.Changes) != 3 {
		t.Errorf("drift report = %+v", report.Changes)
	}
}

func ptr(s string) *string { return &s }

func deref(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}
