// Package mysql extracts tables, views, columns, keys, indexes and comments
// from MySQL 8.0.13 or later using information_schema.
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	_ "github.com/go-sql-driver/mysql" // registers the "mysql" driver

	"github.com/invincible2511/metascan"
)

// Connector reads metadata from information_schema.
type Connector struct {
	// DSN uses the go-sql-driver/mysql format, for example
	// "user:password@tcp(localhost:3306)/app".
	DSN string
	// Databases limits extraction to these databases (schemas). Empty means
	// every database except mysql, sys, information_schema and
	// performance_schema.
	Databases []string
}

// Name implements metascan.Connector.
func (c *Connector) Name() string { return "mysql" }

// Extract implements metascan.Connector.
func (c *Connector) Extract(ctx context.Context) (metascan.Catalog, error) {
	if c.DSN == "" {
		return metascan.Catalog{}, errors.New("mysql: DSN is empty")
	}
	db, err := sql.Open("mysql", c.DSN)
	if err != nil {
		return metascan.Catalog{}, fmt.Errorf("mysql: open: %w", err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return metascan.Catalog{}, fmt.Errorf("mysql: connect: %w", err)
	}
	defer conn.Close()

	cat := metascan.New(c.Name())
	if err := conn.QueryRowContext(ctx, "SELECT COALESCE(DATABASE(), ''), VERSION()").
		Scan(&cat.Source.Name, &cat.Source.Version); err != nil {
		return metascan.Catalog{}, fmt.Errorf("mysql: server info: %w", err)
	}

	where, args := schemaFilter(c.Databases)
	b := builder{byKey: map[relKey]int{}}
	steps := []struct {
		name string
		run  func(context.Context, *sql.Conn, string, []any) error
	}{
		{"tables", b.tables},
		{"columns", b.columns},
		{"keys", b.keys},
		{"indexes", b.indexes},
	}
	for _, s := range steps {
		if err := s.run(ctx, conn, where, args); err != nil {
			return metascan.Catalog{}, fmt.Errorf("mysql: %s: %w", s.name, err)
		}
	}
	cat.Datasets = b.datasets
	cat.Sort()
	return cat, nil
}

func schemaFilter(databases []string) (string, []any) {
	where := "TABLE_SCHEMA NOT IN ('mysql', 'sys', 'information_schema', 'performance_schema')"
	if len(databases) == 0 {
		return where, nil
	}
	args := make([]any, len(databases))
	for i, d := range databases {
		args[i] = d
	}
	return where + " AND TABLE_SCHEMA IN (?" + strings.Repeat(", ?", len(databases)-1) + ")", args
}

type relKey struct{ schema, name string }

type builder struct {
	datasets []metascan.Dataset
	byKey    map[relKey]int
}

func (b *builder) dataset(schema, name string) *metascan.Dataset {
	i, ok := b.byKey[relKey{schema, name}]
	if !ok {
		return nil
	}
	return &b.datasets[i]
}

func (b *builder) tables(ctx context.Context, conn *sql.Conn, where string, args []any) error {
	rows, err := conn.QueryContext(ctx, `
SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE,
       COALESCE(ENGINE, ''), COALESCE(TABLE_COLLATION, ''), COALESCE(TABLE_COMMENT, '')
FROM information_schema.TABLES
WHERE `+where, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name, typ, engine, collation, comment string
		if err := rows.Scan(&schema, &name, &typ, &engine, &collation, &comment); err != nil {
			return err
		}
		d := metascan.Dataset{Namespace: schema, Name: name, Kind: metascan.KindTable, Description: comment}
		if typ == "VIEW" || typ == "SYSTEM VIEW" {
			// MySQL reports the literal comment "VIEW" for every view.
			d.Kind, d.Description = metascan.KindView, ""
		}
		props := map[string]string{}
		if engine != "" {
			props["engine"] = engine
		}
		if collation != "" {
			props["collation"] = collation
		}
		if len(props) > 0 {
			d.Properties = props
		}
		b.byKey[relKey{schema, name}] = len(b.datasets)
		b.datasets = append(b.datasets, d)
	}
	return rows.Err()
}

func (b *builder) columns(ctx context.Context, conn *sql.Conn, where string, args []any) error {
	rows, err := conn.QueryContext(ctx, `
SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, COLUMN_TYPE,
       IS_NULLABLE, COLUMN_DEFAULT, COALESCE(COLUMN_COMMENT, ''), COALESCE(EXTRA, ''),
       COALESCE(GENERATION_EXPRESSION, '')
FROM information_schema.COLUMNS
WHERE `+where+`
ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			schema, table, name, typ, nullable, comment, extra, genExpr string
			pos                                                         int
			def                                                         sql.NullString
		)
		if err := rows.Scan(&schema, &table, &name, &pos, &typ, &nullable, &def, &comment, &extra, &genExpr); err != nil {
			return err
		}
		d := b.dataset(schema, table)
		if d == nil {
			continue
		}
		d.Fields = append(d.Fields, metascan.Field{
			Name:        name,
			Type:        typ,
			Nullable:    nullable == "YES",
			Default:     columnDefault(def, extra, genExpr),
			Description: comment,
			Position:    pos,
		})
	}
	return rows.Err()
}

// columnDefault folds auto-increment and generated columns into Default so
// that diff does not treat them as required fields with no value source.
func columnDefault(def sql.NullString, extra, genExpr string) *string {
	extra = strings.ToLower(extra)
	var s string
	switch {
	case genExpr != "" && strings.Contains(extra, "stored"):
		s = "generated always as (" + genExpr + ") stored"
	case genExpr != "":
		s = "generated always as (" + genExpr + ") virtual"
	case strings.Contains(extra, "auto_increment"):
		s = "auto_increment"
	case def.Valid:
		s = def.String
	default:
		return nil
	}
	return &s
}

func (b *builder) keys(ctx context.Context, conn *sql.Conn, where string, args []any) error {
	rows, err := conn.QueryContext(ctx, `
SELECT TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, COLUMN_NAME,
       COALESCE(REFERENCED_TABLE_SCHEMA, ''), COALESCE(REFERENCED_TABLE_NAME, ''),
       COALESCE(REFERENCED_COLUMN_NAME, '')
FROM information_schema.KEY_COLUMN_USAGE
WHERE `+where+` AND (CONSTRAINT_NAME = 'PRIMARY' OR REFERENCED_TABLE_NAME IS NOT NULL)
ORDER BY TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, ORDINAL_POSITION`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var schema, table, constraint, column, refSchema, refTable, refColumn string
		if err := rows.Scan(&schema, &table, &constraint, &column, &refSchema, &refTable, &refColumn); err != nil {
			return err
		}
		d := b.dataset(schema, table)
		if d == nil {
			continue
		}
		if constraint == "PRIMARY" {
			d.PrimaryKey = append(d.PrimaryKey, column)
			continue
		}
		ref := metascan.Dataset{Namespace: refSchema, Name: refTable}.ID()
		n := len(d.ForeignKeys)
		if n == 0 || d.ForeignKeys[n-1].Name != constraint {
			d.ForeignKeys = append(d.ForeignKeys, metascan.ForeignKey{Name: constraint, ReferencedDataset: ref})
			n++
		}
		fk := &d.ForeignKeys[n-1]
		fk.Columns = append(fk.Columns, column)
		fk.ReferencedColumns = append(fk.ReferencedColumns, refColumn)
	}
	return rows.Err()
}

func (b *builder) indexes(ctx context.Context, conn *sql.Conn, where string, args []any) error {
	rows, err := conn.QueryContext(ctx, `
SELECT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, NON_UNIQUE, COALESCE(COLUMN_NAME, CONCAT('(', EXPRESSION, ')'), ''),
       COALESCE(SUB_PART, 0), INDEX_TYPE
FROM information_schema.STATISTICS
WHERE `+where+`
ORDER BY TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			schema, table, name, column, method string
			nonUnique, subPart                  int
		)
		if err := rows.Scan(&schema, &table, &name, &nonUnique, &column, &subPart, &method); err != nil {
			return err
		}
		d := b.dataset(schema, table)
		if d == nil {
			continue
		}
		if subPart > 0 {
			column = fmt.Sprintf("%s(%d)", column, subPart)
		}
		n := len(d.Indexes)
		if n == 0 || d.Indexes[n-1].Name != name {
			d.Indexes = append(d.Indexes, metascan.Index{Name: name, Unique: nonUnique == 0, Method: strings.ToLower(method)})
			n++
		}
		d.Indexes[n-1].Columns = append(d.Indexes[n-1].Columns, column)
	}
	return rows.Err()
}
