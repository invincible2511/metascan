// Package metascan defines a portable model for schema metadata extracted
// from data systems, and the Connector interface that extractors implement.
//
// Connectors for specific systems live in sub-packages (postgres, mysql,
// kafka). Snapshots can be compared with the diff package.
package metascan

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// SchemaVersion is the version of the JSON model written by this package.
// It changes only when a change would break existing readers; new optional
// fields are added without bumping it.
const SchemaVersion = "1"

// Dataset kinds. Connectors may use other values for system-specific objects.
const (
	KindTable            = "table"
	KindView             = "view"
	KindMaterializedView = "materialized_view"
	KindForeignTable     = "foreign_table"
	KindTopic            = "topic"
)

// Connector extracts a Catalog from one data system.
type Connector interface {
	// Name identifies the source type, for example "postgres".
	Name() string
	Extract(ctx context.Context) (Catalog, error)
}

// Catalog is a snapshot of the metadata of one data system.
type Catalog struct {
	SchemaVersion string    `json:"schema_version"`
	Source        Source    `json:"source"`
	ExtractedAt   time.Time `json:"extracted_at,omitzero"`
	Datasets      []Dataset `json:"datasets"`
}

// Source describes where a catalog was extracted from.
type Source struct {
	// Type is the connector name, for example "postgres" or "kafka".
	Type string `json:"type"`
	// Name is the database or cluster name, when the system exposes one.
	Name string `json:"name,omitempty"`
	// Version is the server version reported by the system.
	Version string `json:"version,omitempty"`
}

// Dataset is a table, view, topic or similar named collection of records.
type Dataset struct {
	// Namespace is the schema (PostgreSQL), database (MySQL) or empty (Kafka).
	Namespace   string            `json:"namespace,omitempty"`
	Name        string            `json:"name"`
	Kind        string            `json:"kind"`
	Description string            `json:"description,omitempty"`
	Fields      []Field           `json:"fields,omitempty"`
	PrimaryKey  []string          `json:"primary_key,omitempty"`
	ForeignKeys []ForeignKey      `json:"foreign_keys,omitempty"`
	Indexes     []Index           `json:"indexes,omitempty"`
	Topic       *Topic            `json:"topic,omitempty"`
	Properties  map[string]string `json:"properties,omitempty"`
}

// Field is a column or record field.
type Field struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
	// Default is the default expression as reported by the system. Nil means
	// no default, which is different from a default of the empty string.
	// Identity, auto-increment and generated columns describe their
	// generator here, so diff does not treat them as required fields.
	Default     *string `json:"default,omitempty"`
	Description string  `json:"description,omitempty"`
	// Position is the 1-based ordinal position within the dataset.
	Position int `json:"position,omitempty"`
}

// ForeignKey references columns of another dataset.
type ForeignKey struct {
	Name              string   `json:"name"`
	Columns           []string `json:"columns"`
	ReferencedDataset string   `json:"referenced_dataset"`
	ReferencedColumns []string `json:"referenced_columns"`
}

// Index is a secondary or primary index. Columns may contain expressions for
// expression indexes.
type Index struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique"`
	Method  string   `json:"method,omitempty"`
	// Predicate is the WHERE clause of a partial index.
	Predicate string `json:"predicate,omitempty"`
}

// Topic holds the layout of a message-log dataset such as a Kafka topic.
type Topic struct {
	Partitions        int `json:"partitions"`
	ReplicationFactor int `json:"replication_factor"`
	// Configs holds topic-level configuration overrides.
	Configs map[string]string `json:"configs,omitempty"`
}

// New returns an empty catalog for the given source type, stamped with the
// current schema version and time.
func New(sourceType string) Catalog {
	return Catalog{
		SchemaVersion: SchemaVersion,
		Source:        Source{Type: sourceType},
		ExtractedAt:   time.Now().UTC().Truncate(time.Second),
		Datasets:      []Dataset{},
	}
}

// ID returns the qualified dataset name, "namespace.name" or just "name".
func (d Dataset) ID() string {
	if d.Namespace == "" {
		return d.Name
	}
	return d.Namespace + "." + d.Name
}

// Field returns the field with the given name.
func (d Dataset) Field(name string) (Field, bool) {
	for _, f := range d.Fields {
		if f.Name == name {
			return f, true
		}
	}
	return Field{}, false
}

// Dataset returns the dataset with the given namespace and name.
func (c Catalog) Dataset(namespace, name string) (Dataset, bool) {
	for _, d := range c.Datasets {
		if d.Namespace == namespace && d.Name == name {
			return d, true
		}
	}
	return Dataset{}, false
}

// Sort orders datasets by namespace and name, fields by position then name,
// and keys and indexes by name, so that equal catalogs encode identically.
func (c *Catalog) Sort() {
	slices.SortFunc(c.Datasets, func(a, b Dataset) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	for i := range c.Datasets {
		d := &c.Datasets[i]
		slices.SortStableFunc(d.Fields, func(a, b Field) int {
			return cmp.Or(cmp.Compare(a.Position, b.Position), cmp.Compare(a.Name, b.Name))
		})
		slices.SortFunc(d.ForeignKeys, func(a, b ForeignKey) int { return cmp.Compare(a.Name, b.Name) })
		slices.SortFunc(d.Indexes, func(a, b Index) int { return cmp.Compare(a.Name, b.Name) })
	}
}

// Validate reports structural problems that would make a catalog ambiguous:
// a missing schema version, unnamed or duplicate datasets, and unnamed or
// duplicate fields within a dataset.
func (c Catalog) Validate() error {
	var errs []error
	if c.SchemaVersion == "" {
		errs = append(errs, errors.New("schema_version is missing"))
	}
	type key struct{ ns, name string }
	seen := make(map[key]bool, len(c.Datasets))
	for i, d := range c.Datasets {
		if d.Name == "" {
			errs = append(errs, fmt.Errorf("datasets[%d]: name is empty", i))
			continue
		}
		k := key{d.Namespace, d.Name}
		if seen[k] {
			errs = append(errs, fmt.Errorf("dataset %q appears more than once", d.ID()))
		}
		seen[k] = true
		fields := make(map[string]bool, len(d.Fields))
		for j, f := range d.Fields {
			switch {
			case f.Name == "":
				errs = append(errs, fmt.Errorf("dataset %q: fields[%d]: name is empty", d.ID(), j))
			case fields[f.Name]:
				errs = append(errs, fmt.Errorf("dataset %q: field %q appears more than once", d.ID(), f.Name))
			}
			fields[f.Name] = true
		}
	}
	return errors.Join(errs...)
}
