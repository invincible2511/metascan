package diff_test

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/diff"
)

func ptr(s string) *string { return &s }

func table(name string, fields ...metascan.Field) metascan.Dataset {
	return metascan.Dataset{Namespace: "public", Name: name, Kind: metascan.KindTable, Fields: fields}
}

func catalog(ds ...metascan.Dataset) metascan.Catalog {
	return metascan.Catalog{SchemaVersion: metascan.SchemaVersion, Source: metascan.Source{Type: "postgres"}, Datasets: ds}
}

var (
	id     = metascan.Field{Name: "id", Type: "bigint", Position: 1}
	email  = metascan.Field{Name: "email", Type: "text", Nullable: true, Position: 2}
	status = metascan.Field{Name: "status", Type: "text", Default: ptr("'new'::text"), Position: 3}
)

func with(d metascan.Dataset, mutate func(*metascan.Dataset)) metascan.Dataset {
	d.Fields = append([]metascan.Field(nil), d.Fields...)
	mutate(&d)
	return d
}

func TestCompare(t *testing.T) {
	users := table("users", id, email, status)

	tests := []struct {
		name   string
		before metascan.Catalog
		after  metascan.Catalog
		want   []diff.Change
	}{
		{
			name:   "identical",
			before: catalog(users),
			after:  catalog(users),
			want:   []diff.Change{},
		},
		{
			name:   "field order is ignored",
			before: catalog(users),
			after: catalog(with(users, func(d *metascan.Dataset) {
				d.Fields[0].Position, d.Fields[1].Position = 2, 1
			})),
			want: []diff.Change{},
		},
		{
			name:   "dataset added",
			before: catalog(users),
			after:  catalog(users, table("orders", id)),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectDataset, Dataset: "public.orders", New: "table"},
			},
		},
		{
			name:   "dataset removed",
			before: catalog(users, table("orders", id)),
			after:  catalog(users),
			want: []diff.Change{
				{Action: diff.Removed, Object: diff.ObjectDataset, Dataset: "public.orders", Old: "table", Breaking: true},
			},
		},
		{
			name:   "dataset kind and description changed",
			before: catalog(users),
			after: catalog(with(users, func(d *metascan.Dataset) {
				d.Kind = metascan.KindView
				d.Description = "registered users"
			})),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectDataset, Dataset: "public.users", Attribute: "kind", Old: "table", New: "view", Breaking: true},
				{Action: diff.Modified, Object: diff.ObjectDataset, Dataset: "public.users", Attribute: "description", New: "registered users"},
			},
		},
		{
			name:   "nullable field added",
			before: catalog(table("users", id)),
			after:  catalog(table("users", id, email)),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectField, Dataset: "public.users", Name: "email", New: "text"},
			},
		},
		{
			name:   "not null field with default added",
			before: catalog(table("users", id)),
			after:  catalog(table("users", id, status)),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectField, Dataset: "public.users", Name: "status", New: "text not null default 'new'::text"},
			},
		},
		{
			name:   "required field added to table",
			before: catalog(table("users", email)),
			after:  catalog(table("users", email, id)),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectField, Dataset: "public.users", Name: "id", New: "bigint not null", Breaking: true},
			},
		},
		{
			name:   "not null field added to view",
			before: catalog(metascan.Dataset{Namespace: "public", Name: "v", Kind: metascan.KindView, Fields: []metascan.Field{email}}),
			after:  catalog(metascan.Dataset{Namespace: "public", Name: "v", Kind: metascan.KindView, Fields: []metascan.Field{email, id}}),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectField, Dataset: "public.v", Name: "id", New: "bigint not null"},
			},
		},
		{
			name:   "field removed",
			before: catalog(users),
			after:  catalog(table("users", id, status)),
			want: []diff.Change{
				{Action: diff.Removed, Object: diff.ObjectField, Dataset: "public.users", Name: "email", Old: "text", Breaking: true},
			},
		},
		{
			name:   "field type changed",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[0].Type = "integer" })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "id", Attribute: "type", Old: "bigint", New: "integer", Breaking: true},
			},
		},
		{
			name:   "field made not null",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[1].Nullable = false })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "email", Attribute: "nullable", Old: "true", New: "false", Breaking: true},
			},
		},
		{
			name:   "field made nullable",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[0].Nullable = true })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "id", Attribute: "nullable", Old: "false", New: "true"},
			},
		},
		{
			name:   "default changed",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[2].Default = ptr("'pending'::text") })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "status", Attribute: "default", Old: "'new'::text", New: "'pending'::text"},
			},
		},
		{
			name:   "default dropped from not null field",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[2].Default = nil })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "status", Attribute: "default", Old: "'new'::text", Breaking: true},
			},
		},
		{
			name:   "empty default differs from no default",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[1].Default = ptr("") })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "email", Attribute: "default"},
			},
		},
		{
			name:   "field description changed",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Fields[1].Description = "login address" })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectField, Dataset: "public.users", Name: "email", Attribute: "description", New: "login address"},
			},
		},
		{
			name:   "primary key added",
			before: catalog(users),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.PrimaryKey = []string{"id"} })),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectPrimaryKey, Dataset: "public.users", New: "id", Breaking: true},
			},
		},
		{
			name:   "primary key changed",
			before: catalog(with(users, func(d *metascan.Dataset) { d.PrimaryKey = []string{"id"} })),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.PrimaryKey = []string{"id", "email"} })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectPrimaryKey, Dataset: "public.users", Old: "id", New: "id, email", Breaking: true},
			},
		},
		{
			name: "foreign key added and removed",
			before: catalog(with(users, func(d *metascan.Dataset) {
				d.ForeignKeys = []metascan.ForeignKey{{Name: "old_fk", Columns: []string{"id"}, ReferencedDataset: "public.a", ReferencedColumns: []string{"id"}}}
			})),
			after: catalog(with(users, func(d *metascan.Dataset) {
				d.ForeignKeys = []metascan.ForeignKey{{Name: "new_fk", Columns: []string{"id"}, ReferencedDataset: "public.b", ReferencedColumns: []string{"id"}}}
			})),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectForeignKey, Dataset: "public.users", Name: "new_fk", New: "(id) -> public.b(id)", Breaking: true},
				{Action: diff.Removed, Object: diff.ObjectForeignKey, Dataset: "public.users", Name: "old_fk", Old: "(id) -> public.a(id)"},
			},
		},
		{
			name: "indexes",
			before: catalog(with(users, func(d *metascan.Dataset) {
				d.Indexes = []metascan.Index{
					{Name: "gone", Columns: []string{"email"}, Method: "btree"},
					{Name: "changed", Columns: []string{"email"}, Method: "btree"},
				}
			})),
			after: catalog(with(users, func(d *metascan.Dataset) {
				d.Indexes = []metascan.Index{
					{Name: "changed", Columns: []string{"email"}, Unique: true, Method: "btree"},
					{Name: "plain", Columns: []string{"status"}, Method: "hash"},
					{Name: "uniq", Columns: []string{"lower(email)"}, Unique: true, Method: "btree", Predicate: "email IS NOT NULL"},
				}
			})),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectIndex, Dataset: "public.users", Name: "changed", Old: "btree (email)", New: "unique btree (email)", Breaking: true},
				{Action: diff.Removed, Object: diff.ObjectIndex, Dataset: "public.users", Name: "gone", Old: "btree (email)"},
				{Action: diff.Added, Object: diff.ObjectIndex, Dataset: "public.users", Name: "plain", New: "hash (status)"},
				{Action: diff.Added, Object: diff.ObjectIndex, Dataset: "public.users", Name: "uniq", New: "unique btree (lower(email)) where email IS NOT NULL", Breaking: true},
			},
		},
		{
			name: "topic layout and configs",
			before: catalog(metascan.Dataset{Name: "orders", Kind: metascan.KindTopic, Topic: &metascan.Topic{
				Partitions: 3, ReplicationFactor: 3, Configs: map[string]string{"retention.ms": "1000", "cleanup.policy": "delete"},
			}}),
			after: catalog(metascan.Dataset{Name: "orders", Kind: metascan.KindTopic, Topic: &metascan.Topic{
				Partitions: 6, ReplicationFactor: 3, Configs: map[string]string{"retention.ms": "2000", "min.insync.replicas": "2"},
			}}),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectTopic, Dataset: "orders", Attribute: "partitions", Old: "3", New: "6"},
				{Action: diff.Removed, Object: diff.ObjectConfig, Dataset: "orders", Name: "cleanup.policy", Old: "delete"},
				{Action: diff.Added, Object: diff.ObjectConfig, Dataset: "orders", Name: "min.insync.replicas", New: "2"},
				{Action: diff.Modified, Object: diff.ObjectConfig, Dataset: "orders", Name: "retention.ms", Old: "1000", New: "2000"},
			},
		},
		{
			name:   "properties",
			before: catalog(with(users, func(d *metascan.Dataset) { d.Properties = map[string]string{"engine": "MyISAM"} })),
			after:  catalog(with(users, func(d *metascan.Dataset) { d.Properties = map[string]string{"engine": "InnoDB"} })),
			want: []diff.Change{
				{Action: diff.Modified, Object: diff.ObjectProperty, Dataset: "public.users", Name: "engine", Old: "MyISAM", New: "InnoDB"},
			},
		},
		{
			name:   "same name in another namespace is a different dataset",
			before: catalog(users),
			after:  catalog(users, metascan.Dataset{Namespace: "archive", Name: "users", Kind: metascan.KindTable}),
			want: []diff.Change{
				{Action: diff.Added, Object: diff.ObjectDataset, Dataset: "archive.users", New: "table"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := diff.Compare(tt.before, tt.after)
			if !reflect.DeepEqual(got.Changes, tt.want) {
				t.Errorf("Compare() changes:\n got: %+v\nwant: %+v", got.Changes, tt.want)
			}
			wantBreaking := false
			for _, c := range tt.want {
				wantBreaking = wantBreaking || c.Breaking
			}
			if got.HasBreaking() != wantBreaking {
				t.Errorf("HasBreaking() = %v, want %v", got.HasBreaking(), wantBreaking)
			}
		})
	}
}

func TestCompareIsDeterministic(t *testing.T) {
	var before, after []metascan.Dataset
	for _, n := range []string{"e", "b", "d", "a", "c"} {
		before = append(before, table(n, id))
		after = append(after, table(n, email))
	}
	first := diff.Compare(catalog(before...), catalog(after...))
	for range 20 {
		if again := diff.Compare(catalog(before...), catalog(after...)); !reflect.DeepEqual(first, again) {
			t.Fatal("Compare output order is not stable")
		}
	}
	if got := first.Changes[0].Dataset; got != "public.a" {
		t.Errorf("first dataset = %q, want public.a", got)
	}
}

func TestWriteText(t *testing.T) {
	before := catalog(table("users", id, email), table("legacy", id))
	after := catalog(
		table("users", metascan.Field{Name: "id", Type: "integer"}, email, metascan.Field{Name: "note", Type: "text", Nullable: true}),
		table("orders", id),
	)
	var buf bytes.Buffer
	if err := diff.Compare(before, after).WriteText(&buf); err != nil {
		t.Fatal(err)
	}
	want := `4 changes, 2 breaking

public.legacy
  - dataset: table  [breaking]

public.orders
  + dataset: table

public.users
  ~ field id: type bigint -> integer  [breaking]
  + field note: text
`
	if buf.String() != want {
		t.Errorf("WriteText() =\n%s\nwant:\n%s", buf.String(), want)
	}
}

func TestWriteTextNoChanges(t *testing.T) {
	var buf bytes.Buffer
	if err := diff.Compare(catalog(), catalog()).WriteText(&buf); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(buf.String()); got != "No schema changes." {
		t.Errorf("WriteText() = %q", got)
	}
}

func TestChangeStringShowsMissingValues(t *testing.T) {
	c := diff.Change{Action: diff.Modified, Object: diff.ObjectField, Dataset: "t", Name: "x", Attribute: "default", New: "0"}
	if got, want := c.String(), "~ field x: default (none) -> 0"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}
