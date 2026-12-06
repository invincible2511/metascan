package metascan_test

import (
	"bytes"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/invincible2511/metascan"
)

func ptr(s string) *string { return &s }

func sample() metascan.Catalog {
	return metascan.Catalog{
		SchemaVersion: metascan.SchemaVersion,
		Source:        metascan.Source{Type: "postgres", Name: "app"},
		Datasets: []metascan.Dataset{
			{
				Namespace: "public", Name: "orders", Kind: metascan.KindTable,
				Fields: []metascan.Field{
					{Name: "total", Type: "numeric(12,2)", Position: 3},
					{Name: "id", Type: "bigint", Default: ptr("nextval('orders_id_seq'::regclass)"), Position: 1},
					{Name: "customer_id", Type: "bigint", Position: 2},
				},
				PrimaryKey: []string{"id"},
				Indexes: []metascan.Index{
					{Name: "orders_pkey", Columns: []string{"id"}, Unique: true, Method: "btree"},
					{Name: "orders_customer_idx", Columns: []string{"customer_id"}, Method: "btree"},
				},
			},
			{Namespace: "public", Name: "customers", Kind: metascan.KindTable,
				Fields: []metascan.Field{{Name: "id", Type: "bigint", Position: 1}}},
			{Namespace: "audit", Name: "events", Kind: metascan.KindView},
		},
	}
}

func TestDatasetID(t *testing.T) {
	tests := []struct {
		d    metascan.Dataset
		want string
	}{
		{metascan.Dataset{Namespace: "public", Name: "orders"}, "public.orders"},
		{metascan.Dataset{Name: "orders.v1"}, "orders.v1"},
	}
	for _, tt := range tests {
		if got := tt.d.ID(); got != tt.want {
			t.Errorf("ID() = %q, want %q", got, tt.want)
		}
	}
}

func TestSort(t *testing.T) {
	c := sample()
	c.Sort()

	var ids []string
	for _, d := range c.Datasets {
		ids = append(ids, d.ID())
	}
	if want := []string{"audit.events", "public.customers", "public.orders"}; !reflect.DeepEqual(ids, want) {
		t.Errorf("dataset order = %v, want %v", ids, want)
	}
	orders := c.Datasets[2]
	var fields []string
	for _, f := range orders.Fields {
		fields = append(fields, f.Name)
	}
	if want := []string{"id", "customer_id", "total"}; !reflect.DeepEqual(fields, want) {
		t.Errorf("field order = %v, want %v", fields, want)
	}
	if orders.Indexes[0].Name != "orders_customer_idx" {
		t.Errorf("indexes not sorted by name: %v", orders.Indexes)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*metascan.Catalog)
		wantErr string
	}{
		{"valid", func(*metascan.Catalog) {}, ""},
		{"missing version", func(c *metascan.Catalog) { c.SchemaVersion = "" }, "schema_version is missing"},
		{"unnamed dataset", func(c *metascan.Catalog) { c.Datasets[0].Name = "" }, "name is empty"},
		{"duplicate dataset", func(c *metascan.Catalog) {
			c.Datasets = append(c.Datasets, c.Datasets[1])
		}, `"public.customers" appears more than once`},
		{"same name in different namespaces", func(c *metascan.Catalog) {
			c.Datasets = append(c.Datasets, metascan.Dataset{Namespace: "archive", Name: "orders", Kind: "table"})
		}, ""},
		{"duplicate field", func(c *metascan.Catalog) {
			c.Datasets[1].Fields = append(c.Datasets[1].Fields, metascan.Field{Name: "id", Type: "int"})
		}, `field "id" appears more than once`},
		{"unnamed field", func(c *metascan.Catalog) { c.Datasets[1].Fields[0].Name = "" }, "fields[0]: name is empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := sample()
			tt.mutate(&c)
			err := c.Validate()
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("Validate() = %v, want nil", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("Validate() = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	in := sample()
	in.ExtractedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	var buf bytes.Buffer
	if err := metascan.Encode(&buf, in); err != nil {
		t.Fatal(err)
	}
	out, err := metascan.Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	want := sample()
	want.ExtractedAt = in.ExtractedAt
	want.Sort()
	if !reflect.DeepEqual(out, want) {
		t.Errorf("round trip mismatch\n got: %+v\nwant: %+v", out, want)
	}
}

func TestEncodeIsStableAndDoesNotMutate(t *testing.T) {
	in := sample()
	before := sample()

	var a, b bytes.Buffer
	if err := metascan.Encode(&a, in); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, before) {
		t.Error("Encode reordered the caller's catalog")
	}
	shuffled := sample()
	shuffled.Datasets[0], shuffled.Datasets[2] = shuffled.Datasets[2], shuffled.Datasets[0]
	if err := metascan.Encode(&b, shuffled); err != nil {
		t.Fatal(err)
	}
	if a.String() != b.String() {
		t.Error("equal catalogs encoded differently")
	}
}

func TestEncodeOmitsZeroTimestamp(t *testing.T) {
	var buf bytes.Buffer
	if err := metascan.Encode(&buf, metascan.Catalog{Source: metascan.Source{Type: "kafka"}}); err != nil {
		t.Fatal(err)
	}
	s := buf.String()
	if strings.Contains(s, "extracted_at") {
		t.Errorf("zero timestamp encoded: %s", s)
	}
	for _, want := range []string{`"schema_version": "1"`, `"datasets": []`} {
		if !strings.Contains(s, want) {
			t.Errorf("output missing %s: %s", want, s)
		}
	}
}

func TestEncodeFieldNames(t *testing.T) {
	c := metascan.Catalog{
		Source: metascan.Source{Type: "kafka"},
		Datasets: []metascan.Dataset{{
			Name: "orders", Kind: metascan.KindTopic,
			Topic: &metascan.Topic{Partitions: 6, ReplicationFactor: 3, Configs: map[string]string{"retention.ms": "604800000"}},
		}},
	}
	var buf bytes.Buffer
	if err := metascan.Encode(&buf, c); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"partitions": 6`, `"replication_factor": 3`, `"retention.ms": "604800000"`, `"kind": "topic"`} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("output missing %s:\n%s", want, buf.String())
		}
	}
	if strings.Contains(buf.String(), `"fields"`) {
		t.Errorf("empty fields should be omitted:\n%s", buf.String())
	}
}

func TestDecodeRejects(t *testing.T) {
	tests := []struct {
		name, input, wantErr string
	}{
		{"not json", `{`, "decode catalog"},
		{"future version", `{"schema_version":"2","source":{"type":"x"},"datasets":[]}`, `unsupported schema_version "2"`},
		{"missing version", `{"source":{"type":"x"},"datasets":[]}`, `unsupported schema_version ""`},
		{"duplicate dataset", `{"schema_version":"1","source":{"type":"x"},"datasets":[{"name":"a","kind":"table"},{"name":"a","kind":"table"}]}`, "appears more than once"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := metascan.Decode(strings.NewReader(tt.input))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Decode() error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestDecodeIgnoresUnknownFields(t *testing.T) {
	in := `{"schema_version":"1","source":{"type":"x"},"future":true,"datasets":[{"name":"a","kind":"table","extra":1}]}`
	c, err := metascan.Decode(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Datasets) != 1 || c.Datasets[0].Name != "a" {
		t.Errorf("unexpected catalog: %+v", c)
	}
}

func TestDefaultDistinguishesNullFromEmpty(t *testing.T) {
	in := `{"schema_version":"1","source":{"type":"x"},"datasets":[{"name":"a","kind":"table","fields":[
		{"name":"none","type":"text","nullable":true},
		{"name":"empty","type":"text","nullable":true,"default":""}]}]}`
	c, err := metascan.Decode(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	none, _ := c.Datasets[0].Field("none")
	empty, _ := c.Datasets[0].Field("empty")
	if none.Default != nil {
		t.Errorf("none.Default = %q, want nil", *none.Default)
	}
	if empty.Default == nil || *empty.Default != "" {
		t.Errorf("empty.Default = %v, want pointer to empty string", empty.Default)
	}
}

func TestWriteFileReadFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap.json")
	if err := metascan.WriteFile(path, sample()); err != nil {
		t.Fatal(err)
	}
	c, err := metascan.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Dataset("public", "orders"); !ok {
		t.Error("public.orders missing after round trip")
	}
	if _, err := metascan.ReadFile(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Error("ReadFile of missing file succeeded")
	}
}

func TestNew(t *testing.T) {
	c := metascan.New("mysql")
	if c.SchemaVersion != metascan.SchemaVersion || c.Source.Type != "mysql" || c.ExtractedAt.IsZero() || c.Datasets == nil {
		t.Errorf("New() = %+v", c)
	}
}
