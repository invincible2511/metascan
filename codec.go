package metascan

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// Encode writes c as indented JSON. The catalog is sorted first so the output
// is stable and diffs cleanly under version control.
func Encode(w io.Writer, c Catalog) error {
	c.Datasets = cloneDatasets(c.Datasets)
	c.Sort()
	if c.SchemaVersion == "" {
		c.SchemaVersion = SchemaVersion
	}
	if c.Datasets == nil {
		c.Datasets = []Dataset{}
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(c)
}

// Decode reads a catalog written by Encode. It rejects unknown schema
// versions and catalogs that fail Validate. Unknown fields are ignored so
// that newer minor additions to the model can still be read.
func Decode(r io.Reader) (Catalog, error) {
	var c Catalog
	if err := json.NewDecoder(r).Decode(&c); err != nil {
		return Catalog{}, fmt.Errorf("decode catalog: %w", err)
	}
	if c.SchemaVersion != SchemaVersion {
		return Catalog{}, fmt.Errorf("unsupported schema_version %q (this build reads %q)", c.SchemaVersion, SchemaVersion)
	}
	if err := c.Validate(); err != nil {
		return Catalog{}, fmt.Errorf("invalid catalog: %w", err)
	}
	c.Sort()
	return c, nil
}

// ReadFile decodes the catalog stored at path.
func ReadFile(path string) (Catalog, error) {
	f, err := os.Open(path)
	if err != nil {
		return Catalog{}, err
	}
	defer f.Close()
	c, err := Decode(f)
	if err != nil {
		return Catalog{}, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// WriteFile encodes c to path. The file is only written once encoding has
// succeeded, so a failure never leaves a truncated snapshot behind.
func WriteFile(path string, c Catalog) error {
	var buf bytes.Buffer
	if err := Encode(&buf, c); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// cloneDatasets copies the slices that Sort reorders, so Encode does not
// mutate the caller's catalog.
func cloneDatasets(ds []Dataset) []Dataset {
	if ds == nil {
		return nil
	}
	out := make([]Dataset, len(ds))
	for i, d := range ds {
		d.Fields = append([]Field(nil), d.Fields...)
		d.ForeignKeys = append([]ForeignKey(nil), d.ForeignKeys...)
		d.Indexes = append([]Index(nil), d.Indexes...)
		out[i] = d
	}
	return out
}
