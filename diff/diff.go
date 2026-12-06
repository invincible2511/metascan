// Package diff compares two catalog snapshots and classifies each difference
// as breaking or non-breaking, for schema-drift checks.
//
// A change is breaking when it can make an existing reader or writer of the
// dataset fail: removing a dataset or field, changing a type, tightening
// nullability, adding a required field, changing a primary key, or adding a
// foreign key or unique index. Additive and descriptive changes are not
// breaking. Field positions are ignored.
package diff

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/invincible2511/metascan"
)

// Action is what happened to an object between two snapshots.
type Action string

const (
	Added    Action = "added"
	Removed  Action = "removed"
	Modified Action = "modified"
)

// Object is the kind of thing that changed.
type Object string

const (
	ObjectDataset    Object = "dataset"
	ObjectField      Object = "field"
	ObjectPrimaryKey Object = "primary_key"
	ObjectForeignKey Object = "foreign_key"
	ObjectIndex      Object = "index"
	ObjectTopic      Object = "topic"
	ObjectConfig     Object = "config"
	ObjectProperty   Object = "property"
)

// Change is a single difference between two snapshots.
type Change struct {
	Action  Action `json:"action"`
	Object  Object `json:"object"`
	Dataset string `json:"dataset"`
	// Name identifies the field, index, foreign key, config or property.
	Name string `json:"name,omitempty"`
	// Attribute is the attribute that was modified, for example "type".
	Attribute string `json:"attribute,omitempty"`
	Old       string `json:"old,omitempty"`
	New       string `json:"new,omitempty"`
	Breaking  bool   `json:"breaking"`
}

// Report is the result of Compare.
type Report struct {
	Changes []Change `json:"changes"`
}

// HasBreaking reports whether any change is breaking.
func (r Report) HasBreaking() bool {
	return slices.ContainsFunc(r.Changes, func(c Change) bool { return c.Breaking })
}

// BreakingCount returns the number of breaking changes.
func (r Report) BreakingCount() int {
	n := 0
	for _, c := range r.Changes {
		if c.Breaking {
			n++
		}
	}
	return n
}

type key struct{ ns, name string }

// Compare returns the changes needed to turn before into after.
func Compare(before, after metascan.Catalog) Report {
	olds := index(before.Datasets)
	news := index(after.Datasets)

	r := Report{Changes: []Change{}}
	for _, k := range sortedKeys(olds, news) {
		o, inOld := olds[k]
		n, inNew := news[k]
		switch {
		case !inNew:
			r.add(Change{Action: Removed, Object: ObjectDataset, Dataset: o.ID(), Old: o.Kind, Breaking: true})
		case !inOld:
			r.add(Change{Action: Added, Object: ObjectDataset, Dataset: n.ID(), New: n.Kind})
		default:
			r.compareDataset(o, n)
		}
	}
	return r
}

func (r *Report) add(c Change) { r.Changes = append(r.Changes, c) }

func (r *Report) compareDataset(o, n metascan.Dataset) {
	id := n.ID()
	if o.Kind != n.Kind {
		r.add(Change{Action: Modified, Object: ObjectDataset, Dataset: id, Attribute: "kind", Old: o.Kind, New: n.Kind, Breaking: true})
	}
	if o.Description != n.Description {
		r.add(Change{Action: Modified, Object: ObjectDataset, Dataset: id, Attribute: "description", Old: o.Description, New: n.Description})
	}
	r.compareFields(id, o, n)
	if !slices.Equal(o.PrimaryKey, n.PrimaryKey) {
		c := Change{Object: ObjectPrimaryKey, Dataset: id, Old: list(o.PrimaryKey), New: list(n.PrimaryKey), Breaking: true}
		switch {
		case len(o.PrimaryKey) == 0:
			c.Action = Added
		case len(n.PrimaryKey) == 0:
			c.Action = Removed
		default:
			c.Action = Modified
		}
		r.add(c)
	}
	r.compareForeignKeys(id, o.ForeignKeys, n.ForeignKeys)
	r.compareIndexes(id, o.Indexes, n.Indexes)
	r.compareTopic(id, o.Topic, n.Topic)
	r.compareMap(id, ObjectProperty, o.Properties, n.Properties)
}

func (r *Report) compareFields(id string, o, n metascan.Dataset) {
	for _, of := range o.Fields {
		if _, ok := n.Field(of.Name); !ok {
			r.add(Change{Action: Removed, Object: ObjectField, Dataset: id, Name: of.Name, Old: of.Type, Breaking: true})
		}
	}
	for _, nf := range n.Fields {
		of, ok := o.Field(nf.Name)
		if !ok {
			required := !nf.Nullable && nf.Default == nil && n.Kind == metascan.KindTable
			r.add(Change{Action: Added, Object: ObjectField, Dataset: id, Name: nf.Name, New: describeField(nf), Breaking: required})
			continue
		}
		field := func(attr, ov, nv string, breaking bool) {
			r.add(Change{Action: Modified, Object: ObjectField, Dataset: id, Name: nf.Name, Attribute: attr, Old: ov, New: nv, Breaking: breaking})
		}
		if of.Type != nf.Type {
			field("type", of.Type, nf.Type, true)
		}
		if of.Nullable != nf.Nullable {
			field("nullable", strconv.FormatBool(of.Nullable), strconv.FormatBool(nf.Nullable), !nf.Nullable)
		}
		if !equalPtr(of.Default, nf.Default) {
			// Dropping the default of a NOT NULL column breaks writers that relied on it.
			field("default", deref(of.Default), deref(nf.Default), nf.Default == nil && !nf.Nullable)
		}
		if of.Description != nf.Description {
			field("description", of.Description, nf.Description, false)
		}
	}
}

func (r *Report) compareForeignKeys(id string, o, n []metascan.ForeignKey) {
	om := byName(o, func(fk metascan.ForeignKey) string { return fk.Name })
	nm := byName(n, func(fk metascan.ForeignKey) string { return fk.Name })
	for _, name := range sortedNames(om, nm) {
		of, inOld := om[name]
		nf, inNew := nm[name]
		switch {
		case !inNew:
			r.add(Change{Action: Removed, Object: ObjectForeignKey, Dataset: id, Name: name, Old: describeFK(of)})
		case !inOld:
			r.add(Change{Action: Added, Object: ObjectForeignKey, Dataset: id, Name: name, New: describeFK(nf), Breaking: true})
		case describeFK(of) != describeFK(nf):
			r.add(Change{Action: Modified, Object: ObjectForeignKey, Dataset: id, Name: name, Old: describeFK(of), New: describeFK(nf), Breaking: true})
		}
	}
}

func (r *Report) compareIndexes(id string, o, n []metascan.Index) {
	om := byName(o, func(ix metascan.Index) string { return ix.Name })
	nm := byName(n, func(ix metascan.Index) string { return ix.Name })
	for _, name := range sortedNames(om, nm) {
		oi, inOld := om[name]
		ni, inNew := nm[name]
		switch {
		case !inNew:
			r.add(Change{Action: Removed, Object: ObjectIndex, Dataset: id, Name: name, Old: describeIndex(oi)})
		case !inOld:
			r.add(Change{Action: Added, Object: ObjectIndex, Dataset: id, Name: name, New: describeIndex(ni), Breaking: ni.Unique})
		case describeIndex(oi) != describeIndex(ni):
			r.add(Change{Action: Modified, Object: ObjectIndex, Dataset: id, Name: name, Old: describeIndex(oi), New: describeIndex(ni), Breaking: ni.Unique})
		}
	}
}

func (r *Report) compareTopic(id string, o, n *metascan.Topic) {
	if o == nil && n == nil {
		return
	}
	var ot, nt metascan.Topic
	if o != nil {
		ot = *o
	}
	if n != nil {
		nt = *n
	}
	if ot.Partitions != nt.Partitions {
		r.add(Change{Action: Modified, Object: ObjectTopic, Dataset: id, Attribute: "partitions", Old: strconv.Itoa(ot.Partitions), New: strconv.Itoa(nt.Partitions)})
	}
	if ot.ReplicationFactor != nt.ReplicationFactor {
		r.add(Change{Action: Modified, Object: ObjectTopic, Dataset: id, Attribute: "replication_factor", Old: strconv.Itoa(ot.ReplicationFactor), New: strconv.Itoa(nt.ReplicationFactor)})
	}
	r.compareMap(id, ObjectConfig, ot.Configs, nt.Configs)
}

func (r *Report) compareMap(id string, obj Object, o, n map[string]string) {
	for _, k := range sortedNames(o, n) {
		ov, inOld := o[k]
		nv, inNew := n[k]
		switch {
		case !inNew:
			r.add(Change{Action: Removed, Object: obj, Dataset: id, Name: k, Old: ov})
		case !inOld:
			r.add(Change{Action: Added, Object: obj, Dataset: id, Name: k, New: nv})
		case ov != nv:
			r.add(Change{Action: Modified, Object: obj, Dataset: id, Name: k, Old: ov, New: nv})
		}
	}
}

func index(ds []metascan.Dataset) map[key]metascan.Dataset {
	m := make(map[key]metascan.Dataset, len(ds))
	for _, d := range ds {
		m[key{d.Namespace, d.Name}] = d
	}
	return m
}

func sortedKeys(a, b map[key]metascan.Dataset) []key {
	ks := slices.Collect(maps.Keys(a))
	for k := range b {
		if _, ok := a[k]; !ok {
			ks = append(ks, k)
		}
	}
	slices.SortFunc(ks, func(x, y key) int { return cmp.Or(cmp.Compare(x.ns, y.ns), cmp.Compare(x.name, y.name)) })
	return ks
}

func byName[T any](items []T, name func(T) string) map[string]T {
	m := make(map[string]T, len(items))
	for _, it := range items {
		m[name(it)] = it
	}
	return m
}

func sortedNames[V any](a, b map[string]V) []string {
	ks := slices.Collect(maps.Keys(a))
	for k := range b {
		if _, ok := a[k]; !ok {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	return ks
}

func describeField(f metascan.Field) string {
	s := f.Type
	if !f.Nullable {
		s += " not null"
	}
	if f.Default != nil {
		s += " default " + *f.Default
	}
	return s
}

func describeFK(fk metascan.ForeignKey) string {
	return fmt.Sprintf("(%s) -> %s(%s)", list(fk.Columns), fk.ReferencedDataset, list(fk.ReferencedColumns))
}

func describeIndex(ix metascan.Index) string {
	var b strings.Builder
	if ix.Unique {
		b.WriteString("unique ")
	}
	if ix.Method != "" {
		b.WriteString(ix.Method + " ")
	}
	b.WriteString("(" + list(ix.Columns) + ")")
	if ix.Predicate != "" {
		b.WriteString(" where " + ix.Predicate)
	}
	return b.String()
}

func list(s []string) string { return strings.Join(s, ", ") }

func equalPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
