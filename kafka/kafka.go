// Package kafka extracts topics, partition counts, replication factors and
// topic-level configuration from a Kafka cluster.
//
// Kafka does not store record schemas, so datasets produced here have no
// fields. Schema registry support is out of scope for this package.
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/invincible2511/metascan"
)

// Connector reads topic metadata through the Kafka admin API.
type Connector struct {
	// Brokers is the list of seed brokers, as host:port.
	Brokers []string
	// IncludeInternal also extracts internal topics such as __consumer_offsets.
	IncludeInternal bool
	// AllConfigs records every topic config, including broker and static
	// defaults. By default only configs set on the topic itself are kept,
	// which is what usually matters for drift.
	AllConfigs bool
	// Options are passed to the underlying franz-go client, for example to
	// configure TLS or SASL.
	Options []kgo.Opt
}

// Name implements metascan.Connector.
func (c *Connector) Name() string { return "kafka" }

// Extract implements metascan.Connector.
func (c *Connector) Extract(ctx context.Context) (metascan.Catalog, error) {
	if len(c.Brokers) == 0 {
		return metascan.Catalog{}, errors.New("kafka: no brokers configured")
	}
	opts := append([]kgo.Opt{kgo.SeedBrokers(c.Brokers...)}, c.Options...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return metascan.Catalog{}, fmt.Errorf("kafka: client: %w", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	meta, err := adm.Metadata(ctx)
	if err != nil {
		return metascan.Catalog{}, fmt.Errorf("kafka: metadata: %w", err)
	}
	topics := meta.Topics
	if !c.IncludeInternal {
		topics.FilterInternal()
	}
	if err := topics.Error(); err != nil {
		return metascan.Catalog{}, fmt.Errorf("kafka: list topics: %w", err)
	}

	cat := metascan.New(c.Name())
	cat.Source.Name = meta.Cluster
	names := topics.Names()
	if len(names) == 0 {
		return cat, nil
	}

	configs, err := adm.DescribeTopicConfigs(ctx, names...)
	if err != nil {
		return metascan.Catalog{}, fmt.Errorf("kafka: describe configs: %w", err)
	}
	byTopic := make(map[string]map[string]string, len(configs))
	for _, rc := range configs {
		if rc.Err != nil {
			return metascan.Catalog{}, fmt.Errorf("kafka: describe configs for %q: %w", rc.Name, rc.Err)
		}
		byTopic[rc.Name] = c.keepConfigs(rc.Configs)
	}

	for _, name := range names {
		td := topics[name]
		t := &metascan.Topic{
			Partitions:        len(td.Partitions),
			ReplicationFactor: replicationFactor(td.Partitions),
			Configs:           byTopic[name],
		}
		cat.Datasets = append(cat.Datasets, metascan.Dataset{Name: name, Kind: metascan.KindTopic, Topic: t})
	}
	cat.Sort()
	return cat, nil
}

func (c *Connector) keepConfigs(cfgs []kadm.Config) map[string]string {
	out := map[string]string{}
	for _, cfg := range cfgs {
		if cfg.Sensitive || cfg.Value == nil {
			continue
		}
		if !c.AllConfigs && cfg.Source != kmsg.ConfigSourceDynamicTopicConfig {
			continue
		}
		out[cfg.Key] = *cfg.Value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// replicationFactor returns the largest replica set across partitions; it is
// normally the same for every partition.
func replicationFactor(ps kadm.PartitionDetails) int {
	rf := 0
	for _, p := range ps {
		rf = max(rf, len(p.Replicas))
	}
	return rf
}
