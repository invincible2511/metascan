package kafka_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/invincible2511/metascan"
	"github.com/invincible2511/metascan/kafka"
)

// createTopics creates two topics, one with a topic-level config override.
func createTopics(ctx context.Context, t *testing.T, brokers []string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	if _, err := adm.CreateTopic(ctx, 3, 1, map[string]*string{"retention.ms": kadm.StringPtr("3600000")}, "orders"); err != nil {
		t.Fatalf("create orders: %v", err)
	}
	if _, err := adm.CreateTopic(ctx, 1, 1, nil, "payments"); err != nil {
		t.Fatalf("create payments: %v", err)
	}
	// Real brokers propagate new topics to metadata asynchronously.
	for {
		topics, err := adm.ListTopics(ctx, "orders", "payments")
		if err == nil && topics.Error() == nil && len(topics["orders"].Partitions) == 3 && len(topics["payments"].Partitions) == 1 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("topics not visible in metadata: %v", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// checkTopics asserts the layout created by createTopics.
func checkTopics(t *testing.T, cat metascan.Catalog) {
	t.Helper()
	if cat.Source.Type != "kafka" || cat.SchemaVersion != metascan.SchemaVersion {
		t.Errorf("unexpected header: %+v", cat)
	}
	orders, ok := cat.Dataset("", "orders")
	if !ok {
		t.Fatalf("orders topic missing: %+v", cat.Datasets)
	}
	if orders.Kind != metascan.KindTopic || orders.Topic == nil {
		t.Fatalf("orders = %+v", orders)
	}
	if orders.Topic.Partitions != 3 || orders.Topic.ReplicationFactor != 1 {
		t.Errorf("orders layout = %+v", orders.Topic)
	}
	if got := orders.Topic.Configs["retention.ms"]; got != "3600000" {
		t.Errorf("orders retention.ms = %q, want 3600000 (configs: %v)", got, orders.Topic.Configs)
	}
	payments, ok := cat.Dataset("", "payments")
	if !ok {
		t.Fatal("payments topic missing")
	}
	if payments.Topic.Partitions != 1 {
		t.Errorf("payments partitions = %d", payments.Topic.Partitions)
	}
	if len(payments.Topic.Configs) != 0 {
		t.Errorf("payments has no overrides, got configs %v", payments.Topic.Configs)
	}
	if err := cat.Validate(); err != nil {
		t.Error(err)
	}
}

// TestExtractFake runs against kfake, franz-go's in-process Kafka
// implementation, so it needs neither Docker nor a broker.
func TestExtractFake(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	brokers := cluster.ListenAddrs()
	createTopics(ctx, t, brokers)

	c := &kafka.Connector{Brokers: brokers}
	cat, err := c.Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkTopics(t, cat)

	all, err := (&kafka.Connector{Brokers: brokers, AllConfigs: true}).Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payments, _ := all.Dataset("", "payments")
	if len(payments.Topic.Configs) == 0 {
		t.Error("AllConfigs should include default configs")
	}
}

func TestExtractNoBrokers(t *testing.T) {
	if _, err := (&kafka.Connector{}).Extract(context.Background()); err == nil {
		t.Fatal("expected error without brokers")
	}
}
