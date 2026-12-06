package kafka_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	"github.com/invincible2511/metascan/kafka"
)

// testBrokers returns a real broker to test against: the comma-separated
// list in METASCAN_TEST_KAFKA_BROKERS, or a throwaway container when Docker
// is available. Otherwise the test is skipped.
func testBrokers(ctx context.Context, t *testing.T) []string {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test skipped in -short mode")
	}
	if v := os.Getenv("METASCAN_TEST_KAFKA_BROKERS"); v != "" {
		return strings.Split(v, ",")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)
	ctr, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	brokers, err := ctr.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return brokers
}

// TestExtractBroker checks the connector against a real broker, which
// reports config sources and internal topics the way production clusters do.
// It expects the topics "orders" and "payments" not to exist yet.
func TestExtractBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	brokers := testBrokers(ctx, t)
	createTopics(ctx, t, brokers)

	cat, err := (&kafka.Connector{Brokers: brokers}).Extract(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkTopics(t, cat)
	for _, d := range cat.Datasets {
		if strings.HasPrefix(d.Name, "__") {
			t.Errorf("internal topic %q extracted without IncludeInternal", d.Name)
		}
	}
	if cat.Source.Name == "" {
		t.Error("cluster ID missing from source name")
	}
}
