//go:build integration

package kafka

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

func brokerConfigValue(t *testing.T, ctx context.Context, admin *kadm.Client, key string) string {
	t.Helper()
	meta, err := admin.Metadata(ctx)
	if err != nil {
		t.Fatalf("Metadata: %v", err)
	}
	configs, err := admin.DescribeBrokerConfigs(ctx, meta.Controller)
	if err != nil {
		t.Fatalf("DescribeBrokerConfigs: %v", err)
	}
	for _, res := range configs {
		if res.Err != nil {
			t.Fatalf("broker config resource: %v", res.Err)
		}
		for _, cfg := range res.Configs {
			if cfg.Key == key {
				return cfg.MaybeValue()
			}
		}
	}
	t.Fatalf("broker config missing %s", key)
	return ""
}

func TestOpenRejectsSessionTimeoutBelowBrokerMinimum(t *testing.T) {
	requireBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaEndpoint))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(client.Close)
	raw := brokerConfigValue(t, ctx, kadm.NewClient(client), "group.min.session.timeout.ms")
	minMS, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || minMS <= 0 {
		t.Fatalf("group.min.session.timeout.ms = %q: %v", raw, err)
	}
	minimum := time.Duration(minMS) * time.Millisecond
	configured := minimum - time.Millisecond

	opened, err := (Driver{}).Open(ctx, driver.Config{
		Endpoints:     []string{kafkaEndpoint},
		DriverOptions: map[string]string{"kafka.sessionTimeout": configured.String()},
	})
	if err == nil {
		_ = opened.Close(context.Background())
		t.Fatalf("Open accepted %s below broker minimum %s", configured, minimum)
	}
	requireClassified(t, err, driver.KindFatal)
	for _, want := range []string{"kafka.sessionTimeout", configured.String(), "group.min.session.timeout.ms", minimum.String()} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Open error = %v, want %q", err, want)
		}
	}
}
