package brokerkit

import (
	"fmt"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/bktrung/brokerkit/driver"
)

// BrokerConfig configures how a Client connects to a selected broker driver.
// DriverOptions contains validated broker-specific settings with dotted keys.
type BrokerConfig struct {
	Driver               string
	Endpoints            []string
	ConnectTimeout       time.Duration
	MaxReconnectAttempts int
	// DefaultPrefetch is the fallback total admission cap for subscriptions
	// without a positive prefetch override. Zero selects automatic sizing from
	// each subscription's resolved lane capacities.
	DefaultPrefetch int
	TLS             driver.TLSConfig
	SASL            driver.SASLConfig
	DriverOptions   map[string]string
}

// requireKnownNestedKeys checks the mapping under key. Decoding into a struct
// ignores unknown fields, so a misspelled "enabled" would leave TLS off.
func requireKnownNestedKeys(node *yaml.Node, key string, keys ...string) error {
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value != key {
			continue
		}
		value := node.Content[i+1]
		if value.Kind == yaml.AliasNode {
			value = value.Alias
		}
		if value.Tag == "!!null" {
			return nil
		}
		if err := requireKnownKeys(value, keys...); err != nil {
			return fmt.Errorf("broker.%s: %w", key, err)
		}
	}
	return nil
}

func decodeBroker(node *yaml.Node, dst *BrokerConfig) error {
	if err := requireKnownKeys(node, "driver", "endpoints", "connectTimeout", "maxReconnectAttempts", "defaultPrefetch", "tls", "sasl", "kafka", "rabbitmq"); err != nil {
		return err
	}
	if err := requireKnownNestedKeys(node, "tls", "enabled", "caFile", "certFile", "keyFile", "serverName", "insecureSkipVerify"); err != nil {
		return err
	}
	if err := requireKnownNestedKeys(node, "sasl", "mechanism", "username", "password"); err != nil {
		return err
	}
	raw := struct {
		Driver               string        `yaml:"driver"`
		Endpoints            []string      `yaml:"endpoints"`
		ConnectTimeout       time.Duration `yaml:"connectTimeout"`
		MaxReconnectAttempts int           `yaml:"maxReconnectAttempts"`
		DefaultPrefetch      int           `yaml:"defaultPrefetch"`
		TLS                  struct {
			Enabled            bool   `yaml:"enabled"`
			CAFile             string `yaml:"caFile"`
			CertFile           string `yaml:"certFile"`
			KeyFile            string `yaml:"keyFile"`
			ServerName         string `yaml:"serverName"`
			InsecureSkipVerify bool   `yaml:"insecureSkipVerify"`
		} `yaml:"tls"`
		SASL struct {
			Mechanism string `yaml:"mechanism"`
			Username  string `yaml:"username"`
			Password  string `yaml:"password"`
		} `yaml:"sasl"`
		Kafka    map[string]string `yaml:"kafka"`
		RabbitMQ map[string]string `yaml:"rabbitmq"`
	}{
		Driver: dst.Driver, Endpoints: dst.Endpoints, ConnectTimeout: dst.ConnectTimeout,
		MaxReconnectAttempts: dst.MaxReconnectAttempts, DefaultPrefetch: dst.DefaultPrefetch,
		Kafka: optionSubset(dst.DriverOptions, "kafka."), RabbitMQ: optionSubset(dst.DriverOptions, "rabbitmq."),
	}
	raw.TLS.Enabled, raw.TLS.CAFile, raw.TLS.CertFile, raw.TLS.KeyFile, raw.TLS.ServerName, raw.TLS.InsecureSkipVerify =
		dst.TLS.Enabled, dst.TLS.CAFile, dst.TLS.CertFile, dst.TLS.KeyFile, dst.TLS.ServerName, dst.TLS.InsecureSkipVerify
	raw.SASL.Mechanism, raw.SASL.Username, raw.SASL.Password = dst.SASL.Mechanism, dst.SASL.Username, dst.SASL.Password
	if err := node.Decode(&raw); err != nil {
		return err
	}
	// Driver option keys are validated in validateConfig so Go-built configs
	// and YAML files enforce the same rule.
	options := make(map[string]string, len(raw.Kafka)+len(raw.RabbitMQ))
	for key, option := range raw.Kafka {
		options["kafka."+key] = option
	}
	for key, option := range raw.RabbitMQ {
		options["rabbitmq."+key] = option
	}
	*dst = BrokerConfig{
		Driver: raw.Driver, Endpoints: raw.Endpoints, ConnectTimeout: raw.ConnectTimeout,
		MaxReconnectAttempts: raw.MaxReconnectAttempts, DefaultPrefetch: raw.DefaultPrefetch,
		TLS:           driver.TLSConfig(raw.TLS),
		SASL:          driver.SASLConfig(raw.SASL),
		DriverOptions: options,
	}
	return nil
}

func optionSubset(options map[string]string, prefix string) map[string]string {
	result := make(map[string]string)
	for key, value := range options {
		if name, ok := strings.CutPrefix(key, prefix); ok {
			result[name] = value
		}
	}
	return result
}

// validateOptionKeys rejects any driver option whose prefix does not match
// driver or, for a built-in driver, whose key it does not recognize. A custom
// driver checks its own key names in Open.
func validateOptionKeys(options map[string]string, driver string) error {
	for key := range options {
		name, prefixed := strings.CutPrefix(key, driver+".")
		if prefixed && driverReadsOption(driver, name) {
			continue
		}
		return fmt.Errorf("brokerkit: unknown broker.%s", key)
	}
	return nil
}

func driverReadsOption(driver, name string) bool {
	switch driver {
	case "kafka":
		return validKafkaOption(name)
	case "rabbitmq":
		return validRabbitMQOption(name)
	case "inmem":
		return false
	}
	return name != ""
}

func validKafkaOption(key string) bool {
	switch key {
	case "compression", "batchLinger", "fetchMaxBytes", "fetchMaxWait", "sessionTimeout", "rebalanceTimeout", "staticMembership", "balancer", "maxExpectedInstances":
		return true
	}
	return false
}

func validRabbitMQOption(key string) bool {
	switch key {
	case "vhost", "queueType", "consumerTimeout", "managementPort", "trustBrokerTimestamp", "brokerPrefetch":
		return true
	}
	return false
}
