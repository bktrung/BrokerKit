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

func brokerFields(broker *BrokerConfig) yamlFields {
	// Driver option keys are validated in validateConfig so Go-built configs
	// and YAML files enforce the same rule.
	broker.DriverOptions = make(map[string]string)
	options := func(prefix string) func(*yaml.Node) error {
		return func(node *yaml.Node) error {
			var raw map[string]string
			if err := node.Decode(&raw); err != nil {
				return err
			}
			for key, value := range raw {
				broker.DriverOptions[prefix+key] = value
			}
			return nil
		}
	}
	return yamlFields{
		"driver":               yamlValue(&broker.Driver),
		"endpoints":            yamlValue(&broker.Endpoints),
		"connectTimeout":       yamlValue(&broker.ConnectTimeout),
		"maxReconnectAttempts": yamlValue(&broker.MaxReconnectAttempts),
		"defaultPrefetch":      yamlValue(&broker.DefaultPrefetch),
		"tls": yamlFields{
			"enabled":            yamlValue(&broker.TLS.Enabled),
			"caFile":             yamlValue(&broker.TLS.CAFile),
			"certFile":           yamlValue(&broker.TLS.CertFile),
			"keyFile":            yamlValue(&broker.TLS.KeyFile),
			"serverName":         yamlValue(&broker.TLS.ServerName),
			"insecureSkipVerify": yamlValue(&broker.TLS.InsecureSkipVerify),
		}.blockAt("broker.tls"),
		"sasl": yamlFields{
			"mechanism": yamlValue(&broker.SASL.Mechanism),
			"username":  yamlValue(&broker.SASL.Username),
			"password":  yamlValue(&broker.SASL.Password),
		}.blockAt("broker.sasl"),
		"kafka":    options("kafka."),
		"rabbitmq": options("rabbitmq."),
	}
}

// validateOptionKeys rejects any driver option whose prefix does not match
// driver or, for a built-in driver, whose key it does not recognize. A custom
// driver checks its own key names in Open. No reader would ever look at such a
// key, so accepting it would leave the driver on a default nobody chose.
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
	case "compression", "batchLinger", "fetchMaxBytes", "fetchMaxWait", "maxUncommittedSpan", "sessionTimeout", "rebalanceTimeout", "staticMembership", "balancer", "maxExpectedInstances":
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
