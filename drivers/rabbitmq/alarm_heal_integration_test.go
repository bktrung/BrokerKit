//go:build integration

package rabbitmq

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

type rabbitMQStatus struct {
	Alarms []struct {
		Resource string `json:"resource"`
	} `json:"alarms"`
	MemoryWatermark struct {
		Relative *float64 `json:"relative"`
	} `json:"vm_memory_high_watermark_setting"`
}

func TestMain(m *testing.M) {
	if container := os.Getenv(alarmContainerEnv); container != "" {
		healed, err := healDirtyAlarm(container)
		if err != nil {
			_, _ = os.Stderr.WriteString("RabbitMQ fixture heal failed: " + err.Error() + "\n")
			os.Exit(1)
		}
		if healed {
			_, _ = os.Stderr.WriteString("RabbitMQ fixture heal: cleared memory alarm left by a previous killed run\n")
		}
	}
	os.Exit(m.Run())
}

func readRabbitMQStatus(container string) (rabbitMQStatus, error) {
	output, err := rabbitmqctl(container, "status", "--formatter", "json")
	if err != nil {
		return rabbitMQStatus{}, err
	}
	var status rabbitMQStatus
	if err := json.Unmarshal([]byte(output), &status); err != nil {
		return rabbitMQStatus{}, fmt.Errorf("decode RabbitMQ status: %w", err)
	}
	if status.MemoryWatermark.Relative == nil {
		return rabbitMQStatus{}, fmt.Errorf("RabbitMQ status has no relative memory watermark")
	}
	return status, nil
}

func configuredMemoryWatermark(container string) (string, error) {
	output, err := rabbitmqctl(container, "eval", "application:get_env(rabbit, vm_memory_high_watermark).")
	if err != nil {
		return "", err
	}
	value := strings.TrimSpace(output)
	if !strings.HasPrefix(value, "{ok,") || !strings.HasSuffix(value, "}") {
		return "", fmt.Errorf("unexpected RabbitMQ memory watermark setting %q", value)
	}
	value = strings.TrimSuffix(strings.TrimPrefix(value, "{ok,"), "}")
	if _, err := strconv.ParseFloat(value, 64); err != nil {
		return "", fmt.Errorf("parse RabbitMQ memory watermark setting %q: %w", value, err)
	}
	return value, nil
}

func healDirtyAlarm(container string) (bool, error) {
	status, err := readRabbitMQStatus(container)
	if err != nil {
		return false, err
	}
	alarmValue, err := strconv.ParseFloat(alarmWatermark, 64)
	if err != nil {
		return false, fmt.Errorf("parse RabbitMQ alarm watermark %q: %w", alarmWatermark, err)
	}
	if *status.MemoryWatermark.Relative != alarmValue {
		return false, nil
	}
	configured, err := configuredMemoryWatermark(container)
	if err != nil {
		return false, err
	}
	configuredValue, err := strconv.ParseFloat(configured, 64)
	if err != nil {
		return false, err
	}
	if configuredValue == alarmValue {
		return false, fmt.Errorf("configured RabbitMQ memory watermark is the alarm watermark")
	}
	_, err = rabbitmqctl(container, "set_vm_memory_high_watermark", configured)
	return err == nil, err
}
