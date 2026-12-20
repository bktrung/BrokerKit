// Package driverutil provides small helpers shared by broker driver implementations.
package driverutil

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"github.com/bktrung/brokerkit/driver"
)

// ValidateTLSConfig rejects a partial client certificate pair.
// Endpoint-specific policy checks (such as InsecureSkipVerify) remain with each driver.
func ValidateTLSConfig(cfg *driver.TLSConfig) error {
	if cfg == nil {
		return nil
	}
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return errors.New("TLS client certificate and key files must both be set")
	}
	return nil
}

// BuildTLSConfig constructs a *tls.Config from cfg, prefixing returned errors with errPrefix when non-empty.
func BuildTLSConfig(cfg *driver.TLSConfig, errPrefix string) (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}
	prefix := ""
	if errPrefix != "" {
		prefix = errPrefix + ": "
	}
	if err := ValidateTLSConfig(cfg); err != nil {
		return nil, fmt.Errorf("%s%w", prefix, err)
	}
	config := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify, ServerName: cfg.ServerName} //nolint:gosec // explicitly controlled by the driver config
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("%sread TLS CA file: %w", prefix, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%sTLS CA file contains no certificates", prefix)
		}
		config.RootCAs = pool
	}
	if cfg.CertFile == "" && cfg.KeyFile == "" {
		return config, nil
	}
	certificate, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("%sload TLS client certificate: %w", prefix, err)
	}
	config.Certificates = []tls.Certificate{certificate}
	return config, nil
}
