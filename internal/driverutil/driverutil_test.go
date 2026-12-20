package driverutil

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

func TestValidateTLSConfig(t *testing.T) {
	require.NoError(t, ValidateTLSConfig(nil))
	require.NoError(t, ValidateTLSConfig(&driver.TLSConfig{}))
	require.NoError(t, ValidateTLSConfig(&driver.TLSConfig{CertFile: "cert.pem", KeyFile: "key.pem"}))
	require.Error(t, ValidateTLSConfig(&driver.TLSConfig{CertFile: "cert.pem"}))
	require.Error(t, ValidateTLSConfig(&driver.TLSConfig{KeyFile: "key.pem"}))
}

func TestBuildTLSConfig(t *testing.T) {
	cfg, err := BuildTLSConfig(nil, "kafka")
	require.NoError(t, err)
	require.Nil(t, cfg)

	cfg, err = BuildTLSConfig(&driver.TLSConfig{
		InsecureSkipVerify: true,
		ServerName:         "broker.alias.example",
	}, "kafka")
	require.NoError(t, err)
	require.True(t, cfg.InsecureSkipVerify)
	require.Equal(t, "broker.alias.example", cfg.ServerName)
	require.Nil(t, cfg.RootCAs)
	require.Empty(t, cfg.Certificates)

	_, err = BuildTLSConfig(&driver.TLSConfig{CertFile: "only-cert.pem"}, "kafka")
	require.ErrorContains(t, err, "kafka: TLS client certificate and key files must both be set")

	dir := t.TempDir()
	_, err = BuildTLSConfig(&driver.TLSConfig{CAFile: filepath.Join(dir, "missing.pem")}, "rabbitmq")
	require.ErrorContains(t, err, "rabbitmq: read TLS CA file:")

	emptyCA := filepath.Join(dir, "empty.pem")
	require.NoError(t, os.WriteFile(emptyCA, []byte("not a cert"), 0o600))
	_, err = BuildTLSConfig(&driver.TLSConfig{CAFile: emptyCA}, "kafka")
	require.EqualError(t, err, "kafka: TLS CA file contains no certificates")

	_, err = BuildTLSConfig(&driver.TLSConfig{CAFile: emptyCA}, "")
	require.EqualError(t, err, "TLS CA file contains no certificates")

	certPath, keyPath := writeSelfSignedCertPair(t, dir)
	cfg, err = BuildTLSConfig(&driver.TLSConfig{
		CAFile:   certPath,
		CertFile: certPath,
		KeyFile:  keyPath,
	}, "kafka")
	require.NoError(t, err)
	require.NotNil(t, cfg.RootCAs)
	require.Len(t, cfg.Certificates, 1)

	badKey := filepath.Join(dir, "bad.key")
	require.NoError(t, os.WriteFile(badKey, []byte("bad key"), 0o600))
	_, err = BuildTLSConfig(&driver.TLSConfig{
		CertFile: certPath,
		KeyFile:  badKey,
	}, "rabbitmq")
	require.ErrorContains(t, err, "rabbitmq: load TLS client certificate:")
}

func TestIsLoopbackHost(t *testing.T) {
	cases := []struct {
		host string
		want bool
	}{
		{"localhost", true},
		{"127.0.0.1", true},
		{"127.0.0.2", true},
		{"::1", true},
		{"", false},
		{"localhost.attacker.example", false},
		{"127.0.0.1.attacker.com", false},
		{"broker.example.com", false},
		{"10.0.0.1", false},
		{"[::1]", false},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, IsLoopbackHost(tc.host), "host=%q", tc.host)
	}
}

func TestIsTestEndpoint(t *testing.T) {
	require.False(t, IsTestEndpoint(nil, IsLoopbackHost))
	require.False(t, IsTestEndpoint([]string{}, IsLoopbackHost))
	require.False(t, IsTestEndpoint([]string{"localhost"}, nil))
	require.True(t, IsTestEndpoint([]string{"localhost", "127.0.0.1", "::1"}, IsLoopbackHost))
	require.False(t, IsTestEndpoint([]string{"localhost", "broker.example.com"}, IsLoopbackHost))

	hostPortLoopback := func(ep string) bool {
		host, _, err := net.SplitHostPort(ep)
		return err == nil && IsLoopbackHost(host)
	}
	require.True(t, IsTestEndpoint([]string{"localhost:9092", "127.0.0.1:9092", "[::1]:9092"}, hostPortLoopback))
	require.False(t, IsTestEndpoint([]string{"localhost:9092", "remote:9092"}, hostPortLoopback))
}

func TestWaitRetry(t *testing.T) {
	require.NoError(t, WaitRetry(context.Background(), 5*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, WaitRetry(ctx, time.Second), context.Canceled)

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, WaitRetry(ctx, time.Second), context.DeadlineExceeded)
}

func TestMatchesScope(t *testing.T) {
	require.True(t, MatchesScope("orders.created", []string{"billing.", "orders."}))
	require.False(t, MatchesScope("inventory.updated", []string{"billing.", "orders."}))
	require.False(t, MatchesScope("orders.created", nil))
	require.True(t, MatchesScope("orders", []string{"orders"}))
}

func TestCopyBrokerInfo(t *testing.T) {
	empty := CopyBrokerInfo(driver.BrokerInfo{Kind: "kafka"})
	require.Equal(t, "kafka", empty.Kind)
	require.Nil(t, empty.Nodes)
	require.Nil(t, empty.Extra)

	orig := driver.BrokerInfo{
		Kind:    "rabbitmq",
		Version: "3.13",
		Nodes:   []string{"a", "b"},
		Extra:   map[string]string{"cluster": "c1"},
	}
	cloned := CopyBrokerInfo(orig)
	require.Equal(t, orig, cloned)

	cloned.Nodes[0] = "z"
	cloned.Extra["cluster"] = "changed"
	cloned.Extra["added"] = "yes"
	require.Equal(t, "a", orig.Nodes[0])
	require.Equal(t, "c1", orig.Extra["cluster"])
	require.NotContains(t, orig.Extra, "added")
}

func writeSelfSignedCertPair(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	return certPath, keyPath
}
