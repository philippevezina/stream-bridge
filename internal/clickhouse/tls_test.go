package clickhouse

import (
	"crypto/tls"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/philippevezina/stream-bridge/internal/config"
)

// writeServerCertPEM writes the httptest server's self-signed certificate to a
// PEM file and returns its path. httptest certificates cover "example.com" and
// 127.0.0.1.
func writeServerCertPEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write CA file: %v", err)
	}
	return path
}

func TestBuildTLSConfigInlineCACertWithoutCertificates(t *testing.T) {
	_, err := buildTLSConfig(&config.ClickHouseConfig{EnableSSL: true, CACert: "not a certificate"})
	if err == nil || err.Error() != "clickhouse.ca_cert contains no PEM certificates" {
		t.Fatalf("expected no-certificates error, got %v", err)
	}
}

func TestBuildTLSConfigWithoutCAFile(t *testing.T) {
	tlsConfig, err := buildTLSConfig(&config.ClickHouseConfig{EnableSSL: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tlsConfig.RootCAs != nil {
		t.Error("RootCAs should be nil (system roots) when ca_file is empty")
	}
	if tlsConfig.InsecureSkipVerify {
		t.Error("InsecureSkipVerify must be false")
	}
	if tlsConfig.ServerName != "" {
		t.Errorf("ServerName = %q, want empty", tlsConfig.ServerName)
	}
}

func TestBuildTLSConfigMissingCAFile(t *testing.T) {
	_, err := buildTLSConfig(&config.ClickHouseConfig{
		EnableSSL: true,
		CAFile:    filepath.Join(t.TempDir(), "missing.pem"),
	})
	if err == nil || !strings.Contains(err.Error(), "failed to read clickhouse.ca_file") {
		t.Fatalf("expected read error, got %v", err)
	}
}

func TestBuildTLSConfigCAFileWithoutCertificates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "empty.pem")
	if err := os.WriteFile(path, []byte("not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := buildTLSConfig(&config.ClickHouseConfig{EnableSSL: true, CAFile: path})
	if err == nil || !strings.Contains(err.Error(), "contains no PEM certificates") {
		t.Fatalf("expected no-certificates error, got %v", err)
	}
}

// TestBuildTLSConfigHandshake checks that a server whose certificate is only in
// ca_file is trusted, that server_name is used for verification, and that a
// wrong server_name is rejected.
func TestBuildTLSConfigHandshake(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	caFile := writeServerCertPEM(t, srv)
	addr := srv.Listener.Addr().String()

	dial := func(cfg *config.ClickHouseConfig) error {
		tlsConfig, err := buildTLSConfig(cfg)
		if err != nil {
			t.Fatalf("buildTLSConfig: %v", err)
		}
		conn, err := tls.Dial("tcp", addr, tlsConfig)
		if err != nil {
			return err
		}
		return conn.Close()
	}

	t.Run("without ca_file the server is untrusted", func(t *testing.T) {
		if err := dial(&config.ClickHouseConfig{EnableSSL: true, ServerName: "example.com"}); err == nil {
			t.Fatal("expected certificate verification to fail")
		}
	})

	t.Run("ca_file and matching server_name succeed", func(t *testing.T) {
		if err := dial(&config.ClickHouseConfig{EnableSSL: true, CAFile: caFile, ServerName: "example.com"}); err != nil {
			t.Fatalf("handshake failed: %v", err)
		}
	})

	t.Run("inline ca_cert and matching server_name succeed", func(t *testing.T) {
		pemData, err := os.ReadFile(caFile)
		if err != nil {
			t.Fatal(err)
		}
		if err := dial(&config.ClickHouseConfig{EnableSSL: true, CACert: string(pemData), ServerName: "example.com"}); err != nil {
			t.Fatalf("handshake failed: %v", err)
		}
	})

	t.Run("ca_file with wrong server_name fails", func(t *testing.T) {
		if err := dial(&config.ClickHouseConfig{EnableSSL: true, CAFile: caFile, ServerName: "clickhouse.invalid"}); err == nil {
			t.Fatal("expected hostname verification to fail")
		}
	})
}
