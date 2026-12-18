package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestValidateReplicationParams(t *testing.T) {
	tests := []struct {
		name        string
		zooPath     string
		replicaName string
		expectError bool
		errorMsg    string
	}{
		{
			name:        "both empty is valid",
			zooPath:     "",
			replicaName: "",
			expectError: false,
		},
		{
			name:        "both set is valid",
			zooPath:     "/clickhouse/tables/{shard}/{database}/{table}",
			replicaName: "{replica}",
			expectError: false,
		},
		{
			name:        "only zoo_path set is invalid",
			zooPath:     "/clickhouse/tables/{shard}/{database}/{table}",
			replicaName: "",
			expectError: true,
			errorMsg:    "schema.zoo_path and schema.replica_name must both be set or both be empty",
		},
		{
			name:        "only replica_name set is invalid",
			zooPath:     "",
			replicaName: "{replica}",
			expectError: true,
			errorMsg:    "schema.zoo_path and schema.replica_name must both be set or both be empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := minimalValidConfig()
			cfg.Schema.ZooPath = tt.zooPath
			cfg.Schema.ReplicaName = tt.replicaName

			err := validate(cfg)
			if tt.expectError {
				if err == nil {
					t.Fatalf("expected error but got nil")
				}
				if err.Error() != tt.errorMsg {
					t.Fatalf("expected error %q, got %q", tt.errorMsg, err.Error())
				}
			} else {
				if err != nil {
					t.Fatalf("expected no error but got: %v", err)
				}
			}
		})
	}
}

func TestValidateConnOpenStrategy(t *testing.T) {
	tests := []struct {
		name        string
		strategy    string
		expectError bool
	}{
		{"empty is valid (defaults to in_order)", "", false},
		{"in_order is valid", "in_order", false},
		{"round_robin is valid", "round_robin", false},
		{"invalid strategy", "random", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := minimalValidConfig()
			cfg.ClickHouse.ConnOpenStrategy = tt.strategy

			err := validate(cfg)
			if tt.expectError && err == nil {
				t.Fatal("expected error but got nil")
			}
			if !tt.expectError && err != nil {
				t.Fatalf("expected no error but got: %v", err)
			}
		})
	}
}

func TestValidateClickHouseTLS(t *testing.T) {
	tests := []struct {
		name       string
		enableSSL  bool
		caFile     string
		caCert     string
		serverName string
		errorMsg   string
	}{
		{name: "ssl disabled with no TLS options is valid"},
		{name: "ssl enabled with no TLS options is valid", enableSSL: true},
		{name: "ssl enabled with ca_file and server_name is valid", enableSSL: true, caFile: "/etc/ssl/ch/ca.pem", serverName: "clickhouse.example.com"},
		{name: "ca_file without ssl is invalid", caFile: "/etc/ssl/ch/ca.pem", errorMsg: "clickhouse.ca_file requires clickhouse.enable_ssl: true"},
		{name: "server_name without ssl is invalid", serverName: "clickhouse.example.com", errorMsg: "clickhouse.server_name requires clickhouse.enable_ssl: true"},
		{name: "ssl enabled with ca_cert is valid", enableSSL: true, caCert: "-----BEGIN CERTIFICATE-----"},
		{name: "ca_cert without ssl is invalid", caCert: "-----BEGIN CERTIFICATE-----", errorMsg: "clickhouse.ca_cert requires clickhouse.enable_ssl: true"},
		{name: "ca_file and ca_cert together are invalid", enableSSL: true, caFile: "/etc/ssl/ch/ca.pem", caCert: "-----BEGIN CERTIFICATE-----", errorMsg: "clickhouse.ca_file and clickhouse.ca_cert cannot both be set"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := minimalValidConfig()
			cfg.ClickHouse.EnableSSL = tt.enableSSL
			cfg.ClickHouse.CAFile = tt.caFile
			cfg.ClickHouse.CACert = tt.caCert
			cfg.ClickHouse.ServerName = tt.serverName

			err := validate(cfg)
			if tt.errorMsg == "" {
				if err != nil {
					t.Fatalf("expected no error but got: %v", err)
				}
				return
			}
			if err == nil || err.Error() != tt.errorMsg {
				t.Fatalf("expected error %q, got %v", tt.errorMsg, err)
			}
		})
	}
}

func TestValidateDDLClusterTimeoutAction(t *testing.T) {
	tests := []struct {
		name        string
		action      string
		expectError bool
	}{
		{"empty is valid (defaults to warn)", "", false},
		{"warn is valid", "warn", false},
		{"fail is valid", "fail", false},
		{"invalid action", "ignore", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := minimalValidConfig()
			cfg.Pipeline.DDLClusterTimeoutAction = tt.action

			err := validate(cfg)
			if tt.expectError && err == nil {
				t.Fatal("expected error but got nil")
			}
			if !tt.expectError && err != nil {
				t.Fatalf("expected no error but got: %v", err)
			}
		})
	}
}

func TestLoadWithClusterConfig(t *testing.T) {
	configContent := `
mysql:
  host: "localhost"
  port: 3306
  username: "root"
  password: "pass"
  database: "test"
clickhouse:
  addresses: ["localhost:9000"]
  username: "default"
  database: "test"
  cluster: "my_cluster"
  conn_open_strategy: "round_robin"
pipeline:
  ddl_cluster_timeout_action: "warn"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if cfg.ClickHouse.Cluster != "my_cluster" {
		t.Errorf("expected cluster 'my_cluster', got %q", cfg.ClickHouse.Cluster)
	}
	if cfg.ClickHouse.ConnOpenStrategy != "round_robin" {
		t.Errorf("expected conn_open_strategy 'round_robin', got %q", cfg.ClickHouse.ConnOpenStrategy)
	}
	if cfg.Pipeline.DDLClusterTimeoutAction != "warn" {
		t.Errorf("expected ddl_cluster_timeout_action 'warn', got %q", cfg.Pipeline.DDLClusterTimeoutAction)
	}
}

func TestLoadWithReplicationParams(t *testing.T) {
	configContent := `
mysql:
  host: "localhost"
  port: 3306
  username: "root"
  password: "pass"
  database: "test"
clickhouse:
  addresses: ["localhost:9000"]
  username: "default"
  database: "test"
schema:
  default_engine: "ReplicatedReplacingMergeTree"
  zoo_path: "/clickhouse/tables/{shard}/{database}/{table}"
  replica_name: "{replica}"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if cfg.Schema.DefaultEngine != "ReplicatedReplacingMergeTree" {
		t.Errorf("expected engine ReplicatedReplacingMergeTree, got %s", cfg.Schema.DefaultEngine)
	}
	if cfg.Schema.ZooPath != "/clickhouse/tables/{shard}/{database}/{table}" {
		t.Errorf("expected zoo_path, got %s", cfg.Schema.ZooPath)
	}
	if cfg.Schema.ReplicaName != "{replica}" {
		t.Errorf("expected replica_name, got %s", cfg.Schema.ReplicaName)
	}
}

func TestLoadWithClickHouseTLS(t *testing.T) {
	configContent := `
mysql:
  host: "localhost"
  port: 3306
  username: "root"
  password: "pass"
  database: "test"
clickhouse:
  addresses: ["clickhouse.example.com:9440"]
  username: "default"
  database: "test"
  enable_ssl: true
  ca_file: "/etc/stream-bridge/clickhouse-ca.pem"
  server_name: "clickhouse.example.com"
`
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if !cfg.ClickHouse.EnableSSL {
		t.Error("expected enable_ssl true")
	}
	if cfg.ClickHouse.CAFile != "/etc/stream-bridge/clickhouse-ca.pem" {
		t.Errorf("expected ca_file, got %q", cfg.ClickHouse.CAFile)
	}
	if cfg.ClickHouse.ServerName != "clickhouse.example.com" {
		t.Errorf("expected server_name, got %q", cfg.ClickHouse.ServerName)
	}
}

func TestLoadWithInlineClickHouseCA(t *testing.T) {
	configContent := `
mysql:
  host: "localhost"
  port: 3306
  username: "root"
  password: "pass"
  database: "test"
clickhouse:
  addresses: ["clickhouse.example.com:9440"]
  username: "default"
  database: "test"
  enable_ssl: true
  ca_cert: |
    -----BEGIN CERTIFICATE-----
    MIIB
    -----END CERTIFICATE-----
`
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	cfg, err := Load(configPath)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	want := "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
	if cfg.ClickHouse.CACert != want {
		t.Errorf("ca_cert = %q, want %q (block scalar must keep newlines)", cfg.ClickHouse.CACert, want)
	}
}

// minimalValidConfig returns a Config with all required fields set to valid values.
func minimalValidConfig() *Config {
	return &Config{
		MySQL: MySQLConfig{
			Host:               "localhost",
			Port:               3306,
			Username:           "root",
			Password:           "pass",
			Database:           "test",
			ServerID:           1001,
			Flavor:             "mysql",
			SSLMode:            SSLModeDisabled,
			EventChannelBuffer: 10000,
		},
		ClickHouse: ClickHouseConfig{
			Addresses:    []string{"localhost:9000"},
			Database:     "default",
			Username:     "default",
			DialTimeout:  10_000_000_000, // 10s
			MaxOpenConns: 10,
			MaxIdleConns: 5,
			MaxLifetime:  3_600_000_000_000, // 1h
		},
		Pipeline: PipelineConfig{
			BatchSize:               500,
			BatchTimeout:            2_000_000_000,
			MaxRetries:              3,
			RetryDelay:              1_000_000_000,
			WorkerCount:             4,
			BufferSize:              10000,
			WorkerChannelBufferSize: 1000,
			FlushInterval:           2_000_000_000,
			DDLFlushTimeout:         60_000_000_000,
			WorkerChannelTimeout:    30_000_000_000,
		},
		Monitoring: MonitoringConfig{
			Enabled:     true,
			Port:        8080,
			MetricsPath: "/metrics",
			HealthPath:  "/health",
		},
		Logging: LoggingConfig{
			Level:      "info",
			Format:     "json",
			OutputPath: "stdout",
			MaxSize:    100,
			MaxBackups: 3,
			MaxAge:     7,
		},
		State: StateConfig{
			Type:               "clickhouse",
			CheckpointInterval: 30_000_000_000,
			RetentionPeriod:    604_800_000_000_000, // 168h
		},
		Schema: SchemaConfig{
			DefaultEngine:       "ReplacingMergeTree",
			PreserveNullable:    true,
			TimestampPrecision:  3,
			AllowDestructiveDDL: true,
		},
	}
}
