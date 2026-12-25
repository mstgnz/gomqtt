package config

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"

	"github.com/mstgnz/gomqtt/v2/plugins/webhook"
)

func validConfig() *Config {
	c := DefaultConfig()
	c.Auth.JWTSecret = strings.Repeat("s", minSecretLength)
	return c
}

func TestDefaultsAreSafe(t *testing.T) {
	c := DefaultConfig()
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "jwt_secret") {
		t.Errorf("a config without a secret is valid: %v", err)
	}
	if c.MQTT.AllowAnonymous || c.Plugins.Webhook.Enabled || c.Cluster.Enabled || c.Database.Password != "" {
		t.Error("unsafe default")
	}
	if c.Admin.Host != "127.0.0.1" || c.Metrics.Host != "127.0.0.1" {
		t.Error("admin and metrics must listen on the local host by default")
	}
	if err := validConfig().Validate(); err != nil {
		t.Error(err)
	}
}

func TestValidate(t *testing.T) {
	for name, change := range map[string]func(c *Config){
		"short secret":              func(c *Config) { c.Auth.JWTSecret = "short" },
		"example secret":            func(c *Config) { c.Auth.JWTSecret = "change-me-in-production-please-now" },
		"no users and no anonymous": func(c *Config) { c.Storage.Enabled = false },
		"oauth2 without storage": func(c *Config) {
			c.Storage.Enabled, c.MQTT.AllowAnonymous, c.Auth.OAuth2.Enabled = false, true, true
		},
		"storage type":     func(c *Config) { c.Storage.Type = "redis" },
		"retention":        func(c *Config) { c.Storage.MessageRetention = -1 },
		"cleanup interval": func(c *Config) { c.Storage.CleanupInterval = 0 },
		"batch size":       func(c *Config) { c.Storage.BatchSize = 0 },
		"token lifetime":   func(c *Config) { c.Auth.JWTExpires = 0 },
		"connections":      func(c *Config) { c.MQTT.MaxConnections = 0 },
		"message size":     func(c *Config) { c.MQTT.MaxMessageSize = -1 },
		"queue":            func(c *Config) { c.MQTT.MaxQueueSize = 0 },
		"session expiry":   func(c *Config) { c.MQTT.Sessions.Expiry = -1 },
		"endless expiry":   func(c *Config) { c.MQTT.Sessions.Expiry = maxSessionExpiry + 1 },
		"sessions":         func(c *Config) { c.MQTT.Sessions.MaxSessions = 0 },
		"session messages": func(c *Config) { c.MQTT.Sessions.MaxMessages = 0 },
		"session memory":   func(c *Config) { c.MQTT.Sessions.MaxMemoryMB = 0 },
		"websocket path":   func(c *Config) { c.MQTT.WebSocket.Path = "mqtt" },
		"client CA":        func(c *Config) { c.MQTT.TLS.RequireClientCert, c.MQTT.TLS.CACertFile = true, "" },
		"metrics interval": func(c *Config) { c.Metrics.Enabled, c.Metrics.SystemMetricsInterval = true, 0 },
		"cluster interval": func(c *Config) { c.Cluster.Enabled, c.Cluster.SyncInterval = true, 0 },
		"port":             func(c *Config) { c.API.Port = 70000 },
		"proxy name":       func(c *Config) { c.TrustedProxies = []string{"proxy.example.com"} },
		"trust everyone":   func(c *Config) { c.TrustedProxies = []string{"0.0.0.0/0"} },
	} {
		c := validConfig()
		change(c)
		if c.Validate() == nil {
			t.Errorf("%s: no error", name)
		}
	}
	c := validConfig()
	c.Storage.Enabled, c.MQTT.AllowAnonymous = false, true
	if err := c.Validate(); err != nil {
		t.Errorf("anonymous broker without a database: %v", err)
	}
}

func TestLoadConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"mqtt":{"port":1999},"metrics":{"enabled":true,"port":9999},"database":{"host":"file","user":"file"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMQTT_DATABASE_HOST", "env")
	t.Setenv("GOMQTT_DATABASE_PORT", "15432")
	c, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.MQTT.Port != 1999 || c.MQTT.MaxConnections != 1000 || !c.Metrics.Enabled || c.Metrics.Addr() != "127.0.0.1:9999" {
		t.Errorf("file or defaults are wrong: %+v %+v", c.MQTT, c.Metrics)
	}
	if c.Database.Host != "env" || c.Database.User != "file" || c.Database.Port != 15432 {
		t.Errorf("environment must win over the file: %s %s %d", c.Database.Host, c.Database.User, c.Database.Port)
	}

	t.Setenv("GOMQTT_DATABASE_PORT", "x")
	if _, err := LoadConfig(""); err == nil {
		t.Error("a port that is not a number was accepted")
	}
	if _, err := LoadConfig(path + "missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing file: %v", err)
	}
	t.Setenv("GOMQTT_DATABASE_PORT", "5432")
	for name, content := range map[string]string{
		"broken JSON":            `{`,
		"misspelled setting":     `{"mqtt":{"allow_anonymus":false}}`,
		"setting in wrong place": `{"max_connections":5}`,
		"second document":        `{} {"mqtt":{"port":1}}`,
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestConnectionStringsKeepSpecialCharacters(t *testing.T) {
	c := DefaultConfig()
	c.Database.User, c.Database.Password, c.Database.Host = "us:er", `p@/?#:&% w`, "::1"

	pg, err := pgx.ParseConfig(c.GetDatabaseURL())
	if err != nil {
		t.Fatal("PostgreSQL URL is invalid")
	}
	if pg.User != c.Database.User || pg.Password != c.Database.Password || pg.Host != "::1" || pg.Port != 5432 || pg.Database != "gomqtt" {
		t.Errorf("PostgreSQL: host %q port %d database %q", pg.Host, pg.Port, pg.Database)
	}

	c.Database.User = "user" // the MySQL format has no escape for a colon in the name
	my, err := mysql.ParseDSN(c.GetMySQLURL())
	if err != nil {
		t.Fatal("MySQL DSN is invalid")
	}
	if my.User != "user" || my.Passwd != c.Database.Password || my.Addr != "[::1]:3306" || my.DBName != "gomqtt" {
		t.Errorf("MySQL: address %q database %q", my.Addr, my.DBName)
	}
}

func TestRedactedHidesEverySecret(t *testing.T) {
	c := validConfig()
	c.Auth.JWTSecret, c.Auth.OAuth2.ClientSecret, c.Database.Password = "TOP1", "TOP2", "TOP3"
	c.Plugins.Webhook.Endpoints = []webhook.EndpointConfig{
		{URL: "https://hooks.example.com/TOP4?key=TOP5", Headers: map[string]string{"X-Key": "TOP6"}},
		{URL: "://TOP7"},
	}
	out, err := json.Marshal(c.Redacted())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "TOP") {
		t.Errorf("secret in the output: %s", out)
	}
	if c.Auth.JWTSecret != "TOP1" || c.Plugins.Webhook.Endpoints[0].Headers["X-Key"] != "TOP6" {
		t.Error("Redacted changed the original")
	}
}

// Every example in this directory must load. Only the secret is missing in them.
func TestExampleFiles(t *testing.T) {
	files, err := filepath.Glob("*.json")
	if err != nil || len(files) < 5 {
		t.Fatalf("%d example files, error %v", len(files), err)
	}
	t.Setenv("GOMQTT_AUTH_JWT_SECRET", strings.Repeat("s", minSecretLength))
	for _, file := range files {
		if file == "roles.json" {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		strict := json.NewDecoder(strings.NewReader(string(data)))
		strict.DisallowUnknownFields()
		example := DefaultConfig()
		if err := strict.Decode(example); err != nil {
			t.Errorf("%s: %v", file, err)
		}
		if example.Auth.JWTSecret != "" || example.Database.Password != "" || example.Auth.OAuth2.ClientSecret != "" {
			t.Errorf("%s contains a secret", file)
		}
		c, err := LoadConfig(file)
		if err != nil {
			t.Errorf("%s: %v", file, err)
			continue
		}
		if err := c.Validate(); err != nil {
			t.Errorf("%s: %v", file, err)
		}
	}
}
