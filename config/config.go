// Package config reads the configuration of the broker from a JSON file and from GOMQTT_*
// environment variables. The environment wins, so secrets do not have to be in a file.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/go-sql-driver/mysql"

	"github.com/mstgnz/gomqtt/v2/plugins"
	"github.com/mstgnz/gomqtt/v2/plugins/dos_protection"
	"github.com/mstgnz/gomqtt/v2/plugins/webhook"
	"github.com/mstgnz/gomqtt/v2/proxy"
)

// Storage types.
const (
	Postgres = "postgres"
	MySQL    = "mysql"
)

const (
	minSecretLength    = 32
	maxSessionExpiry   = 100 * 365 * 24 // hours; far more would overflow a time.Duration
	maxSessionMemoryMB = 1 << 20
)

// Config represents the broker configuration
type Config struct {
	MQTT     MQTT           `json:"mqtt"`
	API      Listener       `json:"api"`
	Admin    Listener       `json:"admin"`
	Metrics  Metrics        `json:"metrics"`
	Auth     Auth           `json:"auth"`
	Database Database       `json:"database"`
	Storage  Storage        `json:"storage"`
	Plugins  plugins.Config `json:"plugins"`
	Logging  Logging        `json:"logging"`
	Cluster  Cluster        `json:"cluster"`

	// TrustedProxies are the reverse proxies whose X-Forwarded-For header names the visitor.
	TrustedProxies []string `json:"trusted_proxies"`
}

// Listener is an HTTP server of the broker.
type Listener struct {
	Enabled bool   `json:"enabled"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
}

// Addr returns host:port.
func (l Listener) Addr() string { return Addr(l.Host, l.Port) }

// Addr joins host and port, also for an IPv6 host.
func Addr(host string, port int) string { return net.JoinHostPort(host, strconv.Itoa(port)) }

// MQTT holds the listeners and limits of the broker.
type MQTT struct {
	Host            string       `json:"host"`
	Port            int          `json:"port"`
	MaxConnections  int          `json:"max_connections"`
	MaxMessageSize  int          `json:"max_message_size"` // bytes of a packet after its fixed header
	AllowAnonymous  bool         `json:"allow_anonymous"`
	MaxQueueSize    int          `json:"max_queue_size"` // messages that wait for one slow client
	RetainAvailable bool         `json:"retain_available"`
	Sessions        Sessions     `json:"sessions"`
	RateLimiting    RateLimiting `json:"rate_limiting"`
	TLS             TLS          `json:"tls"`
	WebSocket       WebSocket    `json:"websocket"`
}

// Sessions limits what the broker keeps for clients that connect without a clean session.
type Sessions struct {
	Expiry      int `json:"expiry"`        // in hours after the disconnect, 0 = never
	MaxSessions int `json:"max_sessions"`  // persistent sessions
	MaxMessages int `json:"max_messages"`  // waiting messages per session
	MaxMemoryMB int `json:"max_memory_mb"` // for the messages of all sessions
}

// RateLimiting holds operations per second. 0 means no limit.
type RateLimiting struct {
	Enabled         bool    `json:"enabled"`
	ConnectLimit    float64 `json:"connect_limit"`   // new connections per IP address
	PublishLimit    float64 `json:"publish_limit"`   // messages per client
	SubscribeLimit  float64 `json:"subscribe_limit"` // topic filters per client
	BurstMultiplier float64 `json:"burst_multiplier"`
}

// TLS is the MQTT over TLS listener.
type TLS struct {
	Enabled           bool   `json:"enabled"`
	Port              int    `json:"port"`
	CertFile          string `json:"cert_file"`
	KeyFile           string `json:"key_file"`
	RequireClientCert bool   `json:"require_client_cert"`
	CACertFile        string `json:"ca_cert_file"`
}

// WebSocket is the MQTT over WebSocket listener.
type WebSocket struct {
	Enabled bool   `json:"enabled"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
	Path    string `json:"path"`
	// AllowedOrigins lists the web pages that may connect, for example "https://app.example.com".
	// Empty means only pages from the broker's own host and port, "*" means every page.
	AllowedOrigins []string `json:"allowed_origins"`

	TLS struct {
		Enabled  bool   `json:"enabled"`
		Port     int    `json:"port"`
		CertFile string `json:"cert_file"`
		KeyFile  string `json:"key_file"`
	} `json:"tls"`
}

// Metrics is the Prometheus endpoint.
type Metrics struct {
	Listener
	Path                  string `json:"path"`
	SystemMetricsInterval int    `json:"system_metrics_interval"` // in seconds
}

// Auth holds the settings for logins and rights.
type Auth struct {
	JWTSecret  string `json:"jwt_secret"`
	JWTExpires int    `json:"jwt_expires"` // in hours
	OAuth2     OAuth2 `json:"oauth2"`

	RBAC struct {
		Enabled             bool   `json:"enabled"`
		DefaultRole         string `json:"default_role"`
		PredefinedRolesFile string `json:"predefined_roles_file"`
	} `json:"rbac"`
}

// OAuth2 is the identity provider that checks access tokens.
type OAuth2 struct {
	Enabled       bool     `json:"enabled"`
	ClientID      string   `json:"client_id"`
	ClientSecret  string   `json:"client_secret"`
	AuthURL       string   `json:"auth_url"`
	TokenURL      string   `json:"token_url"`
	RedirectURL   string   `json:"redirect_url"`
	Scopes        []string `json:"scopes"`
	UserInfoURL   string   `json:"user_info_url"`
	TokenField    string   `json:"token_field"`    // CONNECT field with the token
	UsernameField string   `json:"username_field"` // user info field with the username
}

// Database is the connection for storage. Port 0 means the usual port of the database.
type Database struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password"`
	DBName   string `json:"db_name"`
	SSLMode  string `json:"ssl_mode"` // PostgreSQL only
}

// Storage says what the broker keeps in the database.
type Storage struct {
	Enabled          bool   `json:"enabled"`
	Type             string `json:"type"`
	MessageRetention int    `json:"message_retention"` // in hours, 0 = forever
	CleanupInterval  int    `json:"cleanup_interval"`  // in hours
	BatchSize        int    `json:"batch_size"`
}

// Logging holds the log settings.
type Logging struct {
	Level  string `json:"level"`
	Format string `json:"format"`
	File   string `json:"file"`
}

// Cluster holds the settings of the experimental cluster.
type Cluster struct {
	Enabled      bool     `json:"enabled"`
	NodeID       string   `json:"node_id"`
	NodeHost     string   `json:"node_host"`
	NodePort     int      `json:"node_port"`
	SeedNodes    []string `json:"seed_nodes"`
	GossipPort   int      `json:"gossip_port"`
	SyncInterval int      `json:"sync_interval"` // in seconds
}

// DefaultConfig returns the values for everything that the file does not set. There is no
// default secret, so the broker does not start without one.
func DefaultConfig() *Config {
	cfg := &Config{}

	cfg.MQTT = MQTT{
		Host: "0.0.0.0", Port: 1883,
		MaxConnections: 1000, MaxMessageSize: 16384, MaxQueueSize: 100, RetainAvailable: true,
		Sessions:     Sessions{Expiry: 168, MaxSessions: 10_000, MaxMessages: 1000, MaxMemoryMB: 256},
		RateLimiting: RateLimiting{Enabled: true, ConnectLimit: 5, PublishLimit: 100, SubscribeLimit: 20, BurstMultiplier: 2},
		TLS:          TLS{Port: 8883, CertFile: "certs/server.crt", KeyFile: "certs/server.key", CACertFile: "certs/ca.crt"},
		WebSocket:    WebSocket{Enabled: true, Host: "0.0.0.0", Port: 9001, Path: "/mqtt"},
	}
	cfg.MQTT.WebSocket.TLS.Port = 9443
	cfg.MQTT.WebSocket.TLS.CertFile = "certs/server.crt"
	cfg.MQTT.WebSocket.TLS.KeyFile = "certs/server.key"

	cfg.API = Listener{Enabled: true, Host: "0.0.0.0", Port: 8080}
	cfg.Admin = Listener{Enabled: true, Host: "127.0.0.1", Port: 8081}
	cfg.Metrics = Metrics{Listener: Listener{Host: "127.0.0.1", Port: 9090}, Path: "/metrics", SystemMetricsInterval: 15}

	cfg.Auth.JWTExpires = 24
	cfg.Auth.OAuth2.TokenField = "password"
	cfg.Auth.OAuth2.UsernameField = "preferred_username"
	cfg.Auth.RBAC.DefaultRole = "user"
	cfg.Auth.RBAC.PredefinedRolesFile = "config/roles.json"

	cfg.Database = Database{Host: "localhost", User: "gomqtt", DBName: "gomqtt", SSLMode: "prefer"}
	cfg.Storage = Storage{Enabled: true, Type: Postgres, MessageRetention: 24, CleanupInterval: 6, BatchSize: 100}
	cfg.Plugins.DoSProtection = dos_protection.DefaultConfig()
	cfg.Logging = Logging{Level: "info", Format: "text"}
	cfg.Cluster = Cluster{NodeHost: "127.0.0.1", NodePort: 7946, GossipPort: 7947, SyncInterval: 30}
	return cfg
}

// LoadConfig reads the file and then the environment. An empty path means defaults and
// environment only.
func LoadConfig(path string) (*Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		data, err := os.ReadFile(path) //nolint:gosec // the path is an argument of the program
		if err != nil {
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}
		if err := decodeStrict(data, cfg); err != nil {
			return nil, fmt.Errorf("failed to parse config file %s: %w", path, err)
		}
	}
	if err := cfg.readEnvironment(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// decodeStrict refuses unknown settings: a misspelled limit would otherwise be off in silence.
func decodeStrict(data []byte, into any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("text after the end of the configuration")
	}
	return nil
}

func (c *Config) readEnvironment() error {
	for name, target := range map[string]*string{
		"GOMQTT_MQTT_HOST":            &c.MQTT.Host,
		"GOMQTT_API_HOST":             &c.API.Host,
		"GOMQTT_ADMIN_HOST":           &c.Admin.Host,
		"GOMQTT_METRICS_HOST":         &c.Metrics.Host,
		"GOMQTT_AUTH_JWT_SECRET":      &c.Auth.JWTSecret,
		"GOMQTT_OAUTH2_CLIENT_ID":     &c.Auth.OAuth2.ClientID,
		"GOMQTT_OAUTH2_CLIENT_SECRET": &c.Auth.OAuth2.ClientSecret,
		"GOMQTT_STORAGE_TYPE":         &c.Storage.Type,
		"GOMQTT_DATABASE_HOST":        &c.Database.Host,
		"GOMQTT_DATABASE_USER":        &c.Database.User,
		"GOMQTT_DATABASE_PASSWORD":    &c.Database.Password,
		"GOMQTT_DATABASE_NAME":        &c.Database.DBName,
		"GOMQTT_DATABASE_SSL_MODE":    &c.Database.SSLMode,
		"GOMQTT_CLUSTER_NODE_ID":      &c.Cluster.NodeID,
		"GOMQTT_CLUSTER_NODE_HOST":    &c.Cluster.NodeHost,
	} {
		if value, ok := os.LookupEnv(name); ok {
			*target = value
		}
	}
	if value, ok := os.LookupEnv("GOMQTT_DATABASE_PORT"); ok {
		port, err := strconv.Atoi(value)
		if err != nil {
			return errors.New("GOMQTT_DATABASE_PORT is not a number")
		}
		c.Database.Port = port
	}
	return nil
}

// Validate reports every setting that would make the broker unsafe or unusable.
func (c *Config) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}

	check(len(c.Auth.JWTSecret) >= minSecretLength && !strings.Contains(c.Auth.JWTSecret, "change-me"),
		"auth.jwt_secret: set GOMQTT_AUTH_JWT_SECRET to a random value of at least %d characters, for example from: openssl rand -base64 32", minSecretLength)
	check(c.Auth.JWTExpires > 0, "auth.jwt_expires must be at least 1 hour")
	check(c.Storage.Enabled || c.MQTT.AllowAnonymous, "users need a database: enable storage, or set mqtt.allow_anonymous to run without logins")
	check(c.Storage.Enabled || !c.Auth.OAuth2.Enabled, "auth.oauth2 needs storage.enabled")

	if c.Storage.Enabled {
		check(c.Storage.Type == Postgres || c.Storage.Type == MySQL, "storage.type %q must be %s or %s", c.Storage.Type, Postgres, MySQL)
		check(c.Storage.MessageRetention >= 0, "storage.message_retention must not be negative")
		check(c.Storage.CleanupInterval > 0, "storage.cleanup_interval must be at least 1 hour")
		check(c.Storage.BatchSize > 0 && c.Storage.BatchSize <= 1000, "storage.batch_size must be 1 to 1000")
	}
	_, err := proxy.Parse(c.TrustedProxies)
	check(err == nil, "trusted_proxies: %w", err)
	check(c.MQTT.MaxConnections > 0, "mqtt.max_connections must be positive")
	check(c.MQTT.MaxMessageSize > 0, "mqtt.max_message_size must be positive")
	check(c.MQTT.MaxQueueSize > 0, "mqtt.max_queue_size must be positive")
	sessions := c.MQTT.Sessions
	check(sessions.Expiry >= 0 && sessions.Expiry <= maxSessionExpiry, "mqtt.sessions.expiry must be 0 to %d hours", maxSessionExpiry)
	check(sessions.MaxSessions > 0, "mqtt.sessions.max_sessions must be positive")
	check(sessions.MaxMessages > 0, "mqtt.sessions.max_messages must be positive")
	check(sessions.MaxMemoryMB > 0 && sessions.MaxMemoryMB <= maxSessionMemoryMB, "mqtt.sessions.max_memory_mb must be 1 to %d", maxSessionMemoryMB)
	check(strings.HasPrefix(c.MQTT.WebSocket.Path, "/") && !strings.ContainsAny(c.MQTT.WebSocket.Path, "{} "), "mqtt.websocket.path must start with /")
	check(!c.MQTT.TLS.RequireClientCert || c.MQTT.TLS.CACertFile != "", "mqtt.tls.require_client_cert needs ca_cert_file")
	check(!c.Metrics.Enabled || c.Metrics.SystemMetricsInterval > 0, "metrics.system_metrics_interval must be positive")
	check(!c.Cluster.Enabled || c.Cluster.SyncInterval > 0, "cluster.sync_interval must be positive")

	for name, port := range map[string]int{
		"mqtt": c.MQTT.Port, "mqtt.tls": c.MQTT.TLS.Port, "mqtt.websocket": c.MQTT.WebSocket.Port,
		"mqtt.websocket.tls": c.MQTT.WebSocket.TLS.Port, "api": c.API.Port, "admin": c.Admin.Port,
		"metrics": c.Metrics.Port, "database": c.Database.Port,
	} {
		check(port >= 0 && port <= 65535, "%s.port %d is not a port", name, port)
	}
	return errors.Join(errs...)
}

// Redacted returns a copy without secrets, for display.
func (c *Config) Redacted() *Config {
	copied := *c
	for _, secret := range []*string{&copied.Auth.JWTSecret, &copied.Auth.OAuth2.ClientSecret, &copied.Database.Password} {
		if *secret != "" {
			*secret = "***"
		}
	}
	copied.Plugins.Webhook.Endpoints = make([]webhook.EndpointConfig, len(c.Plugins.Webhook.Endpoints))
	for i, endpoint := range c.Plugins.Webhook.Endpoints {
		headers := make(map[string]string, len(endpoint.Headers))
		for name := range endpoint.Headers { // often an API key
			headers[name] = "***"
		}
		endpoint.Headers = headers
		if u, err := url.Parse(endpoint.URL); err != nil {
			endpoint.URL = "***"
		} else { // a webhook URL often carries a token in its path or query
			endpoint.URL = u.Scheme + "://" + u.Host + "/***"
		}
		copied.Plugins.Webhook.Endpoints[i] = endpoint
	}
	return &copied
}

// GetDatabaseURL returns the PostgreSQL connection URL
func (c *Config) GetDatabaseURL() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(c.Database.User, c.Database.Password),
		Host:     Addr(c.Database.Host, defaultPort(c.Database.Port, 5432)),
		Path:     "/" + c.Database.DBName,
		RawQuery: url.Values{"sslmode": {c.Database.SSLMode}}.Encode(),
	}
	return u.String()
}

// GetMySQLURL returns the MySQL connection string
func (c *Config) GetMySQLURL() string {
	dsn := mysql.NewConfig()
	dsn.User, dsn.Passwd, dsn.DBName = c.Database.User, c.Database.Password, c.Database.DBName
	dsn.Net, dsn.Addr = "tcp", Addr(c.Database.Host, defaultPort(c.Database.Port, 3306))
	return dsn.FormatDSN()
}

func defaultPort(port, fallback int) int {
	if port == 0 {
		return fallback
	}
	return port
}
