package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/mstgnz/gomqtt/v2/admin"
	"github.com/mstgnz/gomqtt/v2/api"
	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/cluster"
	"github.com/mstgnz/gomqtt/v2/config"
	"github.com/mstgnz/gomqtt/v2/httpserver"
	"github.com/mstgnz/gomqtt/v2/metrics"
	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/plugins"
	"github.com/mstgnz/gomqtt/v2/proxy"
	"github.com/mstgnz/gomqtt/v2/storage"
)

const cleanupTimeout = 10 * time.Minute

// broker is the MQTT server with everything around it.
type broker struct {
	mqtt  *mqtt.Server
	api   *httpserver.Server // nil when switched off
	admin *httpserver.Server // nil when switched off
	stops []func(context.Context) error
}

// startBroker starts all parts, or none when one of them fails.
func startBroker(ctx context.Context, cfg *config.Config) (*broker, error) {
	b := &broker{}
	if err := b.start(ctx, cfg); err != nil {
		return nil, errors.Join(err, b.stop())
	}
	return b, nil
}

func (b *broker) onStop(f func(context.Context) error) { b.stops = append(b.stops, f) }

// stop ends the parts in reverse order: the servers first, the database last.
func (b *broker) stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	var errs []error
	for _, f := range slices.Backward(b.stops) {
		errs = append(errs, f(ctx))
	}
	b.stops = nil
	return errors.Join(errs...)
}

// background runs f until the broker stops.
func (b *broker) background(f func(context.Context)) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f(ctx) }()
	b.onStop(func(stopCtx context.Context) error {
		cancel()
		select {
		case <-done:
			return nil
		case <-stopCtx.Done():
			return stopCtx.Err()
		}
	})
}

func (b *broker) start(ctx context.Context, cfg *config.Config) error {
	var store *storage.Store
	var users *auth.Auth
	var services mqtt.Services // a nil pointer must not get into its interfaces
	var err error
	if cfg.Storage.Enabled {
		if store, err = openStorage(ctx, cfg); err != nil {
			return err
		}
		b.onStop(func(context.Context) error { return store.Close() })
		if users, err = openAuth(ctx, cfg, store, cfg.Auth.JWTSecret); err != nil {
			return err
		}
		services.Authenticator, services.Authorizer = authenticator{users}, users
		services.Messages, services.Clients = mqttStore{store}, mqttStore{store}
		if !cfg.Cluster.Enabled { // the nodes share the database, but a session belongs to one node
			services.Sessions = mqttStore{store}
		}
	}
	running, err := plugins.Start(cfg.Plugins)
	if err != nil {
		return fmt.Errorf("plugins: %w", err)
	}
	b.onStop(func(context.Context) error { return running.Stop() })
	if running.Any() {
		services.Events = running.Registry
	}
	var numbers *metrics.Metrics
	if cfg.Metrics.Enabled {
		numbers = metrics.New()
		services.Observer = numbers
	}

	settings, err := mqttConfig(cfg)
	if err != nil {
		return err
	}
	if b.mqtt, err = mqtt.NewServer(settings, services); err != nil {
		return err
	}
	if store != nil {
		if err := b.restore(ctx, cfg, store); err != nil {
			return err
		}
		users.OnChange(func(username string) {
			if _, err := users.User(username); username != "" && errors.Is(err, auth.ErrUserNotFound) {
				b.mqtt.RemoveUser(username)
				return
			}
			b.mqtt.RecheckUser(username)
		})
	}
	if cfg.Cluster.Enabled {
		if err := b.startCluster(cfg.Cluster); err != nil {
			return err
		}
	}
	b.onStop(b.mqtt.Stop)
	if err := b.mqtt.Start(); err != nil {
		return err
	}
	if err := b.startHTTP(cfg, settings.TrustedProxies, store, users); err != nil {
		return err
	}
	if numbers == nil {
		return nil
	}
	numbers.Watch(b.mqtt)
	b.background(func(ctx context.Context) {
		numbers.CollectSystem(ctx, time.Duration(cfg.Metrics.SystemMetricsInterval)*time.Second)
	})
	return b.serve(numbers.NewServer(cfg.Metrics.Addr(), cfg.Metrics.Path))
}

func openStorage(ctx context.Context, cfg *config.Config) (*storage.Store, error) {
	var store *storage.Store
	var err error
	switch cfg.Storage.Type {
	case config.Postgres:
		store, err = storage.OpenPostgres(ctx, cfg.GetDatabaseURL())
	case config.MySQL:
		store, err = storage.OpenMySQL(ctx, cfg.GetMySQLURL())
	default:
		return nil, fmt.Errorf("storage.type %q must be %s or %s", cfg.Storage.Type, config.Postgres, config.MySQL)
	}
	if err != nil {
		return nil, fmt.Errorf("storage is enabled, but the database cannot be used: %w", err)
	}
	return store, nil
}

func openAuth(ctx context.Context, cfg *config.Config, store auth.Store, secret string) (*auth.Auth, error) {
	users, err := auth.New(secret, store)
	if err != nil {
		return nil, err
	}
	if o := cfg.Auth.OAuth2; o.Enabled {
		provider, err := auth.NewOAuth2Provider(auth.OAuth2Config{
			ClientID: o.ClientID, ClientSecret: o.ClientSecret, AuthURL: o.AuthURL, TokenURL: o.TokenURL,
			RedirectURL: o.RedirectURL, Scopes: o.Scopes, UserInfoURL: o.UserInfoURL,
			TokenField: o.TokenField, UsernameField: o.UsernameField,
		})
		if err != nil {
			return nil, err
		}
		users.SetOAuth2Provider(provider)
	}
	if err := users.Load(ctx); err != nil {
		return nil, err
	}
	rbac := cfg.Auth.RBAC
	users.SetRBAC(rbac.Enabled, rbac.DefaultRole)
	if !rbac.Enabled {
		return users, nil
	}
	if rbac.PredefinedRolesFile != "" {
		if err := users.LoadRolesFromFile(ctx, rbac.PredefinedRolesFile); err != nil {
			return nil, fmt.Errorf("auth.rbac.predefined_roles_file: %w", err)
		}
	}
	if rbac.DefaultRole != "" {
		if _, err := users.Role(rbac.DefaultRole); err != nil {
			return nil, fmt.Errorf("auth.rbac.default_role %q: %w", rbac.DefaultRole, err)
		}
	}
	return users, nil
}

func mqttConfig(cfg *config.Config) (mqtt.Config, error) {
	m := cfg.MQTT
	settings := mqtt.Config{
		Addr:            config.Addr(m.Host, m.Port),
		WSPath:          m.WebSocket.Path,
		AllowedOrigins:  m.WebSocket.AllowedOrigins,
		MaxConnections:  m.MaxConnections,
		MaxPacketSize:   m.MaxMessageSize,
		MaxQueue:        m.MaxQueueSize,
		AllowAnonymous:  m.AllowAnonymous,
		RetainAvailable: m.RetainAvailable,
		Retention:       time.Duration(cfg.Storage.MessageRetention) * time.Hour,
		BatchSize:       cfg.Storage.BatchSize,
		Sessions: mqtt.Sessions{
			Expiry: time.Duration(m.Sessions.Expiry) * time.Hour, MaxSessions: m.Sessions.MaxSessions,
			MaxMessages: m.Sessions.MaxMessages, MaxMemory: int64(m.Sessions.MaxMemoryMB) << 20,
		},
	}
	if limits := m.RateLimiting; limits.Enabled {
		settings.Limits = mqtt.Limits{Connect: limits.ConnectLimit, Publish: limits.PublishLimit, Subscribe: limits.SubscribeLimit, Burst: limits.BurstMultiplier}
	}
	var err error
	if settings.TrustedProxies, err = proxy.Parse(cfg.TrustedProxies); err != nil {
		return settings, fmt.Errorf("trusted_proxies: %w", err)
	}
	if m.TLS.Enabled {
		clientCA := ""
		if m.TLS.RequireClientCert {
			clientCA = m.TLS.CACertFile
		}
		settings.TLSAddr = config.Addr(m.Host, m.TLS.Port)
		if settings.TLSConfig, err = mqtt.LoadTLSConfig(m.TLS.CertFile, m.TLS.KeyFile, clientCA); err != nil {
			return settings, fmt.Errorf("mqtt.tls: %w", err)
		}
	}
	if m.WebSocket.Enabled {
		settings.WSAddr = config.Addr(m.WebSocket.Host, m.WebSocket.Port)
	}
	if m.WebSocket.TLS.Enabled {
		settings.WSSAddr = config.Addr(m.WebSocket.Host, m.WebSocket.TLS.Port)
		if settings.WSSConfig, err = mqtt.LoadTLSConfig(m.WebSocket.TLS.CertFile, m.WebSocket.TLS.KeyFile, ""); err != nil {
			return settings, fmt.Errorf("mqtt.websocket.tls: %w", err)
		}
	}
	return settings, nil
}

// restore loads the sessions and the retained messages and starts the cleanup of the history.
func (b *broker) restore(ctx context.Context, cfg *config.Config, store *storage.Store) error {
	if !cfg.Cluster.Enabled { // in a cluster, other nodes have clients in the same tables
		if err := store.DisconnectAllClients(ctx); err != nil {
			return err
		}
		sessions, err := mqttStore{store}.sessions(ctx)
		if err != nil {
			return err
		}
		if err := b.mqtt.RestoreSessions(sessions); err != nil {
			return err
		}
	}
	retained, err := store.ListRetained(ctx)
	if err != nil {
		return err
	}
	for _, m := range retained {
		b.mqtt.ApplyRetained(fromStorage(m))
	}
	b.background(func(ctx context.Context) {
		cleanHistory(ctx, store, time.Duration(cfg.Storage.CleanupInterval)*time.Hour)
	})
	return nil
}

func cleanHistory(ctx context.Context, store *storage.Store, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		runCtx, cancel := context.WithTimeout(ctx, cleanupTimeout)
		deleted, err := store.DeleteExpiredMessages(runCtx, time.Now().UTC())
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			slog.Error("history cleanup failed", "error", err)
		case deleted > 0:
			slog.Info("history cleaned", "messages", deleted)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (b *broker) startCluster(settings config.Cluster) error {
	slog.Warn("the cluster is experimental: nodes share retained messages only")
	node := cluster.NewCluster(settings.NodeID, settings.NodeHost, settings.NodePort, settings.GossipPort,
		settings.SeedNodes, time.Duration(settings.SyncInterval)*time.Second)
	node.RegisterCallbacks(nil, nil, func(topic string, payload []byte, qos byte, _ bool) {
		b.mqtt.ApplyRetained(mqtt.Message{Topic: topic, Payload: payload, QoS: qos})
	})
	if err := node.Start(); err != nil {
		return fmt.Errorf("cluster: %w", err)
	}
	b.onStop(func(context.Context) error { return node.Stop() })
	b.mqtt.SetCluster(node)
	return nil
}

func (b *broker) startHTTP(cfg *config.Config, proxies proxy.List, store *storage.Store, users *auth.Auth) error {
	if store == nil && (cfg.API.Enabled || cfg.Admin.Enabled) {
		slog.Warn("the API and the admin panel need users, so they stay off without storage")
	}
	if store != nil && cfg.API.Enabled {
		b.api = httpserver.New("api", cfg.API.Addr(), proxies.Handler(api.New(api.Config{
			Auth: users, Broker: b.mqtt, Store: store, Audit: store, Ping: store.Ping,
			TokenLifetime: time.Duration(cfg.Auth.JWTExpires) * time.Hour,
		})))
		if err := b.serve(b.api); err != nil {
			return err
		}
	}
	if store != nil && cfg.Admin.Enabled {
		var panel http.Handler
		panel, err := admin.New(admin.Config{Broker: b.mqtt, Accounts: users, Store: store, Settings: cfg.Redacted()})
		if err != nil {
			return err
		}
		b.admin = httpserver.New("admin", cfg.Admin.Addr(), proxies.Handler(panel))
		if err := b.serve(b.admin); err != nil {
			return err
		}
	}
	return nil
}

// serve starts the server. A slow request gets a part of the stop time only, because the MQTT
// server needs the rest to store the last messages.
func (b *broker) serve(server *httpserver.Server) error {
	b.onStop(func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, httpStopTimeout)
		defer cancel()
		return server.Stop(ctx)
	})
	return server.Start()
}
