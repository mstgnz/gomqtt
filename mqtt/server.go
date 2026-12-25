package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"hash/maphash"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/mstgnz/gomqtt/v2/proxy"
	"github.com/mstgnz/gomqtt/v2/rate"
)

const (
	defaultConnectTimeout = 10 * time.Second
	defaultWriteTimeout   = 10 * time.Second
	defaultMaxPacketSize  = 16 * 1024
	defaultMaxQueue       = 100
	defaultMaxConnections = 1000
	defaultWebSocketPath  = "/mqtt"

	maxInflight   = 100             // unacknowledged messages per client
	storeTimeout  = 5 * time.Second // one store call
	maxAcceptWait = time.Second     // pause after repeated accept errors
	wsHeaderLimit = 16 * 1024       // HTTP headers of a WebSocket upgrade
)

// Config is the configuration of the broker. An empty address switches a listener off.
type Config struct {
	Addr    string // MQTT over TCP
	TLSAddr string // MQTT over TLS
	WSAddr  string // MQTT over WebSocket
	WSSAddr string // MQTT over secure WebSocket
	WSPath  string

	TLSConfig *tls.Config // needed for TLSAddr
	WSSConfig *tls.Config // needed for WSSAddr

	// AllowedOrigins lists the browser origins that may open a WebSocket. Empty means only the
	// host of the broker itself, "*" means any.
	AllowedOrigins []string

	// TrustedProxies may name the address of a WebSocket client in X-Forwarded-For.
	TrustedProxies proxy.List

	MaxConnections  int
	MaxPacketSize   int // bytes after the fixed header
	MaxQueue        int // messages that wait for one slow client
	AllowAnonymous  bool
	RetainAvailable bool

	ConnectTimeout time.Duration // from the network connection to the end of the login
	WriteTimeout   time.Duration

	Retention time.Duration // age of history messages, 0 keeps them forever
	BatchSize int           // history messages per insert

	Limits   Limits
	Sessions Sessions
}

func (c *Config) setDefaults() {
	c.Sessions.setDefaults()
	setDefault(&c.MaxConnections, defaultMaxConnections)
	setDefault(&c.MaxPacketSize, defaultMaxPacketSize)
	setDefault(&c.MaxQueue, defaultMaxQueue)
	setDefault(&c.BatchSize, defaultBatchSize)
	setDefault(&c.ConnectTimeout, defaultConnectTimeout)
	setDefault(&c.WriteTimeout, defaultWriteTimeout)
	if c.WSPath == "" {
		c.WSPath = defaultWebSocketPath
	}
}

func setDefault[T int | int64 | time.Duration](value *T, fallback T) {
	if *value <= 0 {
		*value = fallback
	}
}

// Server is the MQTT broker.
type Server struct {
	config   Config
	services Services
	cluster  Cluster
	upgrader websocket.Upgrader

	connects *rate.Keyed // by IP address
	history  *history
	subs     *subscriptions
	retained *retainedMessages
	saving   stripes // by client ID: orders the changes of a session and its subscriptions
	journal  *journal
	stopped  chan struct{} // closed by Stop
	sending  chan struct{} // one place per delayed will that is being sent
	counters counters

	sessionMemory *memoryUse

	mu         sync.Mutex // protects the fields below
	closing    bool
	listeners  []net.Listener
	conns      map[*countedConn]struct{} // open network connections, logged in or not
	clients    map[string]*Client        // the owner of each client ID
	sessions   map[string]*session       // of connected clients, and persistent ones
	persistent int                       // number of persistent sessions
	wg         sync.WaitGroup            // listeners, calls of serve, timers and the wills they send
}

// NewServer creates the broker. It accepts nobody unless it can check logins or the
// configuration allows anonymous clients.
func NewServer(config Config, services Services) (*Server, error) {
	config.setDefaults()
	if (services.Authenticator == nil) != (services.Authorizer == nil) {
		return nil, errors.New("mqtt: authenticator and authorizer belong together")
	}
	if services.Authenticator == nil && !config.AllowAnonymous {
		return nil, errors.New("mqtt: no authenticator and anonymous clients are not allowed: nobody could connect")
	}
	if (config.TLSAddr != "" && config.TLSConfig == nil) || (config.WSSAddr != "" && config.WSSConfig == nil) {
		return nil, errors.New("mqtt: a TLS listener needs a certificate")
	}
	s := &Server{
		config:   config,
		services: services,
		connects: config.Limits.perAddress(),
		subs:     newSubscriptions(),
		retained: newRetainedMessages(),
		saving:   stripes{seed: maphash.MakeSeed()},
		conns:    make(map[*countedConn]struct{}),
		clients:  make(map[string]*Client),
		sessions: make(map[string]*session),
		stopped:  make(chan struct{}),
		sending:  make(chan struct{}, maxSending),

		sessionMemory: newMemoryUse(config.Sessions.MaxMemory),
	}
	if services.Sessions != nil {
		s.journal = newJournal(services.Sessions)
	}
	s.upgrader = websocket.Upgrader{Subprotocols: []string{"mqtt"}, HandshakeTimeout: config.ConnectTimeout}
	if len(config.AllowedOrigins) > 0 {
		s.upgrader.CheckOrigin = func(r *http.Request) bool {
			origin := r.Header.Get("Origin")
			return origin == "" || slices.Contains(config.AllowedOrigins, "*") || slices.Contains(config.AllowedOrigins, origin)
		}
	}
	return s, nil
}

// SetCluster connects the broker to other nodes. Call it before Start.
func (s *Server) SetCluster(cluster Cluster) { s.cluster = cluster }

// Start opens all listeners and returns. It fails when one of them cannot be opened.
func (s *Server) Start() error {
	open := []struct {
		addr string
		tls  *tls.Config
		ws   bool
	}{
		{s.config.Addr, nil, false},
		{s.config.TLSAddr, s.config.TLSConfig, false},
		{s.config.WSAddr, nil, true},
		{s.config.WSSAddr, s.config.WSSConfig, true},
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || len(s.listeners) > 0 {
		return errors.New("mqtt: the server was started before")
	}
	listeners := make([]net.Listener, len(open))
	for i, o := range open {
		if o.addr == "" {
			continue
		}
		listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", o.addr)
		if err != nil {
			for _, l := range s.listeners {
				_ = l.Close()
			}
			s.listeners = nil
			return fmt.Errorf("mqtt: listen: %w", err)
		}
		counted := &countedListener{Listener: listener, server: s, webSocket: o.ws}
		listener = counted
		if o.tls != nil {
			listener = tls.NewListener(counted, o.tls)
		}
		listeners[i] = listener
		s.listeners = append(s.listeners, listener)
	}
	if s.services.Messages != nil {
		s.history = startHistory(s.services.Messages, s.config.BatchSize)
	}
	if s.journal != nil {
		s.journal.start.Do(func() { go s.journal.run() })
	}
	s.wg.Go(s.runExpiry)
	s.wg.Go(s.runWills)
	for i, listener := range listeners {
		if listener == nil {
			continue
		}
		serve := s.accept
		if open[i].ws {
			serve = s.serveWebSocket
		}
		s.wg.Go(func() { serve(listener) })
		slog.Info("mqtt listener started", "addr", listener.Addr().String(), "tls", open[i].tls != nil, "websocket", open[i].ws)
	}
	return nil
}

// Addrs returns the addresses of the open listeners, in the order TCP, TLS, WS, WSS.
func (s *Server) Addrs() []net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	addrs := make([]net.Addr, len(s.listeners))
	for i, l := range s.listeners {
		addrs[i] = l.Addr()
	}
	return addrs
}

func (s *Server) accept(listener net.Listener) {
	var wait time.Duration
	for {
		conn, err := listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil { // for example too many open files: give the system time
			wait = min(max(2*wait, 5*time.Millisecond), maxAcceptWait)
			slog.Error("mqtt accept", "error", err, "retry_in", wait)
			time.Sleep(wait)
			continue
		}
		wait = 0
		if !s.begin() {
			_ = conn.Close()
			continue
		}
		go s.serve(conn, remoteIP(conn))
	}
}

// countedListener applies the connection limits before a peer has sent anything, so a peer that
// stops in a TLS handshake or an HTTP upgrade counts too.
type countedListener struct {
	net.Listener
	server    *Server
	webSocket bool
}

func (l *countedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		counted := &countedConn{Conn: conn, server: l.server}
		// The visitor behind a trusted proxy is known at the upgrade only, see serveWebSocket.
		behindProxy := l.webSocket && l.server.config.TrustedProxies.Trusts(remoteIP(conn))
		if err := l.server.count(counted, !behindProxy); err != nil {
			slog.Warn("mqtt connection refused", "remote", conn.RemoteAddr().String(), "error", err)
			_ = conn.Close()
			continue
		}
		return counted, nil
	}
}

// countedConn gives its place back when it is closed.
type countedConn struct {
	net.Conn
	server *Server
}

func (c *countedConn) Close() error {
	err := c.Conn.Close()
	c.server.mu.Lock()
	defer c.server.mu.Unlock()
	delete(c.server.conns, c)
	return err
}

// CloseWrite tells the peer that nothing more comes. Reading goes on.
func (c *countedConn) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return errors.ErrUnsupported
}

func (s *Server) count(conn *countedConn, limitAddress bool) error {
	if limitAddress && !s.connects.Allow(remoteIP(conn)) {
		return errors.New("too many connections from one address")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return errors.New("the server is stopping")
	}
	if len(s.conns) >= s.config.MaxConnections {
		return errors.New("connection limit reached")
	}
	s.conns[conn] = struct{}{}
	return nil
}

func (s *Server) serveWebSocket(listener net.Listener) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+s.config.WSPath, func(w http.ResponseWriter, r *http.Request) {
		ip := s.config.TrustedProxies.ClientIP(r.RemoteAddr, r.Header)
		if s.config.TrustedProxies.Trusts(r.RemoteAddr) && !s.connects.Allow(ip) {
			slog.Warn("mqtt connection refused", "remote", ip, "error", "too many connections from one address")
			http.Error(w, "too many connections", http.StatusTooManyRequests)
			return
		}
		ws, err := s.upgrader.Upgrade(w, r, nil) // answers the client on an error
		if err != nil {
			slog.Debug("websocket upgrade", "remote", r.RemoteAddr, "error", err)
			return
		}
		ws.SetReadLimit(int64(max(s.config.MaxPacketSize+packetHeaderSize, minWebSocketMessage)))
		conn := &webSocketConn{Conn: ws}
		if !s.begin() {
			_ = conn.Close()
			return
		}
		s.serve(conn, ip)
	})
	server := &http.Server{ // the upgrade removes these deadlines, login sets its own
		Handler:           mux,
		ReadHeaderTimeout: s.config.ConnectTimeout,
		ReadTimeout:       s.config.ConnectTimeout,
		WriteTimeout:      s.config.ConnectTimeout,
		MaxHeaderBytes:    wsHeaderLimit,
	}
	server.SetKeepAlivesEnabled(false) // or a peer could hold a place without a login
	if err := server.Serve(listener); err != nil && !errors.Is(err, net.ErrClosed) {
		slog.Error("websocket listener stopped", "error", err)
	}
}

// begin announces a call of serve, for which Stop waits. It returns false when the server stops.
func (s *Server) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closing {
		s.wg.Add(1)
	}
	return !s.closing
}

// serve runs one connection after begin. A panic ends this connection only.
func (s *Server) serve(conn net.Conn, ip string) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("mqtt connection panic", "ip", ip, "panic", r, "stack", string(debug.Stack()))
		}
		_ = conn.Close()
		s.wg.Done()
	}()
	s.handleConnection(conn, ip)
}

// Stop closes the listeners and all connections and writes the rest of the history and of the
// sessions. It returns when that is done or when ctx ends.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	close(s.stopped)
	for _, l := range s.listeners {
		_ = l.Close()
	}
	s.mu.Unlock()
	s.disconnectAll()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		s.storeStale()
		s.journal.stop()
		if s.history != nil {
			s.history.stop()
		}
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("mqtt: stop: %w", ctx.Err())
	}
}

// disconnectAll closes every connection, also those without a login. While MQTT 5 clients read their
// DISCONNECT, at most for goodbyeTime, the others may wait too.
func (s *Server) disconnectAll() {
	wait := false
	for _, c := range s.snapshot() { // close takes s.mu
		c.close(ReasonServerShuttingDown, "the server is stopping")
		wait = wait || c.isV5()
	}
	closeRest := func() {
		s.mu.Lock()
		open := slices.Collect(maps.Keys(s.conns))
		s.mu.Unlock()
		for _, conn := range open { // Close takes s.mu
			_ = conn.Close()
		}
	}
	if wait {
		time.AfterFunc(goodbyeTime, closeRest)
	} else {
		closeRest()
	}
}

func (s *Server) stopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// ConnectedClient describes a client for the API and the admin panel.
type ConnectedClient struct {
	ID              string    `json:"id"`
	Username        string    `json:"username"`
	ConnectedAt     time.Time `json:"connected_at"`
	LastSeen        time.Time `json:"last_seen"`
	Subscriptions   int       `json:"subscriptions"`
	ProtocolVersion byte      `json:"protocol_version"` // 4 is MQTT 3.1.1, 5 is MQTT 5
	IsConnected     bool      `json:"is_connected"`
}

func (s *Server) snapshot() []*Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	clients := make([]*Client, 0, len(s.clients))
	for _, c := range s.clients {
		clients = append(clients, c)
	}
	return clients
}

// ListClients returns the connected clients.
func (s *Server) ListClients() []ConnectedClient {
	clients := s.snapshot()
	list := make([]ConnectedClient, len(clients))
	for i, c := range clients {
		list[i] = ConnectedClient{
			ID: c.id, Username: c.user, ConnectedAt: c.connectedAt, LastSeen: time.Unix(0, c.lastSeen.Load()).UTC(),
			Subscriptions: s.subs.countOf(s.sessionOf(c.id)), ProtocolVersion: c.version, IsConnected: true,
		}
	}
	return list
}

// DisconnectClient closes the connection of a client and reports whether it had one. The will is
// sent, a persistent session stays, and the client may connect again.
func (s *Server) DisconnectClient(clientID string) bool {
	s.mu.Lock()
	c := s.clients[clientID]
	s.mu.Unlock()
	if c == nil {
		return false
	}
	c.close(ReasonAdministrativeAction, "disconnected by an admin")
	return true
}

// ClientCount returns the number of connected clients.
func (s *Server) ClientCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.clients)
}

// SubscriptionCount returns the number of subscriptions of all sessions, also of clients that are
// away.
func (s *Server) SubscriptionCount() int { return s.subs.count() }

// RetainedMessageCount returns the number of retained messages.
func (s *Server) RetainedMessageCount() int { return s.retained.count() }

// LoadTLSConfig reads a certificate. With clientCAFile every client needs a certificate that
// this CA signed.
func LoadTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load certificate: %w", err)
	}
	config := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if clientCAFile == "" {
		return config, nil
	}
	pem, err := os.ReadFile(clientCAFile) //nolint:gosec // the path is a setting
	if err != nil {
		return nil, fmt.Errorf("load client CA: %w", err)
	}
	config.ClientCAs = x509.NewCertPool()
	if !config.ClientCAs.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("load client CA: no certificate in %s", clientCAFile)
	}
	config.ClientAuth = tls.RequireAndVerifyClientCert
	return config, nil
}
