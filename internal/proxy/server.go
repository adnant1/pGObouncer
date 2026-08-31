package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const DefaultMaxMessageSize uint64 = 16 * 1024 * 1024

type ClientAuthMode string

const (
	ClientAuthTrust ClientAuthMode = "trust"
	ClientAuthSCRAM ClientAuthMode = "scram-sha-256"
)

type Config struct {
	BackendAddress          string
	BackendDatabase         string
	BackendUser             string
	BackendPassword         string
	ClientAuthMode          ClientAuthMode
	ClientSCRAMVerifierFile string
	DialTimeout             time.Duration
	MaxMessageSize          uint64
	ProtocolDebug           bool
	MaxBackends             int
	MaxClients              int
	MaxPoolWaiters          int
	PoolAcquireTimeout      time.Duration
	DrainTimeout            time.Duration
}

// ServerStats is a point-in-time snapshot of client and backend usage.
type ServerStats struct {
	ActiveClients          int
	AcceptedConnections    uint64
	RejectedConnections    uint64
	AuthenticationFailures uint64
	BackendAcquireFailures uint64
	FrontendMessages       uint64
	FrontendBytes          uint64
	BackendMessages        uint64
	BackendBytes           uint64
	CompletedTransactions  uint64
	Pool                   PoolStats
}

type serverState int32

const (
	serverInitialized serverState = iota
	serverRunning
	serverDraining
	serverStopped
)

type Server struct {
	backendAddress         string
	backendConfig          *pgconn.Config
	backendDatabase        string
	clientAuthMode         ClientAuthMode
	clientSCRAMVerifiers   *scramVerifierSet
	dialer                 net.Dialer
	logger                 *slog.Logger
	maxMessageSize         uint32
	protocolDebug          bool
	backendPool            *backendPool
	connectionSlots        chan struct{}
	clientSlots            chan struct{}
	activeClients          atomic.Int64
	poolAcquireTimeout     time.Duration
	drainTimeout           time.Duration
	cancellations          *cancellationRegistry
	drainStarted           chan struct{}
	drainOnce              sync.Once
	state                  atomic.Int32
	acceptedConnections    atomic.Uint64
	rejectedConnections    atomic.Uint64
	authenticationFailures atomic.Uint64
	backendAcquireFailures atomic.Uint64
	frontendMessages       atomic.Uint64
	frontendBytes          atomic.Uint64
	backendMessages        atomic.Uint64
	backendBytes           atomic.Uint64
	completedTransactions  atomic.Uint64
}

func NewServer(config Config, logger *slog.Logger) (*Server, error) {
	if config.BackendAddress == "" {
		return nil, errors.New("backend address is required")
	}
	if _, _, err := net.SplitHostPort(config.BackendAddress); err != nil {
		return nil, fmt.Errorf("parse backend address: %w", err)
	}
	if config.BackendDatabase == "" {
		return nil, errors.New("backend database is required")
	}
	if config.BackendUser == "" {
		return nil, errors.New("backend user is required")
	}
	var clientSCRAMVerifiers *scramVerifierSet
	switch config.ClientAuthMode {
	case ClientAuthTrust:
		if config.ClientSCRAMVerifierFile != "" {
			return nil, errors.New("client SCRAM verifier file cannot be used with trust authentication")
		}
	case ClientAuthSCRAM:
		if config.ClientSCRAMVerifierFile == "" {
			return nil, errors.New("client SCRAM verifier file is required for SCRAM-SHA-256 authentication")
		}
		var err error
		clientSCRAMVerifiers, err = loadSCRAMVerifierFile(config.ClientSCRAMVerifierFile)
		if err != nil {
			return nil, fmt.Errorf("load client SCRAM verifiers: %w", err)
		}
	default:
		return nil, fmt.Errorf("unsupported client authentication mode %q", config.ClientAuthMode)
	}
	if config.DialTimeout <= 0 {
		return nil, errors.New("dial timeout must be greater than zero")
	}
	if config.MaxBackends <= 0 {
		return nil, errors.New("maximum backend connections must be greater than zero")
	}
	if config.MaxClients <= 0 {
		return nil, errors.New("maximum client connections must be greater than zero")
	}
	if config.MaxPoolWaiters <= 0 {
		return nil, errors.New("maximum pool waiters must be greater than zero")
	}
	if config.PoolAcquireTimeout <= 0 {
		return nil, errors.New("pool acquisition timeout must be greater than zero")
	}
	if config.DrainTimeout <= 0 {
		return nil, errors.New("drain timeout must be greater than zero")
	}
	if logger == nil {
		return nil, errors.New("logger is required")
	}
	if config.MaxMessageSize == 0 {
		config.MaxMessageSize = DefaultMaxMessageSize
	}
	if config.MaxMessageSize < 8 || config.MaxMessageSize > math.MaxInt32 {
		return nil, fmt.Errorf("maximum message size must be between 8 and %d bytes", uint64(math.MaxInt32))
	}

	dialer := net.Dialer{Timeout: config.DialTimeout}
	backendConfig, err := newBackendConfig(config, dialer.DialContext)
	if err != nil {
		return nil, err
	}

	server := &Server{
		backendAddress:       config.BackendAddress,
		backendConfig:        backendConfig,
		backendDatabase:      config.BackendDatabase,
		clientAuthMode:       config.ClientAuthMode,
		clientSCRAMVerifiers: clientSCRAMVerifiers,
		dialer:               dialer,
		logger:               logger,
		maxMessageSize:       uint32(config.MaxMessageSize),
		protocolDebug:        config.ProtocolDebug,
		connectionSlots:      make(chan struct{}, config.MaxClients+1),
		clientSlots:          make(chan struct{}, config.MaxClients),
		poolAcquireTimeout:   config.PoolAcquireTimeout,
		drainTimeout:         config.DrainTimeout,
		cancellations:        newCancellationRegistry(),
		drainStarted:         make(chan struct{}),
	}
	server.backendPool = newBackendPool(config.MaxBackends, config.MaxPoolWaiters, config.DialTimeout, server.connectBackend)
	return server, nil
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return errors.New("listener is required")
	}
	if err := s.validateListener(listener); err != nil {
		return err
	}
	if !s.state.CompareAndSwap(int32(serverInitialized), int32(serverRunning)) {
		return errors.New("server can only be served once")
	}

	// The parent context begins draining. This separate context is cancelled
	// only after active transactions finish or the drain deadline expires.
	serveCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Accept does not observe contexts, so closing the listener unblocks it
	// when shutdown begins.
	listenerWatcherDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			s.beginDraining()
			_ = listener.Close()
		case <-listenerWatcherDone:
		}
	}()
	defer close(listenerWatcherDone)

	var connections sync.WaitGroup
	for {
		client, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				s.drain(&connections, cancel)
				return nil
			}
			cancel()
			s.backendPool.close()
			connections.Wait()
			s.state.Store(int32(serverStopped))
			return fmt.Errorf("accept client connection: %w", err)
		}
		s.acceptedConnections.Add(1)
		if ctx.Err() != nil {
			_ = client.Close()
			continue
		}

		select {
		case s.connectionSlots <- struct{}{}:
			connections.Go(func() {
				defer func() { <-s.connectionSlots }()
				s.handleConnection(serveCtx, client)
			})
		default:
			s.rejectedConnections.Add(1)
			_ = client.SetWriteDeadline(time.Now().Add(s.dialer.Timeout))
			s.sendClientFatalError(client, tooManyConnectionsCode, "pGObouncer client connection limit reached")
			_ = client.Close()
		}
	}
}

func (s *Server) drain(connections *sync.WaitGroup, cancel context.CancelFunc) {
	s.beginDraining()
	s.logger.Info("proxy draining", "timeout", s.drainTimeout)
	drained := make(chan struct{})
	go func() {
		connections.Wait()
		close(drained)
	}()

	timer := time.NewTimer(s.drainTimeout)
	defer timer.Stop()
	select {
	case <-drained:
	case <-timer.C:
		s.logger.Warn("proxy drain deadline reached", "timeout", s.drainTimeout)
		cancel()
		<-drained
	}
	cancel()
	s.backendPool.close()
	s.state.Store(int32(serverStopped))
	s.logger.Info("proxy drain complete")
}

func (s *Server) beginDraining() {
	s.state.CompareAndSwap(int32(serverRunning), int32(serverDraining))
	s.drainOnce.Do(func() { close(s.drainStarted) })
}

func (s *Server) isDraining() bool {
	return serverState(s.state.Load()) >= serverDraining
}

func (s *Server) admitClient() bool {
	select {
	case s.clientSlots <- struct{}{}:
		s.activeClients.Add(1)
		return true
	default:
		return false
	}
}

func (s *Server) releaseClient() {
	<-s.clientSlots
	s.activeClients.Add(-1)
}

// Stats returns a race-safe snapshot without blocking network operations.
func (s *Server) Stats() ServerStats {
	return ServerStats{
		ActiveClients:          int(s.activeClients.Load()),
		AcceptedConnections:    s.acceptedConnections.Load(),
		RejectedConnections:    s.rejectedConnections.Load(),
		AuthenticationFailures: s.authenticationFailures.Load(),
		BackendAcquireFailures: s.backendAcquireFailures.Load(),
		FrontendMessages:       s.frontendMessages.Load(),
		FrontendBytes:          s.frontendBytes.Load(),
		BackendMessages:        s.backendMessages.Load(),
		BackendBytes:           s.backendBytes.Load(),
		CompletedTransactions:  s.completedTransactions.Load(),
		Pool:                   s.backendPool.stats(),
	}
}

func (s *Server) acquireBackend(ctx context.Context) (*establishedBackend, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, s.poolAcquireTimeout)
	defer cancel()
	backend, err := s.backendPool.acquire(acquireCtx, s.maxMessageSize)
	if err != nil {
		s.backendAcquireFailures.Add(1)
	}
	return backend, err
}

func (s *Server) handleConnection(ctx context.Context, client net.Conn) {
	defer client.Close()

	clientAddress := client.RemoteAddr().String()
	s.logger.Info("client connected", "client", clientAddress)
	defer s.logger.Info("client disconnected", "client", clientAddress)

	if err := s.serveClient(ctx, client); err != nil && ctx.Err() == nil {
		s.logger.Debug("client session stopped", "client", clientAddress, "error", err)
	}
}

func (s *Server) validateListener(listener net.Listener) error {
	if s.clientAuthMode != ClientAuthTrust {
		return nil
	}

	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok || !address.IP.IsLoopback() {
		return fmt.Errorf("client authentication mode %q requires a loopback TCP listener", s.clientAuthMode)
	}
	return nil
}

func newBackendConfig(config Config, dialFunc pgconn.DialFunc) (*pgconn.Config, error) {
	backendURL := url.URL{
		Scheme: "postgres",
		Host:   config.BackendAddress,
		Path:   config.BackendDatabase,
	}
	if config.BackendPassword == "" {
		backendURL.User = url.User(config.BackendUser)
	} else {
		backendURL.User = url.UserPassword(config.BackendUser, config.BackendPassword)
	}
	query := backendURL.Query()
	query.Set("sslmode", "disable")
	backendURL.RawQuery = query.Encode()

	backendConfig, err := pgconn.ParseConfig(backendURL.String())
	if err != nil {
		return nil, fmt.Errorf("parse backend configuration: %w", err)
	}
	backendConfig.ConnectTimeout = config.DialTimeout
	backendConfig.DialFunc = dialFunc
	return backendConfig, nil
}
