package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sync"
	"time"
)

const DefaultMaxMessageSize uint64 = 16 * 1024 * 1024

type Config struct {
	BackendAddress string
	DialTimeout    time.Duration
	MaxMessageSize uint64
	ProtocolDebug  bool
}

type Server struct {
	backendAddress string
	dialer         net.Dialer
	logger         *slog.Logger
	maxMessageSize uint32
	protocolDebug  bool
}

func NewServer(config Config, logger *slog.Logger) (*Server, error) {
	if config.BackendAddress == "" {
		return nil, errors.New("backend address is required")
	}
	if config.DialTimeout <= 0 {
		return nil, errors.New("dial timeout must be greater than zero")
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

	return &Server{
		backendAddress: config.BackendAddress,
		dialer: net.Dialer{
			Timeout: config.DialTimeout,
		},
		logger:         logger,
		maxMessageSize: uint32(config.MaxMessageSize),
		protocolDebug:  config.ProtocolDebug,
	}, nil
}

func (s *Server) Serve(ctx context.Context, listener net.Listener) error {
	if listener == nil {
		return errors.New("listener is required")
	}

	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Accept does not observe contexts, so closing the listener unblocks it
	// when shutdown begins.
	listenerWatcherDone := make(chan struct{})
	go func() {
		select {
		case <-serveCtx.Done():
			_ = listener.Close()
		case <-listenerWatcherDone:
		}
	}()
	defer close(listenerWatcherDone)

	var connections sync.WaitGroup
	for {
		client, err := listener.Accept()
		if err != nil {
			cancel()
			connections.Wait()
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept client connection: %w", err)
		}

		connections.Go(func() {
			s.handleConnection(serveCtx, client)
		})
	}
}

func (s *Server) handleConnection(ctx context.Context, client net.Conn) {
	defer client.Close()

	clientAddress := client.RemoteAddr().String()
	s.logger.Info("client connected", "client", clientAddress)
	defer s.logger.Info("client disconnected", "client", clientAddress)

	backend, err := s.dialer.DialContext(ctx, "tcp", s.backendAddress)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Error("connect to PostgreSQL", "client", clientAddress, "backend", s.backendAddress, "error", err)
		}
		return
	}
	defer backend.Close()

	s.relay(ctx, client, backend)
}
