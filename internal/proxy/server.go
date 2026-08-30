package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
)

type Config struct {
	BackendAddress string
	DialTimeout    time.Duration
}

type Server struct {
	backendAddress string
	dialer         net.Dialer
	logger         *slog.Logger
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

	return &Server{
		backendAddress: config.BackendAddress,
		dialer: net.Dialer{
			Timeout: config.DialTimeout,
		},
		logger: logger,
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

func (s *Server) relay(ctx context.Context, client, backend net.Conn) {
	// TCP is full duplex, so each direction must be copied independently.
	copyResults := make(chan error, 2)
	go copyConnection(backend, client, copyResults)
	go copyConnection(client, backend, copyResults)

	ctxDone := ctx.Done()
	for completed := 0; completed < 2; {
		select {
		case err := <-copyResults:
			completed++
			if err != nil {
				_ = client.Close()
				_ = backend.Close()
				if ctx.Err() == nil {
					s.logger.Debug("connection copy stopped", "error", err)
				}
			}
		case <-ctxDone:
			_ = client.Close()
			_ = backend.Close()
			// A nil channel disables this case while both copy goroutines exit.
			ctxDone = nil
		}
	}
}

func copyConnection(destination, source net.Conn, result chan<- error) {
	_, err := io.Copy(destination, source)

	// Propagate EOF in this direction without interrupting bytes still flowing
	// in the opposite direction.
	if tcpDestination, ok := destination.(*net.TCPConn); ok {
		_ = tcpDestination.CloseWrite()
	}
	if tcpSource, ok := source.(*net.TCPConn); ok {
		_ = tcpSource.CloseRead()
	}

	result <- err
}
