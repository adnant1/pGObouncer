package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/adnant1/pgobouncer/internal/protocol"
)

func (s *Server) relay(ctx context.Context, client, backend net.Conn) {
	// Framing reads can block while a client or backend is idle, so cancellation
	// closes both sockets to unblock every in-flight read and write.
	relayDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = client.Close()
			_ = backend.Close()
		case <-relayDone:
		}
	}()
	defer close(relayDone)

	s.relayBidirectional(
		ctx,
		client,
		backend,
		func(destination, source net.Conn) error {
			return s.forwardMessages(destination, source, "client_to_backend")
		},
		func(destination, source net.Conn) error {
			return s.forwardMessages(destination, source, "backend_to_client")
		},
	)
}

func (s *Server) forwardMessages(destination, source net.Conn, direction string) error {
	for {
		message, err := protocol.ReadMessage(source, s.maxMessageSize)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read %s message: %w", direction, err)
		}

		s.logMessage(direction, message)
		if _, err := message.WriteTo(destination); err != nil {
			return fmt.Errorf("forward %s message: %w", direction, err)
		}
	}
}

type copyDirection func(destination, source net.Conn) error

func (s *Server) relayBidirectional(
	ctx context.Context,
	client, backend net.Conn,
	clientToBackend, backendToClient copyDirection,
) {
	// TCP is full duplex, so each direction must be copied independently.
	copyResults := make(chan error, 2)
	go runCopyDirection(backend, client, clientToBackend, copyResults)
	go runCopyDirection(client, backend, backendToClient, copyResults)

	for range 2 {
		if err := <-copyResults; err != nil {
			_ = client.Close()
			_ = backend.Close()
			if ctx.Err() == nil {
				s.logger.Debug("connection copy stopped", "error", err)
			}
		}
	}
}

func runCopyDirection(destination, source net.Conn, copy copyDirection, result chan<- error) {
	err := copy(destination, source)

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

func (s *Server) logStartupPacket(packet protocol.StartupPacket) {
	if !s.protocolDebug {
		return
	}
	s.logger.Debug(
		"PostgreSQL startup packet",
		"direction", "client_to_proxy",
		"kind", packet.Kind(),
		"size", packet.Size(),
	)
}

func (s *Server) logEncryptionResponse(kind protocol.StartupKind, result string) {
	if !s.protocolDebug {
		return
	}
	s.logger.Debug(
		"PostgreSQL encryption response",
		"direction", "proxy_to_client",
		"kind", kind,
		"result", result,
	)
}

func (s *Server) logMessage(direction string, message protocol.Message) {
	if !s.protocolDebug {
		return
	}
	s.logger.Debug(
		"PostgreSQL message",
		"direction", direction,
		"type", string(message.Type()),
		"size", message.Size(),
	)
}
