package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/adnant1/pgobouncer/internal/protocol"
)

type relayMode uint8

const (
	framedRelay relayMode = iota
	rawRelay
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

	mode, err := s.forwardStartup(client, backend)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Debug("PostgreSQL startup forwarding stopped", "error", err)
		}
		return
	}

	if mode == rawRelay {
		s.relayBidirectional(ctx, client, backend, rawCopy, rawCopy)
		return
	}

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

func (s *Server) forwardStartup(client, backend net.Conn) (relayMode, error) {
	for {
		packet, err := protocol.ReadStartupPacket(client, s.maxMessageSize)
		if err != nil {
			return framedRelay, fmt.Errorf("read client startup packet: %w", err)
		}
		s.logStartupPacket(packet)

		if _, err := packet.WriteTo(backend); err != nil {
			return framedRelay, fmt.Errorf("forward client startup packet: %w", err)
		}

		switch packet.Kind() {
		case protocol.SSLRequest, protocol.GSSENCRequest:
			mode, retryStartup, err := s.forwardEncryptionResponse(packet.Kind(), client, backend)
			if err != nil {
				return framedRelay, err
			}
			if retryStartup {
				continue
			}
			return mode, nil
		case protocol.CancelRequest:
			return rawRelay, nil
		default:
			return framedRelay, nil
		}
	}
}

func (s *Server) forwardEncryptionResponse(kind protocol.StartupKind, client, backend net.Conn) (relayMode, bool, error) {
	var response [1]byte
	if _, err := io.ReadFull(backend, response[:]); err != nil {
		return framedRelay, false, fmt.Errorf("read backend response to %s: %w", kind, err)
	}
	written, err := client.Write(response[:])
	if err != nil {
		return framedRelay, false, fmt.Errorf("forward backend response to %s: %w", kind, err)
	}
	if written != len(response) {
		return framedRelay, false, fmt.Errorf("forward backend response to %s: %w", kind, io.ErrShortWrite)
	}

	if response[0] == 'N' {
		s.logEncryptionResponse(kind, "rejected")
		return framedRelay, true, nil
	}
	if kind == protocol.SSLRequest && response[0] == 'S' {
		s.logEncryptionResponse(kind, "accepted")
		return rawRelay, false, nil
	}
	if kind == protocol.GSSENCRequest && response[0] == 'G' {
		s.logEncryptionResponse(kind, "accepted")
		return rawRelay, false, nil
	}
	if response[0] == 'E' {
		s.logEncryptionResponse(kind, "error")
		return rawRelay, false, nil
	}

	return framedRelay, false, fmt.Errorf("unexpected backend response %q to %s", response[0], kind)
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

func rawCopy(destination, source net.Conn) error {
	_, err := io.Copy(destination, source)
	return err
}

func (s *Server) logStartupPacket(packet protocol.StartupPacket) {
	if !s.protocolDebug {
		return
	}
	s.logger.Debug(
		"PostgreSQL startup packet",
		"direction", "client_to_backend",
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
		"direction", "backend_to_client",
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
