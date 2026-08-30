package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/adnant1/pgobouncer/internal/protocol"
)

type relayResult struct {
	direction        string
	cleanTerminate   bool
	transactionState byte
	err              error
}

type backendRelayState struct {
	mu               sync.Mutex
	latestMessage    uint64
	completedMessage uint64
	cycleEndMessages []uint64
}

func (s *backendRelayState) forwarded(messageType byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.latestMessage++
	// Simple Query and Sync are the frontend messages whose protocol cycles end
	// with ReadyForQuery, so each one establishes a reuse checkpoint.
	if messageType == 'Q' || messageType == 'S' {
		s.cycleEndMessages = append(s.cycleEndMessages, s.latestMessage)
	}
}

func (s *backendRelayState) readyForQuery() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.cycleEndMessages) == 0 {
		return
	}
	s.completedMessage = s.cycleEndMessages[0]
	s.cycleEndMessages = s.cycleEndMessages[1:]
}

func (s *backendRelayState) certain() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latestMessage == s.completedMessage
}

func (s *Server) relay(ctx context.Context, client net.Conn, backend *establishedBackend) bool {
	// Framing reads can block while a client or backend is idle, so cancellation
	// closes both sockets to unblock every in-flight read and write.
	relayDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = client.Close()
			_ = backend.connection.Close()
		case <-relayDone:
		}
	}()
	defer close(relayDone)

	results := make(chan relayResult, 2)
	state := new(backendRelayState)
	go func() {
		cleanTerminate, err := s.forwardFrontendMessages(backend.connection, client, state)
		results <- relayResult{direction: "client_to_backend", cleanTerminate: cleanTerminate, err: err}
	}()
	go func() {
		status, err := s.forwardBackendMessages(client, backend.connection, backend.transactionStatus, state)
		results <- relayResult{direction: "backend_to_client", transactionState: status, err: err}
	}()

	first := <-results
	if first.direction == "client_to_backend" && first.cleanTerminate {
		// A client sends Terminate only after it has consumed its final response.
		// Interrupt the backend's idle read without closing the reusable socket.
		_ = backend.connection.SetReadDeadline(time.Now())
		second := <-results
		_ = backend.connection.SetReadDeadline(time.Time{})
		backend.transactionStatus = second.transactionState
		return second.err != nil && isTimeout(second.err) && backend.transactionStatus == 'I' && state.certain()
	}

	_ = client.Close()
	_ = backend.connection.Close()
	second := <-results
	s.logRelayError(ctx, first)
	s.logRelayError(ctx, second)
	return false
}

func (s *Server) forwardFrontendMessages(backend, client net.Conn, state *backendRelayState) (bool, error) {
	for {
		message, err := protocol.ReadMessage(client, s.maxMessageSize)
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("read client_to_backend message: %w", err)
		}

		s.logMessage("client_to_backend", message)
		if message.Type() == 'X' {
			return true, nil
		}
		state.forwarded(message.Type())
		if _, err := message.WriteTo(backend); err != nil {
			return false, fmt.Errorf("forward client_to_backend message: %w", err)
		}
	}
}

func (s *Server) forwardBackendMessages(client, backend net.Conn, transactionStatus byte, state *backendRelayState) (byte, error) {
	for {
		message, err := protocol.ReadMessage(backend, s.maxMessageSize)
		if err != nil {
			return transactionStatus, fmt.Errorf("read backend_to_client message: %w", err)
		}

		if status, ok := message.ReadyForQueryStatus(); ok {
			transactionStatus = status
			state.readyForQuery()
		}
		s.logMessage("backend_to_client", message)
		if _, err := message.WriteTo(client); err != nil {
			return transactionStatus, fmt.Errorf("forward backend_to_client message: %w", err)
		}
	}
}

func (s *Server) logRelayError(ctx context.Context, result relayResult) {
	if result.err != nil && ctx.Err() == nil && !isConnectionEnd(result.err) {
		s.logger.Debug("connection relay stopped", "direction", result.direction, "error", result.err)
	}
}

func isConnectionEnd(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed)
}

func isTimeout(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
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
