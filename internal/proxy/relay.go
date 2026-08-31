package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

var errSessionFeatureNotSupported = errors.New("session-bound protocol feature is not supported")
var errServerDraining = errors.New("server is draining")

const maxPendingMessagesWhileWaiting = 64

type backendRelayState struct {
	latestMessage    uint64
	completedMessage uint64
	cycleEndMessages []uint64
}

func (s *backendRelayState) forwarded(messageType byte) {
	s.latestMessage++
	// Simple Query and Sync are the frontend messages whose protocol cycles end
	// with ReadyForQuery, so each one establishes a release checkpoint.
	if messageType == 'Q' || messageType == 'S' {
		s.cycleEndMessages = append(s.cycleEndMessages, s.latestMessage)
	}
}

func (s *backendRelayState) readyForQuery() bool {
	if len(s.cycleEndMessages) == 0 {
		return false
	}
	s.completedMessage = s.cycleEndMessages[0]
	s.cycleEndMessages = s.cycleEndMessages[1:]
	return true
}

func (s *backendRelayState) certain() bool {
	return s.latestMessage == s.completedMessage
}

type messageReadResult struct {
	message protocol.Message
	err     error
}

// requestedMessageReader performs at most one socket read per request.
// This lets the owner stop a backend reader exactly at ReadyForQuery before
// returning that socket to the pool.
type requestedMessageReader struct {
	requests chan struct{}
	results  chan messageReadResult
	done     chan struct{}
}

func newRequestedMessageReader(connection net.Conn, maxMessageSize uint32) *requestedMessageReader {
	reader := &requestedMessageReader{
		requests: make(chan struct{}, 1),
		results:  make(chan messageReadResult, 1),
		done:     make(chan struct{}),
	}
	go func() {
		defer close(reader.done)
		for range reader.requests {
			message, err := protocol.ReadMessage(connection, maxMessageSize)
			reader.results <- messageReadResult{message: message, err: err}
		}
	}()
	return reader
}

func (r *requestedMessageReader) request() {
	r.requests <- struct{}{}
}

func (r *requestedMessageReader) stop() {
	close(r.requests)
	<-r.done
}

func (s *Server) relayTransactions(
	ctx context.Context,
	client net.Conn,
	clientReader *requestedMessageReader,
	clientReadOutstanding bool,
	session *clientSession,
) error {
	if !clientReadOutstanding {
		clientReader.request()
	}
	defer func() {
		_ = client.Close()
		clientReader.stop()
	}()

	// The reader must be unblocked when the server shuts down while this client
	// is connected but does not currently own a backend.
	relayDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = client.Close()
		case <-relayDone:
		}
	}()
	defer close(relayDone)

	var backend *establishedBackend
	var backendReader *requestedMessageReader
	var backendResults <-chan messageReadResult
	state := new(backendRelayState)
	drainStarted := s.drainStarted

	discardBackend := func() {
		if backend == nil {
			return
		}
		session.clearBackend(backend)
		s.backendPool.discard(backend)
		backendReader.stop()
		backend = nil
		backendReader = nil
		backendResults = nil
	}

	for {
		select {
		case <-drainStarted:
			if backend == nil {
				return nil
			}
			// An owned backend may finish its current transaction before shutdown.
			drainStarted = nil
		case result := <-clientReader.results:
			if result.err != nil {
				discardBackend()
				if errors.Is(result.err, io.EOF) {
					return nil
				}
				return fmt.Errorf("read client message: %w", result.err)
			}

			message := result.message
			s.frontendMessages.Add(1)
			s.frontendBytes.Add(uint64(message.Size()))
			s.logMessage("client_to_proxy", message)
			if err := validateTransactionMessage(message); err != nil {
				discardBackend()
				code := protocolViolationCode
				if errors.Is(err, errSessionFeatureNotSupported) {
					code = featureNotSupportedCode
				}
				s.sendClientFatalError(client, code, err.Error())
				return err
			}
			if message.Type() == 'X' {
				discardBackend()
				return nil
			}

			if backend == nil {
				if s.isDraining() {
					s.sendClientFatalError(client, adminShutdownCode, "pGObouncer is shutting down")
					return errServerDraining
				}
				var pendingClientMessages []protocol.Message
				var endedClientResult *messageReadResult
				var clientReadOutstanding bool
				var err error
				backend, pendingClientMessages, endedClientResult, clientReadOutstanding, err = s.acquireBackendWhileWatchingClient(ctx, clientReader)
				if endedClientResult != nil {
					if errors.Is(endedClientResult.err, io.EOF) || endedClientResult.message.Type() == 'X' {
						return nil
					}
					return fmt.Errorf("read client while waiting for backend: %w", endedClientResult.err)
				}
				if err != nil {
					code, message := clientPoolError(err)
					s.sendClientFatalError(client, code, message)
					return err
				}
				if err := session.assignBackend(backend); err != nil {
					s.backendPool.discard(backend)
					backend = nil
					return err
				}
				state = new(backendRelayState)
				backendReader = newRequestedMessageReader(backend.connection, s.maxMessageSize)
				backendResults = backendReader.results
				backendReader.request()

				messages := []protocol.Message{message}
				messages = append(messages, pendingClientMessages...)
				for _, pendingMessage := range messages {
					if err := validateTransactionMessage(pendingMessage); err != nil {
						discardBackend()
						code := protocolViolationCode
						if errors.Is(err, errSessionFeatureNotSupported) {
							code = featureNotSupportedCode
						}
						s.sendClientFatalError(client, code, err.Error())
						return err
					}
					state.forwarded(pendingMessage.Type())
					if _, err := pendingMessage.WriteTo(backend.connection); err != nil {
						discardBackend()
						return fmt.Errorf("forward client message: %w", err)
					}
					s.logMessage("proxy_to_backend", pendingMessage)
				}
				if !clientReadOutstanding {
					clientReader.request()
				}
				continue
			}

			state.forwarded(message.Type())
			if _, err := message.WriteTo(backend.connection); err != nil {
				discardBackend()
				return fmt.Errorf("forward client message: %w", err)
			}
			s.logMessage("proxy_to_backend", message)
			clientReader.request()

		case result := <-backendResults:
			if result.err != nil {
				discardBackend()
				return fmt.Errorf("read backend message: %w", result.err)
			}

			message := result.message
			s.backendMessages.Add(1)
			s.backendBytes.Add(uint64(message.Size()))
			status, readyForQuery := message.ReadyForQueryStatus()
			if readyForQuery {
				if status != 'I' && status != 'T' && status != 'E' {
					discardBackend()
					return fmt.Errorf("backend reported invalid transaction status %q", status)
				}
				backend.transactionStatus = status
				if !state.readyForQuery() {
					discardBackend()
					return errors.New("backend sent ReadyForQuery without a frontend protocol boundary")
				}
			}
			s.logMessage("backend_to_client", message)
			if _, err := message.WriteTo(client); err != nil {
				discardBackend()
				return fmt.Errorf("forward backend message: %w", err)
			}

			if readyForQuery && status == 'I' && state.certain() {
				backendReader.stop()
				session.clearBackend(backend)
				s.backendPool.release(backend)
				backend = nil
				backendReader = nil
				backendResults = nil
				s.completedTransactions.Add(1)
				if s.isDraining() {
					return nil
				}
				continue
			}
			backendReader.request()
		}
	}
}

type backendAcquireResult struct {
	backend *establishedBackend
	err     error
}

func (s *Server) acquireBackendWhileWatchingClient(
	ctx context.Context,
	clientReader *requestedMessageReader,
) (*establishedBackend, []protocol.Message, *messageReadResult, bool, error) {
	if s.isDraining() {
		return nil, nil, nil, false, errServerDraining
	}
	acquireCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	acquireResult := make(chan backendAcquireResult, 1)
	go func() {
		backend, err := s.acquireBackend(acquireCtx)
		acquireResult <- backendAcquireResult{backend: backend, err: err}
	}()

	pendingMessages := make([]protocol.Message, 0, 8)
	pendingBytes := 0
	clientReadOutstanding := true
	clientReader.request()
	for {
		select {
		case <-s.drainStarted:
			cancel()
			result := <-acquireResult
			if result.backend != nil {
				s.backendPool.release(result.backend)
			}
			return nil, nil, nil, false, errServerDraining
		case result := <-acquireResult:
			if s.isDraining() {
				if result.backend != nil {
					s.backendPool.release(result.backend)
				}
				return nil, nil, nil, false, errServerDraining
			}
			return result.backend, pendingMessages, nil, clientReadOutstanding, result.err
		case clientResult := <-clientReader.results:
			clientReadOutstanding = false
			if clientConnectionEnded(clientResult) {
				cancel()
				result := <-acquireResult
				if result.backend != nil {
					s.backendPool.release(result.backend)
				}
				return nil, nil, &clientResult, false, nil
			}

			pendingMessages = append(pendingMessages, clientResult.message)
			pendingBytes += clientResult.message.Size()
			if len(pendingMessages) < maxPendingMessagesWhileWaiting && pendingBytes < int(s.maxMessageSize) {
				clientReader.request()
				clientReadOutstanding = true
			}
		}
	}
}

func clientConnectionEnded(result messageReadResult) bool {
	if result.err != nil {
		return true
	}
	return result.message.Type() == 'X' && validateTransactionMessage(result.message) == nil
}

func clientPoolError(err error) (string, string) {
	if errors.Is(err, errServerDraining) {
		return adminShutdownCode, "pGObouncer is shutting down"
	}
	if errors.Is(err, errPoolQueueFull) {
		return tooManyConnectionsCode, "pGObouncer backend wait queue is full"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return queryCanceledCode, "pGObouncer backend acquisition timed out"
	}
	return clientBackendError(err)
}

func validateTransactionMessage(message protocol.Message) error {
	switch message.Type() {
	case 'X':
		if message.Size() != 5 {
			return errors.New("Terminate message contains an unexpected body")
		}
	case 'P':
		parsed := new(pgproto3.Parse)
		if err := parsed.Decode(message.Body()); err != nil {
			return fmt.Errorf("decode Parse message: %w", err)
		}
		if parsed.Name != "" {
			return fmt.Errorf("%w: named prepared statements", errSessionFeatureNotSupported)
		}
	case 'B':
		bind := new(pgproto3.Bind)
		if err := bind.Decode(message.Body()); err != nil {
			return fmt.Errorf("decode Bind message: %w", err)
		}
		if bind.PreparedStatement != "" || bind.DestinationPortal != "" {
			return fmt.Errorf("%w: named prepared statements and portals", errSessionFeatureNotSupported)
		}
	case 'D':
		describe := new(pgproto3.Describe)
		if err := describe.Decode(message.Body()); err != nil {
			return fmt.Errorf("decode Describe message: %w", err)
		}
		if describe.Name != "" {
			return fmt.Errorf("%w: named prepared statements and portals", errSessionFeatureNotSupported)
		}
	case 'E':
		execute := new(pgproto3.Execute)
		if err := execute.Decode(message.Body()); err != nil {
			return fmt.Errorf("decode Execute message: %w", err)
		}
		if execute.Portal != "" {
			return fmt.Errorf("%w: named portals", errSessionFeatureNotSupported)
		}
	case 'C':
		closeMessage := new(pgproto3.Close)
		if err := closeMessage.Decode(message.Body()); err != nil {
			return fmt.Errorf("decode Close message: %w", err)
		}
		if closeMessage.Name != "" {
			return fmt.Errorf("%w: named prepared statements and portals", errSessionFeatureNotSupported)
		}
	case 'F':
		return fmt.Errorf("%w: function call protocol", errSessionFeatureNotSupported)
	}
	return nil
}

func isConnectionEnd(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed)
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
