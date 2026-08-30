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

func (s *Server) relayTransactions(ctx context.Context, client net.Conn) error {
	clientReader := newRequestedMessageReader(client, s.maxMessageSize)
	clientReader.request()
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

	discardBackend := func() {
		if backend == nil {
			return
		}
		s.backendPool.discard(backend)
		backendReader.stop()
		backend = nil
		backendReader = nil
		backendResults = nil
	}

	for {
		select {
		case result := <-clientReader.results:
			if result.err != nil {
				discardBackend()
				if errors.Is(result.err, io.EOF) {
					return nil
				}
				return fmt.Errorf("read client message: %w", result.err)
			}

			message := result.message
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
				var err error
				backend, err = s.backendPool.acquire(ctx, s.maxMessageSize)
				if err != nil {
					code, message := clientBackendError(err)
					s.sendClientFatalError(client, code, message)
					return err
				}
				state = new(backendRelayState)
				backendReader = newRequestedMessageReader(backend.connection, s.maxMessageSize)
				backendResults = backendReader.results
				backendReader.request()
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
				s.backendPool.release(backend)
				backend = nil
				backendReader = nil
				backendResults = nil
				continue
			}
			backendReader.request()
		}
	}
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
