package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

const (
	protocolViolationCode   = "08P01"
	invalidCatalogCode      = "3D000"
	connectionFailureCode   = "08006"
	featureNotSupportedCode = "0A000"
	tooManyConnectionsCode  = "53300"
	queryCanceledCode       = "57014"
	invalidPasswordCode     = "28P01"
	adminShutdownCode       = "57P01"
)

type establishedBackend struct {
	connection        net.Conn
	parameterStatuses map[string]string
	processID         uint32
	secretKey         []byte
	transactionStatus byte
}

func (s *Server) serveClient(ctx context.Context, client net.Conn) error {
	// Startup reads can block before a backend exists, so the client socket must
	// observe server cancellation independently from the later relay.
	startupDone := make(chan struct{})
	startupWatcherActive := true
	go func() {
		select {
		case <-ctx.Done():
			_ = client.Close()
		case <-s.drainStarted:
			_ = client.Close()
		case <-startupDone:
		}
	}()
	defer func() {
		if startupWatcherActive {
			close(startupDone)
		}
	}()

	packet, startup, cancellation, err := s.receiveClientStartup(client)
	if err != nil {
		s.sendClientFatalError(client, protocolViolationCode, "invalid PostgreSQL startup message")
		return err
	}
	if cancellation {
		return s.forwardCancellation(ctx, packet)
	}
	if !s.admitClient() {
		s.rejectedConnections.Add(1)
		s.sendClientFatalError(client, tooManyConnectionsCode, "pGObouncer client connection limit reached")
		return errors.New("client connection limit reached")
	}
	defer s.releaseClient()
	if startup.Database != s.backendDatabase {
		message := fmt.Sprintf("database %q is not configured", startup.Database)
		s.sendClientFatalError(client, invalidCatalogCode, message)
		return errors.New(message)
	}
	session, err := s.cancellations.register()
	if err != nil {
		s.sendClientFatalError(client, connectionFailureCode, "pGObouncer could not create a cancellation identity")
		return err
	}
	defer s.cancellations.unregister(session)
	// Authenticate before checkout so invalid clients cannot consume backends.
	if err := s.authenticateClient(client, startup.User); err != nil {
		if errors.Is(err, errClientAuthentication) {
			s.authenticationFailures.Add(1)
		}
		if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
			s.sendClientFatalError(client, invalidPasswordCode, fmt.Sprintf("password authentication failed for user %q", startup.User))
		}
		return fmt.Errorf("authenticate client: %w", err)
	}

	clientReader := newRequestedMessageReader(client, s.maxMessageSize)
	clientReaderOwned := true
	defer func() {
		if clientReaderOwned {
			_ = client.Close()
			clientReader.stop()
		}
	}()
	backend, pendingMessages, endedClientResult, clientReadOutstanding, err := s.acquireBackendWhileWatchingClient(ctx, clientReader)
	if endedClientResult != nil {
		if errors.Is(endedClientResult.err, io.EOF) || endedClientResult.message.Type() == 'X' {
			return nil
		}
		return fmt.Errorf("read client while waiting for startup backend: %w", endedClientResult.err)
	}
	if err != nil {
		s.logger.Error("establish PostgreSQL backend connection", "backend", s.backendAddress, "error", err)
		code, message := clientPoolError(err)
		s.sendClientFatalError(client, code, message)
		return err
	}
	if len(pendingMessages) > 0 {
		s.backendPool.release(backend)
		s.sendClientFatalError(client, protocolViolationCode, "client sent protocol traffic before startup completed")
		return errors.New("client sent protocol traffic before startup completed")
	}

	if err := s.completeClientStartup(client, backend, session); err != nil {
		s.backendPool.release(backend)
		return err
	}
	s.backendPool.release(backend)

	close(startupDone)
	startupWatcherActive = false
	clientReaderOwned = false
	return s.relayTransactions(ctx, client, clientReader, clientReadOutstanding, session)
}

func (s *Server) receiveClientStartup(client net.Conn) (protocol.StartupPacket, protocol.Startup, bool, error) {
	for {
		packet, err := protocol.ReadStartupPacket(client, s.maxMessageSize)
		if err != nil {
			return protocol.StartupPacket{}, protocol.Startup{}, false, fmt.Errorf("read client startup packet: %w", err)
		}
		s.logStartupPacket(packet)

		switch packet.Kind() {
		case protocol.SSLRequest, protocol.GSSENCRequest:
			if err := writeBytes(client, []byte{'N'}); err != nil {
				return protocol.StartupPacket{}, protocol.Startup{}, false, fmt.Errorf("reject client %s: %w", packet.Kind(), err)
			}
			s.logEncryptionResponse(packet.Kind(), "rejected")
			continue
		case protocol.CancelRequest:
			return packet, protocol.Startup{}, true, nil
		default:
			startup, err := protocol.ParseStartup(packet)
			if err != nil {
				return protocol.StartupPacket{}, protocol.Startup{}, false, err
			}
			return packet, startup, false, nil
		}
	}
}

func (s *Server) connectBackend(ctx context.Context) (*establishedBackend, error) {
	connection, err := pgconn.ConnectConfig(ctx, s.backendConfig.Copy())
	if err != nil {
		return nil, err
	}
	closeConnection := true
	defer func() {
		if closeConnection {
			_ = connection.Close(ctx)
		}
	}()

	if err := connection.SyncConn(ctx); err != nil {
		return nil, fmt.Errorf("synchronize authenticated backend connection: %w", err)
	}
	hijacked, err := connection.Hijack()
	if err != nil {
		return nil, fmt.Errorf("take ownership of authenticated backend connection: %w", err)
	}
	closeConnection = false

	if hijacked.TxStatus != 'I' {
		_ = hijacked.Conn.Close()
		return nil, fmt.Errorf("authenticated backend is not idle: transaction status %q", hijacked.TxStatus)
	}

	return &establishedBackend{
		connection:        hijacked.Conn,
		parameterStatuses: hijacked.ParameterStatuses,
		processID:         hijacked.PID,
		secretKey:         hijacked.SecretKey,
		transactionStatus: hijacked.TxStatus,
	}, nil
}

func (s *Server) completeClientStartup(client net.Conn, backend *establishedBackend, session *clientSession) error {
	messages := []pgproto3.BackendMessage{&pgproto3.AuthenticationOk{}}

	parameterNames := make([]string, 0, len(backend.parameterStatuses))
	for name := range backend.parameterStatuses {
		parameterNames = append(parameterNames, name)
	}
	sort.Strings(parameterNames)
	for _, name := range parameterNames {
		messages = append(messages, &pgproto3.ParameterStatus{
			Name:  name,
			Value: backend.parameterStatuses[name],
		})
	}

	processID, secretKey := session.startupKey()
	messages = append(
		messages,
		&pgproto3.BackendKeyData{ProcessID: processID, SecretKey: secretKey},
		&pgproto3.ReadyForQuery{TxStatus: backend.transactionStatus},
	)
	if err := writeBackendMessages(client, messages...); err != nil {
		return fmt.Errorf("complete client startup: %w", err)
	}
	return nil
}

func (s *Server) sendClientFatalError(client net.Conn, code, message string) {
	errorResponse := &pgproto3.ErrorResponse{
		Severity:            "FATAL",
		SeverityUnlocalized: "FATAL",
		Code:                code,
		Message:             message,
	}
	if err := writeBackendMessages(client, errorResponse); err != nil {
		s.logger.Debug("send client error", "error", err)
	}
}

func clientBackendError(err error) (string, string) {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		return postgresError.Code, "PostgreSQL backend rejected the connection: " + postgresError.Message
	}
	return connectionFailureCode, "pGObouncer could not establish a PostgreSQL backend connection"
}

func writeBackendMessages(writer io.Writer, messages ...pgproto3.BackendMessage) error {
	encoded := make([]byte, 0, 256)
	for _, message := range messages {
		var err error
		encoded, err = message.Encode(encoded)
		if err != nil {
			return fmt.Errorf("encode backend message: %w", err)
		}
	}
	return writeBytes(writer, encoded)
}

func writeBytes(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		written, err := writer.Write(data)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}
