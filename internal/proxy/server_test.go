package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

func TestServerForwardsTraffic(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	connection, err := openTestClient(proxyAddress)
	if err != nil {
		t.Fatalf("connect test client: %v", err)
	}
	defer connection.Close()

	message := wireMessage('Q', []byte("select 1\x00"))
	if _, err := connection.Write(message); err != nil {
		t.Fatalf("write to proxy: %v", err)
	}

	received := make([]byte, len(message))
	if _, err := io.ReadFull(connection, received); err != nil {
		t.Fatalf("read from proxy: %v", err)
	}
	if string(received) != string(message) {
		t.Fatalf("received %q, want %q", received, message)
	}
}

func TestServerHandlesConcurrentClients(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	const clientCount = 10
	var clients sync.WaitGroup
	for clientNumber := range clientCount {
		clients.Add(1)
		go func() {
			defer clients.Done()

			connection, err := openTestClient(proxyAddress)
			if err != nil {
				t.Errorf("client %d: connect: %v", clientNumber, err)
				return
			}
			defer connection.Close()

			message := wireMessage('Q', []byte{byte(clientNumber), 0})
			if _, err := connection.Write(message); err != nil {
				t.Errorf("client %d: write to proxy: %v", clientNumber, err)
				return
			}

			received := make([]byte, len(message))
			if _, err := io.ReadFull(connection, received); err != nil {
				t.Errorf("client %d: read from proxy: %v", clientNumber, err)
				return
			}
			if string(received) != string(message) {
				t.Errorf("client %d: received %v, want %v", clientNumber, received, message)
			}
		}()
	}

	clients.Wait()
}

func TestServerShutdownClosesActiveConnections(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()

	server, err := NewServer(testServerConfig(backendAddress), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("create server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- server.Serve(ctx, listener)
	}()

	connection, err := openTestClient(listener.Addr().String())
	if err != nil {
		t.Fatalf("connect test client: %v", err)
	}
	defer connection.Close()

	cancel()

	select {
	case err := <-serveResult:
		if err != nil {
			t.Fatalf("serve returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not stop after cancellation")
	}

	if err := connection.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, err := connection.Read(make([]byte, 1)); err == nil {
		t.Fatal("active client connection remained open after shutdown")
	}
}

func TestServerRejectsClientSSLAndContinuesStartup(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	connection, err := net.Dial("tcp", proxyAddress)
	if err != nil {
		t.Fatalf("connect to proxy: %v", err)
	}
	defer connection.Close()

	if _, err := connection.Write(wireStartupPacket(80877103, nil)); err != nil {
		t.Fatalf("write SSL request: %v", err)
	}
	response := make([]byte, 1)
	if _, err := io.ReadFull(connection, response); err != nil {
		t.Fatalf("read SSL response: %v", err)
	}
	if response[0] != 'N' {
		t.Fatalf("SSL response = %q, want N", response[0])
	}

	if err := writeTestStartup(connection); err != nil {
		t.Fatalf("write startup packet: %v", err)
	}
	if err := readUntilReadyForQuery(connection); err != nil {
		t.Fatalf("complete startup: %v", err)
	}

	query := wireMessage('Q', []byte("select 1\x00"))
	if _, err := connection.Write(query); err != nil {
		t.Fatalf("write query: %v", err)
	}
	received := make([]byte, len(query))
	if _, err := io.ReadFull(connection, received); err != nil {
		t.Fatalf("read query response: %v", err)
	}
	if !bytes.Equal(received, query) {
		t.Fatalf("received %v, want %v", received, query)
	}
}

func TestClientStartupUsesAuthenticatedBackendMetadata(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	connection, err := net.Dial("tcp", proxyAddress)
	if err != nil {
		t.Fatalf("connect to proxy: %v", err)
	}
	defer connection.Close()
	if err := writeTestStartup(connection); err != nil {
		t.Fatalf("write startup packet: %v", err)
	}

	frontend := pgproto3.NewFrontend(connection, connection)
	var authenticated, receivedParameter, receivedKey bool
	for {
		message, err := frontend.Receive()
		if err != nil {
			t.Fatalf("receive startup response: %v", err)
		}

		switch message := message.(type) {
		case *pgproto3.AuthenticationOk:
			authenticated = true
		case *pgproto3.ParameterStatus:
			if message.Name == "server_version" && message.Value == "test" {
				receivedParameter = true
			}
		case *pgproto3.BackendKeyData:
			receivedKey = message.ProcessID != 0 && len(message.SecretKey) == 4 && !bytes.Equal(message.SecretKey, []byte{0, 0, 0, 0})
		case *pgproto3.ReadyForQuery:
			if message.TxStatus != 'I' {
				t.Fatalf("transaction status = %q, want I", message.TxStatus)
			}
			if !authenticated || !receivedParameter || !receivedKey {
				t.Fatalf("startup metadata incomplete: auth=%t parameter=%t key=%t", authenticated, receivedParameter, receivedKey)
			}
			return
		}
	}
}

func TestServerReturnsProtocolErrorForInvalidStartup(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	connection, err := net.Dial("tcp", proxyAddress)
	if err != nil {
		t.Fatalf("connect to proxy: %v", err)
	}
	defer connection.Close()
	if _, err := connection.Write(wireStartupPacket(196609, []byte("user\x00test-client\x00\x00"))); err != nil {
		t.Fatalf("write invalid startup packet: %v", err)
	}

	frontend := pgproto3.NewFrontend(connection, connection)
	message, err := frontend.Receive()
	if err != nil {
		t.Fatalf("receive startup error: %v", err)
	}
	errorResponse, ok := message.(*pgproto3.ErrorResponse)
	if !ok {
		t.Fatalf("startup response type = %T, want ErrorResponse", message)
	}
	if errorResponse.Code != protocolViolationCode {
		t.Fatalf("error code = %s, want %s", errorResponse.Code, protocolViolationCode)
	}
}

func TestServerIgnoresUnknownCancellationKey(t *testing.T) {
	backendAddress, cancellation, stopBackend := startCancellationBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	connection, err := net.Dial("tcp", proxyAddress)
	if err != nil {
		t.Fatalf("connect to proxy: %v", err)
	}
	defer connection.Close()

	payload := make([]byte, 8)
	binary.BigEndian.PutUint32(payload, 1234)
	binary.BigEndian.PutUint32(payload[4:], 5678)
	if _, err := connection.Write(wireStartupPacket(80877102, payload)); err != nil {
		t.Fatalf("write cancellation request: %v", err)
	}

	select {
	case packet := <-cancellation:
		t.Fatalf("unknown cancellation key was forwarded: kind=%q size=%d", packet.Kind(), packet.Size())
	case <-time.After(50 * time.Millisecond):
	}
}

func TestServerTranslatesClientCancellationKey(t *testing.T) {
	backendAddress, cancellation, stopBackend := startCancellationBackend(t)
	defer stopBackend()
	server, err := NewServer(
		testServerConfig(backendAddress),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	session, err := server.cancellations.register()
	if err != nil {
		t.Fatalf("register client session: %v", err)
	}
	defer server.cancellations.unregister(session)
	backend := &establishedBackend{processID: 1234, secretKey: []byte{0, 0, 0, 1}}
	if err := session.assignBackend(backend); err != nil {
		t.Fatalf("assign backend: %v", err)
	}
	clientPacket := clientCancellationPacket(t, session)
	if err := server.forwardCancellation(context.Background(), clientPacket); err != nil {
		t.Fatalf("forward translated cancellation: %v", err)
	}

	select {
	case packet := <-cancellation:
		processID, secretKey, err := packet.CancellationKey()
		if err != nil {
			t.Fatalf("read backend cancellation key: %v", err)
		}
		if processID != 1234 || !bytes.Equal(secretKey, []byte{0, 0, 0, 1}) {
			t.Fatalf("backend cancellation key = %d, %v", processID, secretKey)
		}
	case <-time.After(time.Second):
		t.Fatal("backend did not receive translated cancellation request")
	}
}

func TestProtocolDebugLoggingExcludesMessagePayloads(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	config := testServerConfig("127.0.0.1:5432")
	config.ProtocolDebug = true
	server, err := NewServer(config, logger)
	if err != nil {
		t.Fatalf("create server: %v", err)
	}

	const secret = "secret-value-that-must-not-be-logged"
	startup, err := protocol.ReadStartupPacket(
		bytes.NewReader(wireStartupPacket(196608, []byte("user\x00"+secret+"\x00\x00"))),
		1024,
	)
	if err != nil {
		t.Fatalf("read startup packet: %v", err)
	}
	message, err := protocol.ReadMessage(bytes.NewReader(wireMessage('Q', []byte(secret+"\x00"))), 1024)
	if err != nil {
		t.Fatalf("read message: %v", err)
	}

	server.logStartupPacket(startup)
	server.logMessage("client_to_backend", message)

	logOutput := logs.String()
	if strings.Contains(logOutput, secret) {
		t.Fatalf("protocol logs contain message payload: %s", logOutput)
	}
	if !strings.Contains(logOutput, "type=Q") || !strings.Contains(logOutput, "kind=startup") {
		t.Fatalf("protocol logs do not contain expected metadata: %s", logOutput)
	}
}

func TestNewServerValidatesConfiguration(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	validConfig := testServerConfig("127.0.0.1:5432")

	tests := []struct {
		name   string
		config Config
		logger *slog.Logger
	}{
		{name: "missing backend", config: configWith(validConfig, func(config *Config) { config.BackendAddress = "" }), logger: logger},
		{name: "invalid backend", config: configWith(validConfig, func(config *Config) { config.BackendAddress = "invalid" }), logger: logger},
		{name: "missing database", config: configWith(validConfig, func(config *Config) { config.BackendDatabase = "" }), logger: logger},
		{name: "missing user", config: configWith(validConfig, func(config *Config) { config.BackendUser = "" }), logger: logger},
		{name: "invalid client auth", config: configWith(validConfig, func(config *Config) { config.ClientAuthMode = "invalid" }), logger: logger},
		{name: "SCRAM without verifier file", config: configWith(validConfig, func(config *Config) { config.ClientAuthMode = ClientAuthSCRAM }), logger: logger},
		{name: "trust with verifier file", config: configWith(validConfig, func(config *Config) { config.ClientSCRAMVerifierFile = "users.conf" }), logger: logger},
		{name: "invalid timeout", config: configWith(validConfig, func(config *Config) { config.DialTimeout = 0 }), logger: logger},
		{name: "invalid maximum backends", config: configWith(validConfig, func(config *Config) { config.MaxBackends = 0 }), logger: logger},
		{name: "invalid maximum clients", config: configWith(validConfig, func(config *Config) { config.MaxClients = 0 }), logger: logger},
		{name: "invalid maximum waiters", config: configWith(validConfig, func(config *Config) { config.MaxPoolWaiters = 0 }), logger: logger},
		{name: "invalid acquisition timeout", config: configWith(validConfig, func(config *Config) { config.PoolAcquireTimeout = 0 }), logger: logger},
		{name: "invalid drain timeout", config: configWith(validConfig, func(config *Config) { config.DrainTimeout = 0 }), logger: logger},
		{name: "missing logger", config: validConfig},
		{name: "message size too small", config: configWith(validConfig, func(config *Config) { config.MaxMessageSize = 7 }), logger: logger},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewServer(test.config, test.logger); err == nil {
				t.Fatal("NewServer returned no error")
			}
		})
	}
}

func TestTrustAuthenticationRejectsNonLoopbackListener(t *testing.T) {
	server, err := NewServer(
		testServerConfig("127.0.0.1:5432"),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	if err := server.Serve(context.Background(), listener); err == nil {
		t.Fatal("Serve accepted trust authentication on a non-loopback listener")
	}
}

func TestServerRejectsConnectionsAboveClientLimit(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()
	config := testServerConfig(backendAddress)
	config.MaxClients = 1
	server, err := NewServer(config, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- server.Serve(ctx, listener)
	}()
	defer func() {
		cancel()
		if err := <-serveResult; err != nil {
			t.Errorf("serve returned an error: %v", err)
		}
	}()

	first, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("connect first client: %v", err)
	}
	defer first.Close()
	if err := writeTestStartup(first); err != nil {
		t.Fatalf("write first client startup: %v", err)
	}
	if err := readUntilReadyForQuery(first); err != nil {
		t.Fatalf("complete first client startup: %v", err)
	}
	waitForActiveClients(t, server, 1)

	second, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("connect second client: %v", err)
	}
	defer second.Close()
	if err := writeTestStartup(second); err != nil {
		t.Fatalf("write second client startup: %v", err)
	}
	frontend := pgproto3.NewFrontend(second, second)
	message, err := frontend.Receive()
	if err != nil {
		t.Fatalf("receive connection limit error: %v", err)
	}
	errorResponse, ok := message.(*pgproto3.ErrorResponse)
	if !ok {
		t.Fatalf("connection limit response type = %T, want ErrorResponse", message)
	}
	if errorResponse.Code != tooManyConnectionsCode {
		t.Fatalf("connection limit code = %s, want %s", errorResponse.Code, tooManyConnectionsCode)
	}
	if stats := server.Stats(); stats.ActiveClients != 1 {
		t.Fatalf("active clients = %d, want 1", stats.ActiveClients)
	}
}

func waitForActiveClients(t *testing.T, server *Server, expected int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if server.Stats().ActiveClients == expected {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("active clients = %d, want %d", server.Stats().ActiveClients, expected)
}

func startTestServer(t *testing.T, backendAddress string) (string, func()) {
	t.Helper()

	server, err := NewServer(testServerConfig(backendAddress), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("create server: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- server.Serve(ctx, listener)
	}()

	stop := func() {
		cancel()
		select {
		case err := <-serveResult:
			if err != nil {
				t.Errorf("serve returned an error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("server did not stop after cancellation")
		}
	}

	return listener.Addr().String(), stop
}

func startProtocolBackend(t *testing.T) (string, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start protocol backend: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var connections sync.WaitGroup
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Go(func() {
				defer connection.Close()
				go func() {
					<-ctx.Done()
					_ = connection.Close()
				}()

				if _, err := protocol.ReadStartupPacket(connection, 1024); err != nil {
					if ctx.Err() == nil {
						t.Errorf("backend: read startup packet: %v", err)
					}
					return
				}
				if err := writeBackendMessages(
					connection,
					&pgproto3.AuthenticationOk{},
					&pgproto3.ParameterStatus{Name: "server_version", Value: "test"},
					&pgproto3.BackendKeyData{ProcessID: 1234, SecretKey: []byte{0, 0, 0, 1}},
					&pgproto3.ReadyForQuery{TxStatus: 'I'},
				); err != nil {
					if ctx.Err() == nil {
						t.Errorf("backend: write startup responses: %v", err)
					}
					return
				}

				for {
					message, err := protocol.ReadMessage(connection, 1024)
					if err != nil {
						if !errorsIsConnectionEnd(err) && ctx.Err() == nil {
							t.Errorf("backend: read message: %v", err)
						}
						return
					}
					if message.Type() == 'Q' && string(message.Body()) == "DISCARD ALL\x00" {
						if err := writeBackendMessages(
							connection,
							&pgproto3.CommandComplete{CommandTag: []byte("DISCARD ALL")},
							&pgproto3.ReadyForQuery{TxStatus: 'I'},
						); err != nil && ctx.Err() == nil {
							t.Errorf("backend: write validation response: %v", err)
						}
						continue
					}
					if _, err := message.WriteTo(connection); err != nil {
						if ctx.Err() == nil {
							t.Errorf("backend: write message: %v", err)
						}
						return
					}
				}
			})
		}
	}()

	stop := func() {
		cancel()
		_ = listener.Close()
		<-acceptDone
		connections.Wait()
	}

	return listener.Addr().String(), stop
}

func startCancellationBackend(t *testing.T) (string, <-chan protocol.StartupPacket, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start cancellation backend: %v", err)
	}

	packetResult := make(chan protocol.StartupPacket, 1)
	backendDone := make(chan struct{})
	go func() {
		defer close(backendDone)
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		defer connection.Close()

		packet, err := protocol.ReadStartupPacket(connection, 1024)
		if err != nil {
			t.Errorf("cancellation backend: read request: %v", err)
			return
		}
		packetResult <- packet
	}()

	stop := func() {
		_ = listener.Close()
		select {
		case <-backendDone:
		case <-time.After(time.Second):
			t.Error("cancellation backend did not stop")
		}
	}

	return listener.Addr().String(), packetResult, stop
}

func openTestClient(address string) (net.Conn, error) {
	connection, err := net.Dial("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("connect to proxy: %w", err)
	}

	if err := writeTestStartup(connection); err != nil {
		connection.Close()
		return nil, err
	}
	if err := readUntilReadyForQuery(connection); err != nil {
		connection.Close()
		return nil, err
	}

	return connection, nil
}

func writeTestStartup(connection net.Conn) error {
	startup := wireStartupPacket(protocol.ProtocolVersion3, []byte("user\x00test-client\x00database\x00test\x00\x00"))
	if _, err := connection.Write(startup); err != nil {
		return fmt.Errorf("write startup packet: %w", err)
	}
	return nil
}

func readUntilReadyForQuery(connection net.Conn) error {
	for {
		message, err := protocol.ReadMessage(connection, 1024)
		if err != nil {
			return fmt.Errorf("read startup response: %w", err)
		}
		if message.Type() == 'Z' {
			return nil
		}
	}
}

func testServerConfig(backendAddress string) Config {
	return Config{
		BackendAddress:     backendAddress,
		BackendDatabase:    "test",
		BackendUser:        "backend-user",
		ClientAuthMode:     ClientAuthTrust,
		DialTimeout:        time.Second,
		MaxBackends:        10,
		MaxClients:         20,
		MaxPoolWaiters:     20,
		PoolAcquireTimeout: time.Second,
		DrainTimeout:       time.Second,
	}
}

func configWith(config Config, change func(*Config)) Config {
	change(&config)
	return config
}

func wireStartupPacket(code uint32, payload []byte) []byte {
	packet := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(packet, uint32(len(packet)))
	binary.BigEndian.PutUint32(packet[4:], code)
	copy(packet[8:], payload)
	return packet
}

func wireMessage(messageType byte, payload []byte) []byte {
	message := make([]byte, 5+len(payload))
	message[0] = messageType
	binary.BigEndian.PutUint32(message[1:], uint32(4+len(payload)))
	copy(message[5:], payload)
	return message
}

func errorsIsConnectionEnd(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed)
}
