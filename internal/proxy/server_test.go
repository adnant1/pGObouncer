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

	server, err := NewServer(Config{
		BackendAddress: backendAddress,
		DialTimeout:    time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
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

func TestServerSwitchesToRawRelayAfterSSLIsAccepted(t *testing.T) {
	backendAddress, stopBackend := startSSLBackend(t)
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
	if response[0] != 'S' {
		t.Fatalf("SSL response = %q, want S", response[0])
	}

	// These bytes are deliberately not valid PostgreSQL frames. Once encryption
	// starts, pGObouncer must forward the opaque TLS stream without parsing it.
	encryptedBytes := []byte{0x16, 0x03, 0x03, 0x00, 0x04, 0xde, 0xad, 0xbe, 0xef}
	if _, err := connection.Write(encryptedBytes); err != nil {
		t.Fatalf("write encrypted bytes: %v", err)
	}
	received := make([]byte, len(encryptedBytes))
	if _, err := io.ReadFull(connection, received); err != nil {
		t.Fatalf("read encrypted bytes: %v", err)
	}
	if !bytes.Equal(received, encryptedBytes) {
		t.Fatalf("received %v, want %v", received, encryptedBytes)
	}
}

func TestProtocolDebugLoggingExcludesMessagePayloads(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	server, err := NewServer(Config{
		BackendAddress: "127.0.0.1:5432",
		DialTimeout:    time.Second,
		ProtocolDebug:  true,
	}, logger)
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

	tests := []struct {
		name   string
		config Config
		logger *slog.Logger
	}{
		{name: "missing backend", config: Config{DialTimeout: time.Second}, logger: logger},
		{name: "invalid timeout", config: Config{BackendAddress: "127.0.0.1:5432"}, logger: logger},
		{name: "missing logger", config: Config{BackendAddress: "127.0.0.1:5432", DialTimeout: time.Second}},
		{name: "message size too small", config: Config{BackendAddress: "127.0.0.1:5432", DialTimeout: time.Second, MaxMessageSize: 7}, logger: logger},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewServer(test.config, test.logger); err == nil {
				t.Fatal("NewServer returned no error")
			}
		})
	}
}

func startTestServer(t *testing.T, backendAddress string) (string, func()) {
	t.Helper()

	server, err := NewServer(Config{
		BackendAddress: backendAddress,
		DialTimeout:    time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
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
				startupResponses := append(
					wireMessage('R', []byte{0, 0, 0, 0}),
					wireMessage('Z', []byte{'I'})...,
				)
				if _, err := connection.Write(startupResponses); err != nil {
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

func startSSLBackend(t *testing.T) (string, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start SSL backend: %v", err)
	}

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
			t.Errorf("SSL backend: read request: %v", err)
			return
		}
		if packet.Kind() != protocol.SSLRequest {
			t.Errorf("SSL backend: request kind = %q, want %q", packet.Kind(), protocol.SSLRequest)
			return
		}
		if _, err := connection.Write([]byte{'S'}); err != nil {
			t.Errorf("SSL backend: write response: %v", err)
			return
		}
		_, _ = io.Copy(connection, connection)
	}()

	stop := func() {
		_ = listener.Close()
		select {
		case <-backendDone:
		case <-time.After(time.Second):
			t.Error("SSL backend did not stop")
		}
	}

	return listener.Addr().String(), stop
}

func openTestClient(address string) (net.Conn, error) {
	connection, err := net.Dial("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("connect to proxy: %w", err)
	}

	startup := wireStartupPacket(196608, []byte("user\x00test\x00database\x00test\x00\x00"))
	if _, err := connection.Write(startup); err != nil {
		connection.Close()
		return nil, fmt.Errorf("write startup packet: %w", err)
	}
	for range 2 {
		if _, err := protocol.ReadMessage(connection, 1024); err != nil {
			connection.Close()
			return nil, fmt.Errorf("read startup response: %w", err)
		}
	}

	return connection, nil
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
