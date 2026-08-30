package proxy

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"
)

func TestServerForwardsTraffic(t *testing.T) {
	backendAddress, stopBackend := startEchoBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	connection, err := net.Dial("tcp", proxyAddress)
	if err != nil {
		t.Fatalf("connect to proxy: %v", err)
	}
	defer connection.Close()

	message := []byte("hello through the proxy")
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
	backendAddress, stopBackend := startEchoBackend(t)
	defer stopBackend()

	proxyAddress, stopProxy := startTestServer(t, backendAddress)
	defer stopProxy()

	const clientCount = 10
	var clients sync.WaitGroup
	for clientNumber := range clientCount {
		clients.Add(1)
		go func() {
			defer clients.Done()

			connection, err := net.Dial("tcp", proxyAddress)
			if err != nil {
				t.Errorf("client %d: connect to proxy: %v", clientNumber, err)
				return
			}
			defer connection.Close()

			message := []byte{byte(clientNumber)}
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
	backendAddress, stopBackend := startEchoBackend(t)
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

	connection, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("connect to proxy: %v", err)
	}
	defer connection.Close()

	if _, err := connection.Write([]byte("connected")); err != nil {
		t.Fatalf("write to proxy: %v", err)
	}
	received := make([]byte, len("connected"))
	if _, err := io.ReadFull(connection, received); err != nil {
		t.Fatalf("read from proxy: %v", err)
	}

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

func startEchoBackend(t *testing.T) (string, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start echo backend: %v", err)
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
			connections.Add(1)
			go func() {
				defer connections.Done()
				defer connection.Close()
				go func() {
					<-ctx.Done()
					_ = connection.Close()
				}()
				_, _ = io.Copy(connection, connection)
			}()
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
