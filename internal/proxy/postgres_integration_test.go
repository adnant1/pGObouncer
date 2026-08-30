//go:build integration

package proxy

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestPostgreSQLThroughProxy(t *testing.T) {
	backendURL := integrationDatabaseURL()
	backendConfig, err := pgx.ParseConfig(backendURL)
	if err != nil {
		t.Fatalf("parse integration database URL: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	backendConnection, err := pgx.ConnectConfig(ctx, backendConfig)
	if err != nil {
		t.Fatalf("connect to integration PostgreSQL instance: %v; start it with docker start pgobouncer-postgres", err)
	}
	backendConnection.Close(ctx)

	server, err := NewServer(Config{
		BackendAddress: net.JoinHostPort(backendConfig.Host, fmt.Sprint(backendConfig.Port)),
		DialTimeout:    time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("create proxy: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	proxyCtx, stopProxy := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() {
		serveResult <- server.Serve(proxyCtx, listener)
	}()
	t.Cleanup(func() {
		stopProxy()
		if err := <-serveResult; err != nil {
			t.Errorf("serve returned an error: %v", err)
		}
	})

	const clientCount = 5
	var clients sync.WaitGroup
	for clientNumber := range clientCount {
		clients.Add(1)
		go func() {
			defer clients.Done()

			clientConfig := backendConfig.Copy()
			host, port, err := net.SplitHostPort(listener.Addr().String())
			if err != nil {
				t.Errorf("client %d: parse proxy address: %v", clientNumber, err)
				return
			}
			clientConfig.Host = host
			if _, err := fmt.Sscan(port, &clientConfig.Port); err != nil {
				t.Errorf("client %d: parse proxy port: %v", clientNumber, err)
				return
			}

			connection, err := pgx.ConnectConfig(ctx, clientConfig)
			if err != nil {
				t.Errorf("client %d: connect through proxy: %v", clientNumber, err)
				return
			}
			defer connection.Close(ctx)

			var simpleAnswer int
			if err := connection.QueryRow(ctx, "select 21 * 2", pgx.QueryExecModeSimpleProtocol).Scan(&simpleAnswer); err != nil {
				t.Errorf("client %d: simple query through proxy: %v", clientNumber, err)
				return
			}
			if simpleAnswer != 42 {
				t.Errorf("client %d: simple query returned %d, want 42", clientNumber, simpleAnswer)
				return
			}

			var extendedAnswer int
			if err := connection.QueryRow(ctx, "select $1::int", 42).Scan(&extendedAnswer); err != nil {
				t.Errorf("client %d: extended query through proxy: %v", clientNumber, err)
				return
			}
			if extendedAnswer != 42 {
				t.Errorf("client %d: extended query returned %d, want 42", clientNumber, extendedAnswer)
			}
		}()
	}
	clients.Wait()
}

func integrationDatabaseURL() string {
	if databaseURL := os.Getenv("PGOBOUNCER_TEST_DATABASE_URL"); databaseURL != "" {
		return databaseURL
	}
	return "postgres://pgobouncer:pgobouncer@127.0.0.1:5432/pgobouncer?sslmode=disable"
}
