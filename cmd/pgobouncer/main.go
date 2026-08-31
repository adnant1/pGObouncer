package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/adnant1/pgobouncer/internal/proxy"
)

func main() {
	listenAddress := flag.String("listen", "127.0.0.1:6432", "address on which to accept PostgreSQL clients")
	backendAddress := flag.String("backend", "127.0.0.1:5432", "PostgreSQL server address")
	backendDatabase := flag.String("backend-database", "pgobouncer", "PostgreSQL database used by backend connections")
	backendUser := flag.String("backend-user", "pgobouncer", "PostgreSQL user used by backend connections")
	backendPassword := flag.String("backend-password", os.Getenv("PGOBOUNCER_BACKEND_PASSWORD"), "PostgreSQL password used by backend connections")
	clientAuth := flag.String("client-auth", string(proxy.ClientAuthTrust), "client authentication mode: trust or scram-sha-256")
	clientSCRAMVerifierFile := flag.String("client-scram-verifier-file", "", "path to the client SCRAM verifier file")
	dialTimeout := flag.Duration("dial-timeout", 5*time.Second, "timeout for connecting to PostgreSQL")
	maxMessageSize := flag.Uint64("max-message-size", proxy.DefaultMaxMessageSize, "maximum PostgreSQL message size in bytes")
	protocolDebug := flag.Bool("protocol-debug", false, "log PostgreSQL message types and sizes")
	maxBackends := flag.Int("max-backends", 10, "maximum number of PostgreSQL backend connections")
	maxClients := flag.Int("max-clients", 100, "maximum number of concurrent client connections")
	maxPoolWaiters := flag.Int("max-pool-waiters", 100, "maximum number of clients waiting for a backend")
	poolAcquireTimeout := flag.Duration("pool-acquire-timeout", 30*time.Second, "maximum time to wait for a PostgreSQL backend")
	flag.Parse()

	logLevel := new(slog.LevelVar)
	if *protocolDebug {
		logLevel.Set(slog.LevelDebug)
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	server, err := proxy.NewServer(proxy.Config{
		BackendAddress:          *backendAddress,
		BackendDatabase:         *backendDatabase,
		BackendUser:             *backendUser,
		BackendPassword:         *backendPassword,
		ClientAuthMode:          proxy.ClientAuthMode(*clientAuth),
		ClientSCRAMVerifierFile: *clientSCRAMVerifierFile,
		DialTimeout:             *dialTimeout,
		MaxMessageSize:          *maxMessageSize,
		ProtocolDebug:           *protocolDebug,
		MaxBackends:             *maxBackends,
		MaxClients:              *maxClients,
		MaxPoolWaiters:          *maxPoolWaiters,
		PoolAcquireTimeout:      *poolAcquireTimeout,
	}, logger)
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	listener, err := net.Listen("tcp", *listenAddress)
	if err != nil {
		logger.Error("listen", "address", *listenAddress, "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("proxy started", "listen", listener.Addr(), "backend", *backendAddress)
	if err := server.Serve(ctx, listener); err != nil {
		logger.Error("proxy stopped", "error", err)
		os.Exit(1)
	}
	logger.Info("proxy stopped")
}
