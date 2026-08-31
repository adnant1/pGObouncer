package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/adnant1/pgobouncer/internal/proxy"
)

func main() {
	bootstrapLogger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	config, err := loadConfiguration(os.Args[1:], os.Getenv("PGOBOUNCER_BACKEND_PASSWORD"))
	if err != nil {
		bootstrapLogger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	logOptions := &slog.HandlerOptions{Level: config.LogLevel}
	var logHandler slog.Handler = slog.NewJSONHandler(os.Stdout, logOptions)
	if config.LogFormat == "text" {
		logHandler = slog.NewTextHandler(os.Stdout, logOptions)
	}
	logger := slog.New(logHandler)
	server, err := proxy.NewServer(config.Proxy, logger)
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	listener, err := net.Listen("tcp", config.ListenAddress)
	if err != nil {
		logger.Error("listen", "address", config.ListenAddress, "error", err)
		os.Exit(1)
	}
	operationsListener, err := net.Listen("tcp", config.AdminAddress)
	if err != nil {
		_ = listener.Close()
		logger.Error("listen for operations", "address", config.AdminAddress, "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	operationsServer := &http.Server{
		Handler:           server.OperationsHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	proxyResult := make(chan error, 1)
	operationsResult := make(chan error, 1)
	go func() { proxyResult <- server.Serve(ctx, listener) }()
	go func() { operationsResult <- operationsServer.Serve(operationsListener) }()

	logger.Info("proxy started", "listen", listener.Addr(), "admin_listen", operationsListener.Addr(), "backend", config.Proxy.BackendAddress)
	var runError error
	select {
	case runError = <-proxyResult:
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = operationsServer.Shutdown(shutdownCtx)
		cancel()
		if operationsError := <-operationsResult; operationsError != nil && !errors.Is(operationsError, http.ErrServerClosed) && runError == nil {
			runError = operationsError
		}
	case operationsError := <-operationsResult:
		if operationsError != nil && !errors.Is(operationsError, http.ErrServerClosed) {
			runError = operationsError
		}
		stop()
		if proxyError := <-proxyResult; proxyError != nil && runError == nil {
			runError = proxyError
		}
	}
	if runError != nil {
		logger.Error("proxy stopped", "error", runError)
		os.Exit(1)
	}
	logger.Info("proxy stopped")
}
