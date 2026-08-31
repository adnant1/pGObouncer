package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// OperationsHandler exposes process health, backend readiness, and metrics.
func (s *Server) OperationsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/readyz", s.handleReadiness)
	mux.HandleFunc("/metrics", s.handleMetrics)
	return mux
}

func (s *Server) handleHealth(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{
		"status": "ok",
		"state":  s.stateName(),
	})
}

func (s *Server) handleReadiness(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if serverState(s.state.Load()) != serverRunning {
		writeJSON(writer, http.StatusServiceUnavailable, map[string]string{
			"status": "not ready",
			"reason": "proxy is not accepting connections",
		})
		return
	}

	ctx, cancel := context.WithTimeout(request.Context(), s.dialer.Timeout)
	defer cancel()
	backend, err := s.connectBackend(ctx)
	if err != nil {
		s.logger.Debug("backend readiness check failed", "backend", s.backendAddress, "error", err)
		writeJSON(writer, http.StatusServiceUnavailable, map[string]string{
			"status": "not ready",
			"reason": "PostgreSQL backend is unavailable",
		})
		return
	}
	_ = backend.connection.Close()
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleMetrics(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	stats := s.Stats()
	accepting := 0
	if serverState(s.state.Load()) == serverRunning {
		accepting = 1
	}

	writer.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	metrics := []struct {
		name  string
		help  string
		kind  string
		value any
	}{
		{name: "pgobouncer_accepting_connections", help: "Whether the proxy is accepting new client connections.", kind: "gauge", value: accepting},
		{name: "pgobouncer_clients_active", help: "Current admitted client connections.", kind: "gauge", value: stats.ActiveClients},
		{name: "pgobouncer_client_connections_total", help: "Accepted TCP client connections.", kind: "counter", value: stats.AcceptedConnections},
		{name: "pgobouncer_client_connections_rejected_total", help: "Client connections rejected by the connection limit.", kind: "counter", value: stats.RejectedConnections},
		{name: "pgobouncer_authentication_failures_total", help: "Failed client authentication attempts.", kind: "counter", value: stats.AuthenticationFailures},
		{name: "pgobouncer_backend_acquire_failures_total", help: "Failed backend pool acquisitions.", kind: "counter", value: stats.BackendAcquireFailures},
		{name: "pgobouncer_frontend_messages_total", help: "Framed frontend messages received after startup.", kind: "counter", value: stats.FrontendMessages},
		{name: "pgobouncer_frontend_bytes_total", help: "Framed frontend bytes received after startup.", kind: "counter", value: stats.FrontendBytes},
		{name: "pgobouncer_backend_messages_total", help: "Framed backend messages received while relaying transactions.", kind: "counter", value: stats.BackendMessages},
		{name: "pgobouncer_backend_bytes_total", help: "Framed backend bytes received while relaying transactions.", kind: "counter", value: stats.BackendBytes},
		{name: "pgobouncer_transactions_completed_total", help: "Protocol cycles released at an idle transaction boundary.", kind: "counter", value: stats.CompletedTransactions},
		{name: "pgobouncer_backends_active", help: "Backend connections currently owned by clients.", kind: "gauge", value: stats.Pool.ActiveBackends},
		{name: "pgobouncer_backends_idle", help: "Backend connections currently idle in the pool.", kind: "gauge", value: stats.Pool.IdleBackends},
		{name: "pgobouncer_backends_connecting", help: "Backend connections currently being established.", kind: "gauge", value: stats.Pool.Connecting},
		{name: "pgobouncer_backends_total", help: "Established and connecting backend connections.", kind: "gauge", value: stats.Pool.TotalBackends},
		{name: "pgobouncer_pool_waiting_clients", help: "Clients currently waiting for a backend.", kind: "gauge", value: stats.Pool.WaitingClients},
		{name: "pgobouncer_pool_waits_total", help: "Backend acquisitions that entered the wait queue.", kind: "counter", value: stats.Pool.WaitCount},
		{name: "pgobouncer_pool_wait_seconds_total", help: "Cumulative time spent in the backend wait queue.", kind: "counter", value: stats.Pool.TotalWaitTime.Seconds()},
		{name: "pgobouncer_backend_connection_failures_total", help: "Failed attempts to establish backend connections.", kind: "counter", value: stats.Pool.ConnectionFailures},
		{name: "pgobouncer_backends_discarded_total", help: "Backend connections discarded after uncertain or failed use.", kind: "counter", value: stats.Pool.DiscardedBackends},
	}
	for _, metric := range metrics {
		_, _ = fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", metric.name, metric.help, metric.name, metric.kind, metric.name, metric.value)
	}
}

func (s *Server) stateName() string {
	switch serverState(s.state.Load()) {
	case serverInitialized:
		return "initialized"
	case serverRunning:
		return "running"
	case serverDraining:
		return "draining"
	case serverStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}
