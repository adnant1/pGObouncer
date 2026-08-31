package proxy

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthReportsLifecycleState(t *testing.T) {
	server := newOperationsTestServer(t, "127.0.0.1:5432")
	response := httptest.NewRecorder()
	server.OperationsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("health status = %d, want %d", response.Code, http.StatusOK)
	}
	var body map[string]string
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode health response: %v", err)
	}
	if body["status"] != "ok" || body["state"] != "initialized" {
		t.Fatalf("health response = %#v", body)
	}
}

func TestReadinessChecksPostgreSQLBackend(t *testing.T) {
	backendAddress, stopBackend := startProtocolBackend(t)
	defer stopBackend()
	server := newOperationsTestServer(t, backendAddress)
	server.state.Store(int32(serverRunning))

	response := httptest.NewRecorder()
	server.OperationsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("readiness status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	if stats := server.Stats().Pool; stats.TotalBackends != 0 {
		t.Fatalf("readiness probe added %d connections to the pool", stats.TotalBackends)
	}
}

func TestReadinessRejectsUnavailableOrDrainingServer(t *testing.T) {
	tests := []struct {
		name           string
		backendAddress string
		state          serverState
	}{
		{name: "backend unavailable", backendAddress: "127.0.0.1:1", state: serverRunning},
		{name: "draining", backendAddress: "127.0.0.1:5432", state: serverDraining},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := newOperationsTestServer(t, test.backendAddress)
			server.state.Store(int32(test.state))
			response := httptest.NewRecorder()
			server.OperationsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if response.Code != http.StatusServiceUnavailable {
				t.Fatalf("readiness status = %d, want %d", response.Code, http.StatusServiceUnavailable)
			}
		})
	}
}

func TestMetricsExposeTrafficAndPoolState(t *testing.T) {
	server := newOperationsTestServer(t, "127.0.0.1:5432")
	server.state.Store(int32(serverRunning))
	server.acceptedConnections.Store(12)
	server.frontendMessages.Store(7)
	server.completedTransactions.Store(3)
	server.backendPool.mu.Lock()
	server.backendPool.waitCount = 5
	server.backendPool.totalWaitTime = 250_000_000
	server.backendPool.connectionFailures = 2
	server.backendPool.mu.Unlock()

	response := httptest.NewRecorder()
	server.OperationsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want %d", response.Code, http.StatusOK)
	}
	for _, expected := range []string{
		"pgobouncer_accepting_connections 1",
		"pgobouncer_client_connections_total 12",
		"pgobouncer_frontend_messages_total 7",
		"pgobouncer_transactions_completed_total 3",
		"pgobouncer_pool_waits_total 5",
		"pgobouncer_pool_wait_seconds_total 0.25",
		"pgobouncer_backend_connection_failures_total 2",
	} {
		if !strings.Contains(response.Body.String(), expected) {
			t.Errorf("metrics response does not contain %q", expected)
		}
	}
}

func TestOperationsEndpointsRejectUnsupportedMethods(t *testing.T) {
	server := newOperationsTestServer(t, "127.0.0.1:5432")
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		response := httptest.NewRecorder()
		server.OperationsHandler().ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, nil))
		if response.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s status = %d, want %d", path, response.Code, http.StatusMethodNotAllowed)
		}
	}
}

func newOperationsTestServer(t *testing.T, backendAddress string) *Server {
	t.Helper()
	server, err := NewServer(testServerConfig(backendAddress), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	return server
}
