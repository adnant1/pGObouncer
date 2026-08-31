//go:build integration

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgreSQLThroughProxy(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyAddress := startIntegrationProxy(t, integrationProxyConfig(backendConfig))
	baseClientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const clientCount = 5
	var clients sync.WaitGroup
	for clientNumber := range clientCount {
		clients.Go(func() {
			clientConfig := baseClientConfig.Copy()
			clientConfig.User = fmt.Sprintf("client-%d", clientNumber)
			clientConfig.Password = "client-password-is-not-used"

			connection, err := pgx.ConnectConfig(ctx, clientConfig)
			if err != nil {
				t.Errorf("client %d: connect through proxy: %v", clientNumber, err)
				return
			}
			defer connection.Close(ctx)

			var backendUser, backendDatabase string
			if err := connection.QueryRow(
				ctx,
				"select current_user, current_database()",
				pgx.QueryExecModeSimpleProtocol,
			).Scan(&backendUser, &backendDatabase); err != nil {
				t.Errorf("client %d: simple query through proxy: %v", clientNumber, err)
				return
			}
			if backendUser != backendConfig.User {
				t.Errorf("client %d: backend user = %q, want %q", clientNumber, backendUser, backendConfig.User)
				return
			}
			if backendDatabase != backendConfig.Database {
				t.Errorf("client %d: backend database = %q, want %q", clientNumber, backendDatabase, backendConfig.Database)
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
		})
	}
	clients.Wait()
}

func TestSequentialClientsReuseResetBackend(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyAddress := startIntegrationProxy(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	first, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect first client: %v", err)
	}
	var firstProcessID uint32
	if err := first.QueryRow(ctx, "select pg_backend_pid()").Scan(&firstProcessID); err != nil {
		t.Fatalf("query first backend process ID: %v", err)
	}
	if _, err := first.Exec(ctx, "set application_name = 'first-client'"); err != nil {
		t.Fatalf("set first client session state: %v", err)
	}
	if err := first.Close(ctx); err != nil {
		t.Fatalf("close first client: %v", err)
	}

	second, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect second client: %v", err)
	}
	defer second.Close(ctx)
	var secondProcessID uint32
	var applicationName string
	if err := second.QueryRow(ctx, "select pg_backend_pid(), current_setting('application_name')").Scan(
		&secondProcessID,
		&applicationName,
	); err != nil {
		t.Fatalf("query reused backend: %v", err)
	}
	if secondProcessID != firstProcessID {
		t.Fatalf("second backend process ID = %d, want reused process %d", secondProcessID, firstProcessID)
	}
	if applicationName != "" {
		t.Fatalf("reused backend application_name = %q, want reset value", applicationName)
	}
}

func TestIdleClientsShareSingleBackend(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyAddress := startIntegrationProxy(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect first client: %v", err)
	}
	defer first.Close(ctx)
	second, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect second client: %v", err)
	}
	defer second.Close(ctx)

	var firstProcessID, secondProcessID uint32
	if err := first.QueryRow(ctx, "select pg_backend_pid()").Scan(&firstProcessID); err != nil {
		t.Fatalf("query through first client: %v", err)
	}
	if err := second.QueryRow(ctx, "select pg_backend_pid()").Scan(&secondProcessID); err != nil {
		t.Fatalf("query through second client: %v", err)
	}
	if secondProcessID != firstProcessID {
		t.Fatalf("second client backend process ID = %d, want shared process %d", secondProcessID, firstProcessID)
	}
}

func TestExplicitTransactionRetainsBackend(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 2
	proxyAddress := startIntegrationProxy(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect first client: %v", err)
	}
	defer first.Close(ctx)
	second, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect second client: %v", err)
	}
	defer second.Close(ctx)

	transaction, err := first.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	defer transaction.Rollback(ctx)
	var beforeProcessID, duringProcessID, otherProcessID uint32
	if err := transaction.QueryRow(ctx, "select pg_backend_pid()").Scan(&beforeProcessID); err != nil {
		t.Fatalf("query transaction backend: %v", err)
	}
	if err := second.QueryRow(ctx, "select pg_backend_pid()").Scan(&otherProcessID); err != nil {
		t.Fatalf("query concurrent backend: %v", err)
	}
	if err := transaction.QueryRow(ctx, "select pg_backend_pid()").Scan(&duringProcessID); err != nil {
		t.Fatalf("query transaction backend again: %v", err)
	}
	if duringProcessID != beforeProcessID {
		t.Fatalf("transaction moved from backend %d to %d", beforeProcessID, duringProcessID)
	}
	if otherProcessID == beforeProcessID {
		t.Fatalf("concurrent client shared active transaction backend %d", beforeProcessID)
	}
	if err := transaction.Commit(ctx); err != nil {
		t.Fatalf("commit transaction: %v", err)
	}
}

func TestFailedTransactionRetainsBackendUntilRollback(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyAddress := startIntegrationProxy(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect first client: %v", err)
	}
	defer first.Close(ctx)
	second, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect second client: %v", err)
	}
	defer second.Close(ctx)

	transaction, err := first.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	if _, err := transaction.Exec(ctx, "select missing_column"); err == nil {
		t.Fatal("invalid query succeeded")
	}

	secondResult := make(chan error, 1)
	go func() {
		var answer int
		secondResult <- second.QueryRow(ctx, "select 42").Scan(&answer)
	}()
	select {
	case err := <-secondResult:
		t.Fatalf("second client completed while failed transaction owned backend: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := transaction.Rollback(ctx); err != nil {
		t.Fatalf("rollback failed transaction: %v", err)
	}
	select {
	case err := <-secondResult:
		if err != nil {
			t.Fatalf("second client query after rollback: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second client did not acquire backend after rollback")
	}
}

func TestPoolQueueLimitAndAcquisitionTimeout(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyConfig.MaxPoolWaiters = 1
	proxyConfig.PoolAcquireTimeout = 300 * time.Millisecond
	proxyAddress, server := startIntegrationProxyWithServer(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	owner, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect backend owner: %v", err)
	}
	defer owner.Close(ctx)
	waiter, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect waiting client: %v", err)
	}
	defer waiter.Close(ctx)
	overflow, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect overflow client: %v", err)
	}
	defer overflow.Close(ctx)

	transaction, err := owner.Begin(ctx)
	if err != nil {
		t.Fatalf("begin backend-owning transaction: %v", err)
	}
	defer transaction.Rollback(ctx)
	waitResult := make(chan error, 1)
	go func() {
		var answer int
		waitResult <- waiter.QueryRow(ctx, "select 1").Scan(&answer)
	}()
	waitForIntegrationWaiters(t, server, 1)

	var answer int
	err = overflow.QueryRow(ctx, "select 1").Scan(&answer)
	assertPostgreSQLErrorCode(t, err, tooManyConnectionsCode)
	select {
	case err := <-waitResult:
		assertPostgreSQLErrorCode(t, err, queryCanceledCode)
	case <-time.After(time.Second):
		t.Fatal("waiting client did not receive acquisition timeout")
	}

	stats := server.Stats().Pool
	if stats.WaitingClients != 0 || stats.WaitCount < 1 || stats.TotalWaitTime <= 0 {
		t.Fatalf("pool wait metrics after timeout = %+v", stats)
	}
	if err := transaction.Rollback(ctx); err != nil {
		t.Fatalf("rollback backend-owning transaction: %v", err)
	}
}

func TestDisconnectedWaiterLeavesPoolQueue(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyConfig.MaxPoolWaiters = 1
	proxyConfig.PoolAcquireTimeout = 5 * time.Second
	proxyAddress, server := startIntegrationProxyWithServer(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	owner, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect backend owner: %v", err)
	}
	defer owner.Close(ctx)
	waiter, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect waiting client: %v", err)
	}

	transaction, err := owner.Begin(ctx)
	if err != nil {
		t.Fatalf("begin backend-owning transaction: %v", err)
	}
	waitCtx, cancelWait := context.WithCancel(ctx)
	waitResult := make(chan error, 1)
	go func() {
		var answer int
		waitResult <- waiter.QueryRow(waitCtx, "select 1").Scan(&answer)
	}()
	waitForIntegrationWaiters(t, server, 1)
	cancelWait()
	select {
	case <-waitResult:
	case <-time.After(time.Second):
		t.Fatal("cancelled client query did not return")
	}
	if err := waiter.Close(ctx); err != nil {
		t.Fatalf("close waiting client: %v", err)
	}
	waitForIntegrationWaiters(t, server, 0)

	if err := transaction.Rollback(ctx); err != nil {
		t.Fatalf("rollback backend-owning transaction: %v", err)
	}
	replacement, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect replacement client: %v", err)
	}
	defer replacement.Close(ctx)
	var answer int
	if err := replacement.QueryRow(ctx, "select 42").Scan(&answer); err != nil {
		t.Fatalf("query after waiter cancellation: %v", err)
	}
}

func TestDisconnectedStartupLeavesPoolQueue(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyConfig.MaxPoolWaiters = 1
	proxyConfig.PoolAcquireTimeout = 5 * time.Second
	proxyAddress, server := startIntegrationProxyWithServer(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	owner, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect backend owner: %v", err)
	}
	defer owner.Close(ctx)
	transaction, err := owner.Begin(ctx)
	if err != nil {
		t.Fatalf("begin backend-owning transaction: %v", err)
	}

	waiter, err := net.Dial("tcp", proxyAddress)
	if err != nil {
		t.Fatalf("connect startup waiter: %v", err)
	}
	startupPayload := []byte("user\x00waiting-client\x00database\x00" + backendConfig.Database + "\x00\x00")
	if _, err := waiter.Write(wireStartupPacket(protocol.ProtocolVersion3, startupPayload)); err != nil {
		t.Fatalf("write waiting startup: %v", err)
	}
	waitForIntegrationWaiters(t, server, 1)
	if err := waiter.Close(); err != nil {
		t.Fatalf("close startup waiter: %v", err)
	}
	waitForIntegrationWaiters(t, server, 0)

	if err := transaction.Rollback(ctx); err != nil {
		t.Fatalf("rollback backend-owning transaction: %v", err)
	}
}

func TestNamedPreparedStatementIsRejected(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyAddress := startIntegrationProxy(t, integrationProxyConfig(backendConfig))
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer connection.Close(ctx)
	_, err = connection.Prepare(ctx, "session_statement", "select 1")
	assertPostgreSQLErrorCode(t, err, featureNotSupportedCode)
}

func TestCancellationTargetsOnlyRequestingClient(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 2
	proxyAddress := startIntegrationProxy(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	target, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect cancellation target: %v", err)
	}
	defer target.Close(ctx)
	other, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect other client: %v", err)
	}
	defer other.Close(ctx)
	observer, err := pgx.ConnectConfig(ctx, backendConfig)
	if err != nil {
		t.Fatalf("connect backend observer: %v", err)
	}
	defer observer.Close(ctx)

	targetResult := make(chan error, 1)
	go func() {
		_, err := target.Exec(ctx, "select pg_sleep(10) /* pgobouncer-cancel-target */")
		targetResult <- err
	}()
	otherResult := make(chan error, 1)
	go func() {
		_, err := other.Exec(ctx, "select pg_sleep(0.5) /* pgobouncer-cancel-other */")
		otherResult <- err
	}()
	waitForBackendQuery(t, ctx, observer, "pgobouncer-cancel-target")
	waitForBackendQuery(t, ctx, observer, "pgobouncer-cancel-other")

	if err := target.PgConn().CancelRequest(ctx); err != nil {
		t.Fatalf("send cancellation request: %v", err)
	}
	select {
	case err := <-targetResult:
		assertPostgreSQLErrorCode(t, err, queryCanceledCode)
	case <-time.After(2 * time.Second):
		t.Fatal("target query was not cancelled")
	}
	select {
	case err := <-otherResult:
		if err != nil {
			t.Fatalf("other client query was affected by cancellation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("other client query did not finish")
	}

	var answer int
	if err := target.QueryRow(ctx, "select 42").Scan(&answer); err != nil {
		t.Fatalf("query after cancellation: %v", err)
	}
}

func TestCancellationWorksAtClientLimit(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyConfig.MaxClients = 1
	proxyAddress := startIntegrationProxy(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	connection, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer connection.Close(ctx)
	observer, err := pgx.ConnectConfig(ctx, backendConfig)
	if err != nil {
		t.Fatalf("connect backend observer: %v", err)
	}
	defer observer.Close(ctx)

	queryResult := make(chan error, 1)
	go func() {
		_, err := connection.Exec(ctx, "select pg_sleep(10) /* pgobouncer-client-limit-cancel */")
		queryResult <- err
	}()
	waitForBackendQuery(t, ctx, observer, "pgobouncer-client-limit-cancel")
	if err := connection.PgConn().CancelRequest(ctx); err != nil {
		t.Fatalf("send cancellation request at client limit: %v", err)
	}
	select {
	case err := <-queryResult:
		assertPostgreSQLErrorCode(t, err, queryCanceledCode)
	case <-time.After(2 * time.Second):
		t.Fatal("query was not cancelled at the client limit")
	}
}

func TestDisconnectDuringTransactionDiscardsBackend(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 1
	proxyAddress, server := startIntegrationProxyWithServer(t, proxyConfig)
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	owner, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect transaction owner: %v", err)
	}
	transaction, err := owner.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	var abandonedProcessID uint32
	if err := transaction.QueryRow(ctx, "select pg_backend_pid()").Scan(&abandonedProcessID); err != nil {
		t.Fatalf("query abandoned backend process ID: %v", err)
	}
	if err := owner.PgConn().Conn().Close(); err != nil {
		t.Fatalf("close transaction owner socket: %v", err)
	}
	waitForIntegrationBackends(t, server, 0)

	replacement, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect replacement client: %v", err)
	}
	defer replacement.Close(ctx)
	var replacementProcessID uint32
	if err := replacement.QueryRow(ctx, "select pg_backend_pid()").Scan(&replacementProcessID); err != nil {
		t.Fatalf("query replacement backend process ID: %v", err)
	}
	if replacementProcessID == abandonedProcessID {
		t.Fatalf("abandoned backend process %d was reused", abandonedProcessID)
	}
}

func TestProxyRejectsUnconfiguredClientDatabase(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyAddress := startIntegrationProxy(t, integrationProxyConfig(backendConfig))

	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)
	clientConfig.User = "application-user"
	clientConfig.Database = "unconfigured-database"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := pgx.ConnectConfig(ctx, clientConfig)
	assertPostgreSQLErrorCode(t, err, invalidCatalogCode)
}

func TestProxyAuthenticatesClientWithSCRAM(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.ClientAuthMode = ClientAuthSCRAM
	proxyConfig.ClientSCRAMVerifierFile = writeTestVerifierFile(
		t,
		"application-user:"+testSCRAMVerifier(t, "client-password", []byte("0123456789abcdef"), 4096)+"\n",
	)
	proxyAddress := startIntegrationProxy(t, proxyConfig)

	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)
	clientConfig.User = "application-user"
	clientConfig.Password = "client-password"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect with SCRAM: %v", err)
	}
	defer connection.Close(ctx)

	var answer int
	if err := connection.QueryRow(ctx, "select 42").Scan(&answer); err != nil {
		t.Fatalf("query through authenticated connection: %v", err)
	}
	if answer != 42 {
		t.Fatalf("query result = %d, want 42", answer)
	}
}

func TestProxyRejectsInvalidSCRAMCredentialsBeforeBackendCheckout(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.ClientAuthMode = ClientAuthSCRAM
	proxyConfig.ClientSCRAMVerifierFile = writeTestVerifierFile(
		t,
		"application-user:"+testSCRAMVerifier(t, "correct-password", []byte("0123456789abcdef"), 4096)+"\n",
	)
	proxyAddress, server := startIntegrationProxyWithServer(t, proxyConfig)

	for _, test := range []struct {
		name     string
		user     string
		password string
	}{
		{name: "wrong password", user: "application-user", password: "wrong-password"},
		{name: "unknown user", user: "unknown-user", password: "wrong-password"},
	} {
		t.Run(test.name, func(t *testing.T) {
			clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)
			clientConfig.User = test.user
			clientConfig.Password = test.password
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := pgx.ConnectConfig(ctx, clientConfig)
			assertPostgreSQLErrorCode(t, err, invalidPasswordCode)
			if server.Stats().Pool.TotalBackends != 0 {
				t.Fatalf("authentication failure opened %d backend connections", server.Stats().Pool.TotalBackends)
			}
		})
	}
}

func TestProxyReportsBackendAuthenticationFailure(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.BackendPassword = "incorrect-backend-password"
	proxyAddress := startIntegrationProxy(t, proxyConfig)

	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)
	clientConfig.User = "application-user"
	clientConfig.Password = "client-password-is-not-used"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := pgx.ConnectConfig(ctx, clientConfig)
	assertPostgreSQLErrorCode(t, err, "28P01")
}

func TestProxyRecoversAfterBackendConnectionFailure(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyAddress, server := startIntegrationProxyWithServer(t, integrationProxyConfig(backendConfig))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)
	first, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect first client: %v", err)
	}
	var firstProcessID int
	if err := first.QueryRow(ctx, "select pg_backend_pid()").Scan(&firstProcessID); err != nil {
		t.Fatalf("query first backend process ID: %v", err)
	}
	if err := first.Close(ctx); err != nil {
		t.Fatalf("close first client: %v", err)
	}

	observer, err := pgx.ConnectConfig(ctx, backendConfig)
	if err != nil {
		t.Fatalf("connect backend observer: %v", err)
	}
	defer observer.Close(ctx)
	var terminated bool
	if err := observer.QueryRow(ctx, "select pg_terminate_backend($1)", firstProcessID).Scan(&terminated); err != nil {
		t.Fatalf("terminate pooled backend: %v", err)
	}
	if !terminated {
		t.Fatalf("PostgreSQL did not terminate backend %d", firstProcessID)
	}

	replacement, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect replacement client: %v", err)
	}
	defer replacement.Close(ctx)
	var replacementProcessID int
	if err := replacement.QueryRow(ctx, "select pg_backend_pid()").Scan(&replacementProcessID); err != nil {
		t.Fatalf("query replacement backend process ID: %v", err)
	}
	if replacementProcessID == firstProcessID {
		t.Fatalf("terminated backend %d was reused", firstProcessID)
	}
	if server.Stats().Pool.DiscardedBackends == 0 {
		t.Fatal("failed backend was not recorded as discarded")
	}
}

func TestProxyGracefullyDrainsActiveTransaction(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.DrainTimeout = 3 * time.Second
	proxyAddress, server, stopProxy, serveResult := startUnmanagedIntegrationProxy(t, proxyConfig)
	stopped := false
	defer func() {
		if !stopped {
			stopProxy()
			<-serveResult
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pgx.ConnectConfig(ctx, integrationClientConfig(t, backendConfig, proxyAddress))
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer connection.Close(ctx)
	transaction, err := connection.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}

	stopProxy()
	var answer int
	if err := transaction.QueryRow(ctx, "select 42").Scan(&answer); err != nil {
		t.Fatalf("query while draining: %v", err)
	}
	if answer != 42 {
		t.Fatalf("query result = %d, want 42", answer)
	}
	if err := transaction.Commit(ctx); err != nil {
		t.Fatalf("commit while draining: %v", err)
	}
	select {
	case err := <-serveResult:
		stopped = true
		if err != nil {
			t.Fatalf("serve returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("proxy did not stop after the active transaction became idle")
	}
	if server.stateName() != "stopped" {
		t.Fatalf("server state = %q, want stopped", server.stateName())
	}
}

func TestProxyForcesShutdownAtDrainDeadline(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.DrainTimeout = 100 * time.Millisecond
	proxyAddress, _, stopProxy, serveResult := startUnmanagedIntegrationProxy(t, proxyConfig)
	stopped := false
	defer func() {
		if !stopped {
			stopProxy()
			<-serveResult
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pgx.ConnectConfig(ctx, integrationClientConfig(t, backendConfig, proxyAddress))
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer connection.Close(ctx)
	transaction, err := connection.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}

	started := time.Now()
	stopProxy()
	select {
	case err := <-serveResult:
		stopped = true
		if err != nil {
			t.Fatalf("serve returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("proxy exceeded its drain deadline")
	}
	if elapsed := time.Since(started); elapsed < proxyConfig.DrainTimeout {
		t.Fatalf("proxy stopped after %s, before drain timeout %s", elapsed, proxyConfig.DrainTimeout)
	}
	if err := transaction.QueryRow(ctx, "select 1").Scan(new(int)); err == nil {
		t.Fatal("transaction remained usable after forced shutdown")
	}
}

func TestProxyLoadRemainsWithinBackendLimit(t *testing.T) {
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyConfig := integrationProxyConfig(backendConfig)
	proxyConfig.MaxBackends = 3
	proxyConfig.MaxClients = 50
	proxyConfig.MaxPoolWaiters = 50
	proxyConfig.PoolAcquireTimeout = 5 * time.Second
	proxyAddress, server := startIntegrationProxyWithServer(t, proxyConfig)
	baseClientConfig := integrationClientConfig(t, backendConfig, proxyAddress)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const clientCount = 30
	const queriesPerClient = 10
	var clients sync.WaitGroup
	for clientNumber := range clientCount {
		clients.Go(func() {
			clientConfig := baseClientConfig.Copy()
			clientConfig.User = fmt.Sprintf("load-client-%d", clientNumber)
			connection, err := pgx.ConnectConfig(ctx, clientConfig)
			if err != nil {
				t.Errorf("client %d: connect: %v", clientNumber, err)
				return
			}
			defer connection.Close(ctx)
			for queryNumber := range queriesPerClient {
				var answer int
				if err := connection.QueryRow(ctx, "select 42", pgx.QueryExecModeSimpleProtocol).Scan(&answer); err != nil {
					t.Errorf("client %d query %d: %v", clientNumber, queryNumber, err)
					return
				}
			}
		})
	}
	clients.Wait()
	stats := server.Stats()
	if stats.Pool.TotalBackends > proxyConfig.MaxBackends {
		t.Fatalf("total backends = %d, limit = %d", stats.Pool.TotalBackends, proxyConfig.MaxBackends)
	}
	if stats.CompletedTransactions < clientCount*queriesPerClient {
		t.Fatalf("completed transactions = %d, want at least %d", stats.CompletedTransactions, clientCount*queriesPerClient)
	}
}

func TestProxyRecoversAfterPostgreSQLRestart(t *testing.T) {
	if os.Getenv("PGOBOUNCER_DOCKER_RESTART_TEST") != "1" {
		t.Skip("set PGOBOUNCER_DOCKER_RESTART_TEST=1 to allow this test to restart the development PostgreSQL container")
	}
	backendConfig := integrationBackendConfig(t)
	requireIntegrationBackend(t, backendConfig)
	proxyAddress := startIntegrationProxy(t, integrationProxyConfig(backendConfig))
	clientConfig := integrationClientConfig(t, backendConfig, proxyAddress)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	connection, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect before restart: %v", err)
	}
	if err := connection.QueryRow(ctx, "select 1").Scan(new(int)); err != nil {
		t.Fatalf("query before restart: %v", err)
	}
	connection.Close(ctx)

	containerStarted := false
	defer func() {
		if !containerStarted {
			_ = exec.Command("docker", "start", "pgobouncer-postgres").Run()
		}
	}()
	if output, err := exec.CommandContext(ctx, "docker", "stop", "pgobouncer-postgres").CombinedOutput(); err != nil {
		t.Fatalf("stop PostgreSQL container: %v: %s", err, output)
	}
	if output, err := exec.CommandContext(ctx, "docker", "start", "pgobouncer-postgres").CombinedOutput(); err != nil {
		t.Fatalf("start PostgreSQL container: %v: %s", err, output)
	}
	containerStarted = true
	waitForIntegrationPostgreSQL(t, ctx, backendConfig)

	replacement, err := pgx.ConnectConfig(ctx, clientConfig)
	if err != nil {
		t.Fatalf("connect after restart without restarting proxy: %v", err)
	}
	defer replacement.Close(ctx)
	if err := replacement.QueryRow(ctx, "select 42").Scan(new(int)); err != nil {
		t.Fatalf("query after restart: %v", err)
	}
}

func integrationBackendConfig(t *testing.T) *pgx.ConnConfig {
	t.Helper()

	config, err := pgx.ParseConfig(integrationDatabaseURL())
	if err != nil {
		t.Fatalf("parse integration database URL: %v", err)
	}
	return config
}

func requireIntegrationBackend(t *testing.T, config *pgx.ConnConfig) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatalf("connect to integration PostgreSQL instance: %v; start it with docker start pgobouncer-postgres", err)
	}
	connection.Close(ctx)
}

func integrationProxyConfig(backendConfig *pgx.ConnConfig) Config {
	return Config{
		BackendAddress:     net.JoinHostPort(backendConfig.Host, strconv.Itoa(int(backendConfig.Port))),
		BackendDatabase:    backendConfig.Database,
		BackendUser:        backendConfig.User,
		BackendPassword:    backendConfig.Password,
		ClientAuthMode:     ClientAuthTrust,
		DialTimeout:        time.Second,
		MaxBackends:        2,
		MaxClients:         20,
		MaxPoolWaiters:     20,
		PoolAcquireTimeout: time.Second,
		DrainTimeout:       time.Second,
	}
}

func startIntegrationProxy(t *testing.T, config Config) string {
	address, _ := startIntegrationProxyWithServer(t, config)
	return address
}

func startIntegrationProxyWithServer(t *testing.T, config Config) (string, *Server) {
	t.Helper()

	server, err := NewServer(config, slog.New(slog.NewTextHandler(io.Discard, nil)))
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
		select {
		case err := <-serveResult:
			if err != nil {
				t.Errorf("serve returned an error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("proxy did not stop after cancellation")
		}
	})
	return listener.Addr().String(), server
}

func startUnmanagedIntegrationProxy(t *testing.T, config Config) (string, *Server, context.CancelFunc, <-chan error) {
	t.Helper()
	server, err := NewServer(config, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("create proxy: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	proxyCtx, stopProxy := context.WithCancel(context.Background())
	serveResult := make(chan error, 1)
	go func() { serveResult <- server.Serve(proxyCtx, listener) }()
	return listener.Addr().String(), server, stopProxy, serveResult
}

func waitForIntegrationPostgreSQL(t *testing.T, ctx context.Context, config *pgx.ConnConfig) {
	t.Helper()
	for {
		connection, err := pgx.ConnectConfig(ctx, config)
		if err == nil {
			connection.Close(ctx)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("PostgreSQL did not become ready after restart: %v", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func waitForIntegrationWaiters(t *testing.T, server *Server, expected int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if server.Stats().Pool.WaitingClients == expected {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("waiting clients = %d, want %d", server.Stats().Pool.WaitingClients, expected)
}

func waitForIntegrationBackends(t *testing.T, server *Server, expected int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if server.Stats().Pool.TotalBackends == expected {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("total backends = %d, want %d", server.Stats().Pool.TotalBackends, expected)
}

func waitForBackendQuery(t *testing.T, ctx context.Context, observer *pgx.Conn, marker string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var active bool
		err := observer.QueryRow(
			ctx,
			"select exists (select 1 from pg_stat_activity where state = 'active' and query like '%' || $1 || '%')",
			marker,
		).Scan(&active)
		if err != nil {
			t.Fatalf("inspect backend activity: %v", err)
		}
		if active {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("backend query containing %q did not become active", marker)
}

func integrationClientConfig(t *testing.T, backendConfig *pgx.ConnConfig, proxyAddress string) *pgx.ConnConfig {
	t.Helper()

	clientConfig := backendConfig.Copy()
	host, portText, err := net.SplitHostPort(proxyAddress)
	if err != nil {
		t.Fatalf("parse proxy address: %v", err)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		t.Fatalf("parse proxy port: %v", err)
	}
	clientConfig.Host = host
	clientConfig.Port = uint16(port)
	// Transaction pooling supports the unnamed extended-query protocol but not
	// prepared statements that must remain on one backend across transactions.
	clientConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	return clientConfig
}

func assertPostgreSQLErrorCode(t *testing.T, err error, expectedCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("connection succeeded, want PostgreSQL error %s", expectedCode)
	}

	var postgresError *pgconn.PgError
	if !errors.As(err, &postgresError) {
		t.Fatalf("error = %v, want PostgreSQL error %s", err, expectedCode)
	}
	if postgresError.Code != expectedCode {
		t.Fatalf("PostgreSQL error code = %s, want %s: %v", postgresError.Code, expectedCode, postgresError)
	}
}

func integrationDatabaseURL() string {
	if databaseURL := os.Getenv("PGOBOUNCER_TEST_DATABASE_URL"); databaseURL != "" {
		return databaseURL
	}
	return "postgres://pgobouncer:pgobouncer@127.0.0.1:5432/pgobouncer?sslmode=disable"
}
