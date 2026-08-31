package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

func TestBackendPoolLazilyCreatesAndReusesConnection(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(2, 10, time.Second, connector.connect)
	defer pool.close()

	first, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire first backend: %v", err)
	}
	if connector.connectionCount.Load() != 1 {
		t.Fatalf("connections created = %d, want 1", connector.connectionCount.Load())
	}

	pool.release(first)
	second, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire reused backend: %v", err)
	}
	if second != first {
		t.Fatal("pool did not return the established backend")
	}
	if connector.validationCount.Load() != 1 {
		t.Fatalf("backend validations = %d, want 1", connector.validationCount.Load())
	}
	if connector.connectionCount.Load() != 1 {
		t.Fatalf("connections created = %d, want 1", connector.connectionCount.Load())
	}
	pool.release(second)
}

func TestBackendPoolEnforcesExclusiveMaximum(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(1, 10, time.Second, connector.connect)
	defer pool.close()

	first, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire first backend: %v", err)
	}

	secondResult := make(chan *establishedBackend, 1)
	secondError := make(chan error, 1)
	go func() {
		second, err := pool.acquire(context.Background(), 1024)
		secondResult <- second
		secondError <- err
	}()

	select {
	case <-secondResult:
		t.Fatal("second checkout succeeded while the only backend was owned")
	case <-time.After(50 * time.Millisecond):
	}

	pool.release(first)
	select {
	case second := <-secondResult:
		if err := <-secondError; err != nil {
			t.Fatalf("acquire second backend: %v", err)
		}
		if second != first {
			t.Fatal("waiting checkout did not receive the released backend")
		}
		pool.release(second)
	case <-time.After(time.Second):
		t.Fatal("waiting checkout did not resume after release")
	}

	if connector.connectionCount.Load() != 1 {
		t.Fatalf("connections created = %d, want 1", connector.connectionCount.Load())
	}
}

func TestBackendPoolDiscardsBrokenConnection(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(1, 10, time.Second, connector.connect)
	defer pool.close()

	broken, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire first backend: %v", err)
	}
	connector.breakConnection(broken)
	pool.release(broken)

	replacement, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire replacement backend: %v", err)
	}
	if replacement == broken {
		t.Fatal("pool returned a broken backend")
	}
	if connector.connectionCount.Load() != 2 {
		t.Fatalf("connections created = %d, want 2", connector.connectionCount.Load())
	}
	if discarded := pool.stats().DiscardedBackends; discarded != 1 {
		t.Fatalf("discarded backends = %d, want 1", discarded)
	}
	pool.release(replacement)
}

func TestBackendPoolRecordsConnectionFailure(t *testing.T) {
	pool := newBackendPool(1, 1, time.Second, func(context.Context) (*establishedBackend, error) {
		return nil, errors.New("backend unavailable")
	})
	defer pool.close()

	if _, err := pool.acquire(context.Background(), 1024); err == nil {
		t.Fatal("backend acquisition unexpectedly succeeded")
	}
	stats := pool.stats()
	if stats.ConnectionFailures != 1 || stats.TotalBackends != 0 {
		t.Fatalf("pool stats after connection failure = %+v", stats)
	}
}

func TestBackendPoolShutdownClosesIdleAndOwnedConnections(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(2, 10, time.Second, connector.connect)

	idle, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire idle backend: %v", err)
	}
	owned, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire owned backend: %v", err)
	}
	pool.release(idle)
	pool.close()

	connector.waitForClose(t, idle)
	connector.waitForClose(t, owned)
	if _, err := pool.acquire(context.Background(), 1024); err == nil {
		t.Fatal("acquire succeeded after pool shutdown")
	}
}

func TestBackendPoolHandsBackendsToWaitersInFIFOOrder(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(1, 2, time.Second, connector.connect)
	defer pool.close()

	owned, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire owned backend: %v", err)
	}

	firstResult := make(chan *establishedBackend, 1)
	go func() {
		backend, _ := pool.acquire(context.Background(), 1024)
		firstResult <- backend
	}()
	waitForPoolWaiters(t, pool, 1)
	secondResult := make(chan *establishedBackend, 1)
	go func() {
		backend, _ := pool.acquire(context.Background(), 1024)
		secondResult <- backend
	}()
	waitForPoolWaiters(t, pool, 2)

	pool.release(owned)
	var first *establishedBackend
	select {
	case first = <-firstResult:
	case <-secondResult:
		t.Fatal("second waiter acquired the backend before the first waiter")
	case <-time.After(time.Second):
		t.Fatal("first waiter did not acquire the released backend")
	}
	pool.release(first)
	select {
	case second := <-secondResult:
		pool.release(second)
	case <-time.After(time.Second):
		t.Fatal("second waiter did not acquire the subsequently released backend")
	}
}

func TestBackendPoolBoundsAndCancelsWaiters(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(1, 1, time.Second, connector.connect)
	defer pool.close()

	owned, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire owned backend: %v", err)
	}
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waitResult := make(chan error, 1)
	go func() {
		_, err := pool.acquire(waitCtx, 1024)
		waitResult <- err
	}()
	waitForPoolWaiters(t, pool, 1)

	if _, err := pool.acquire(context.Background(), 1024); !errors.Is(err, errPoolQueueFull) {
		t.Fatalf("queue overflow error = %v, want %v", err, errPoolQueueFull)
	}
	cancelWait()
	if err := <-waitResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter error = %v, want context cancellation", err)
	}
	waitForPoolWaiters(t, pool, 0)

	pool.release(owned)
	reacquired, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire after waiter cancellation: %v", err)
	}
	pool.release(reacquired)

	stats := pool.stats()
	if stats.WaitCount != 1 || stats.TotalWaitTime <= 0 {
		t.Fatalf("wait metrics = count %d duration %s, want one completed wait", stats.WaitCount, stats.TotalWaitTime)
	}
}

func TestBackendPoolReportsConnectionMetrics(t *testing.T) {
	connector := newPoolTestConnector(t)
	pool := newBackendPool(1, 1, time.Second, connector.connect)
	defer pool.close()

	backend, err := pool.acquire(context.Background(), 1024)
	if err != nil {
		t.Fatalf("acquire backend: %v", err)
	}
	stats := pool.stats()
	if stats.ActiveBackends != 1 || stats.IdleBackends != 0 || stats.TotalBackends != 1 {
		t.Fatalf("active stats = %+v", stats)
	}

	pool.release(backend)
	stats = pool.stats()
	if stats.ActiveBackends != 0 || stats.IdleBackends != 1 || stats.TotalBackends != 1 {
		t.Fatalf("idle stats = %+v", stats)
	}
}

func waitForPoolWaiters(t *testing.T, pool *backendPool, expected int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pool.stats().WaitingClients == expected {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("waiting clients = %d, want %d", pool.stats().WaitingClients, expected)
}

type poolTestConnector struct {
	t                *testing.T
	connectionCount  atomic.Int32
	validationCount  atomic.Int32
	mu               sync.Mutex
	peers            map[*establishedBackend]net.Conn
	connectionClosed map[*establishedBackend]chan struct{}
}

func newPoolTestConnector(t *testing.T) *poolTestConnector {
	return &poolTestConnector{
		t:                t,
		peers:            make(map[*establishedBackend]net.Conn),
		connectionClosed: make(map[*establishedBackend]chan struct{}),
	}
}

func (c *poolTestConnector) connect(context.Context) (*establishedBackend, error) {
	client, server := net.Pipe()
	backend := &establishedBackend{connection: client, transactionStatus: 'I'}
	closed := make(chan struct{})
	c.connectionCount.Add(1)
	c.mu.Lock()
	c.peers[backend] = server
	c.connectionClosed[backend] = closed
	c.mu.Unlock()

	go func() {
		defer close(closed)
		defer server.Close()
		for {
			message, err := protocol.ReadMessage(server, 1024)
			if err != nil {
				if err != io.EOF && !isConnectionEnd(err) {
					c.t.Errorf("test backend read: %v", err)
				}
				return
			}
			if message.Type() != 'Q' {
				c.t.Errorf("test backend message type = %q, want Q", message.Type())
				return
			}
			c.validationCount.Add(1)
			if err := writeBackendMessages(
				server,
				&pgproto3.CommandComplete{CommandTag: []byte("DISCARD ALL")},
				&pgproto3.ReadyForQuery{TxStatus: 'I'},
			); err != nil {
				return
			}
		}
	}()
	return backend, nil
}

func (c *poolTestConnector) breakConnection(backend *establishedBackend) {
	c.mu.Lock()
	peer := c.peers[backend]
	c.mu.Unlock()
	_ = peer.Close()
}

func (c *poolTestConnector) waitForClose(t *testing.T, backend *establishedBackend) {
	t.Helper()
	c.mu.Lock()
	closed := c.connectionClosed[backend]
	c.mu.Unlock()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("backend connection remained open after pool shutdown")
	}
}
