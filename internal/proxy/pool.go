package proxy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

var (
	errBackendPoolClosed = errors.New("backend pool is closed")
	errPoolQueueFull     = errors.New("backend pool wait queue is full")
)

// PoolStats is a point-in-time snapshot of backend ownership and waiting.
type PoolStats struct {
	ActiveBackends     int
	IdleBackends       int
	Connecting         int
	WaitingClients     int
	TotalBackends      int
	WaitCount          uint64
	TotalWaitTime      time.Duration
	ConnectionFailures uint64
	DiscardedBackends  uint64
}

type backendConnector func(context.Context) (*establishedBackend, error)

type poolAssignment struct {
	backend *establishedBackend
	create  bool
	err     error
}

type poolWaiter struct {
	result  chan poolAssignment
	started time.Time
}

type backendPool struct {
	mu                 sync.Mutex
	maximum            int
	maximumWaiters     int
	healthTimeout      time.Duration
	connecting         int
	all                map[*establishedBackend]struct{}
	idle               []*establishedBackend
	waiters            []*poolWaiter
	waitCount          uint64
	totalWaitTime      time.Duration
	connectionFailures uint64
	discardedBackends  uint64
	closed             bool
	connect            backendConnector
}

func newBackendPool(maximum, maximumWaiters int, healthTimeout time.Duration, connect backendConnector) *backendPool {
	return &backendPool{
		maximum:        maximum,
		maximumWaiters: maximumWaiters,
		healthTimeout:  healthTimeout,
		all:            make(map[*establishedBackend]struct{}),
		connect:        connect,
	}
}

func (p *backendPool) acquire(ctx context.Context, maxMessageSize uint32) (*establishedBackend, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		assignment, err := p.acquireAssignment(ctx)
		if err != nil {
			return nil, err
		}
		if assignment.create {
			return p.finishConnection(ctx)
		}
		if err := validateBackend(assignment.backend, maxMessageSize, p.healthTimeout); err == nil {
			return assignment.backend, nil
		}
		p.discard(assignment.backend)
	}
}

func (p *backendPool) acquireAssignment(ctx context.Context) (poolAssignment, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return poolAssignment{}, errBackendPoolClosed
	}
	if len(p.waiters) == 0 {
		if backend := p.takeIdleLocked(); backend != nil {
			p.mu.Unlock()
			return poolAssignment{backend: backend}, nil
		}
		if len(p.all)+p.connecting < p.maximum {
			p.connecting++
			p.mu.Unlock()
			return poolAssignment{create: true}, nil
		}
	}
	if len(p.waiters) >= p.maximumWaiters {
		p.mu.Unlock()
		return poolAssignment{}, errPoolQueueFull
	}

	waiter := &poolWaiter{result: make(chan poolAssignment, 1), started: time.Now()}
	p.waiters = append(p.waiters, waiter)
	p.waitCount++
	p.dispatchLocked()
	p.mu.Unlock()

	select {
	case assignment := <-waiter.result:
		if err := ctx.Err(); err != nil {
			p.reclaimAssignment(assignment)
			return poolAssignment{}, err
		}
		return assignment, assignment.err
	case <-ctx.Done():
		p.mu.Lock()
		removed := p.removeWaiterLocked(waiter)
		p.mu.Unlock()
		if removed {
			return poolAssignment{}, ctx.Err()
		}

		// Assignment and cancellation raced after the waiter left the queue.
		// Reclaim its reserved resource so a cancelled waiter cannot consume it.
		assignment := <-waiter.result
		p.reclaimAssignment(assignment)
		return poolAssignment{}, ctx.Err()
	}
}

func (p *backendPool) finishConnection(ctx context.Context) (*establishedBackend, error) {
	backend, err := p.connect(ctx)

	p.mu.Lock()
	p.connecting--
	if err != nil {
		p.connectionFailures++
	}
	if err == nil && !p.closed {
		p.all[backend] = struct{}{}
	}
	closed := p.closed
	p.dispatchLocked()
	p.mu.Unlock()

	if err != nil {
		return nil, err
	}
	if closed {
		_ = backend.connection.Close()
		return nil, errBackendPoolClosed
	}
	return backend, nil
}

func (p *backendPool) release(backend *establishedBackend) {
	p.mu.Lock()
	if p.closed {
		delete(p.all, backend)
		p.mu.Unlock()
		_ = backend.connection.Close()
		return
	}
	p.idle = append(p.idle, backend)
	p.dispatchLocked()
	p.mu.Unlock()
}

func (p *backendPool) discard(backend *establishedBackend) {
	_ = backend.connection.Close()
	p.mu.Lock()
	delete(p.all, backend)
	p.discardedBackends++
	p.dispatchLocked()
	p.mu.Unlock()
}

func (p *backendPool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	backends := make([]*establishedBackend, 0, len(p.all))
	for backend := range p.all {
		backends = append(backends, backend)
	}
	clear(p.all)
	p.idle = nil
	for _, waiter := range p.waiters {
		p.finishWaitLocked(waiter)
		waiter.result <- poolAssignment{err: errBackendPoolClosed}
	}
	p.waiters = nil
	p.mu.Unlock()

	for _, backend := range backends {
		_ = backend.connection.Close()
	}
}

func (p *backendPool) stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()

	return PoolStats{
		ActiveBackends:     len(p.all) - len(p.idle),
		IdleBackends:       len(p.idle),
		Connecting:         p.connecting,
		WaitingClients:     len(p.waiters),
		TotalBackends:      len(p.all) + p.connecting,
		WaitCount:          p.waitCount,
		TotalWaitTime:      p.totalWaitTime,
		ConnectionFailures: p.connectionFailures,
		DiscardedBackends:  p.discardedBackends,
	}
}

func (p *backendPool) dispatchLocked() {
	for len(p.waiters) > 0 {
		assignment := poolAssignment{}
		if backend := p.takeIdleLocked(); backend != nil {
			assignment.backend = backend
		} else if len(p.all)+p.connecting < p.maximum {
			p.connecting++
			assignment.create = true
		} else {
			return
		}

		waiter := p.waiters[0]
		p.waiters = p.waiters[1:]
		p.finishWaitLocked(waiter)
		waiter.result <- assignment
	}
}

func (p *backendPool) takeIdleLocked() *establishedBackend {
	if len(p.idle) == 0 {
		return nil
	}
	backend := p.idle[0]
	p.idle = p.idle[1:]
	return backend
}

func (p *backendPool) removeWaiterLocked(target *poolWaiter) bool {
	for index, waiter := range p.waiters {
		if waiter != target {
			continue
		}
		p.waiters = append(p.waiters[:index], p.waiters[index+1:]...)
		p.finishWaitLocked(waiter)
		return true
	}
	return false
}

func (p *backendPool) finishWaitLocked(waiter *poolWaiter) {
	p.totalWaitTime += time.Since(waiter.started)
}

func (p *backendPool) reclaimAssignment(assignment poolAssignment) {
	if assignment.backend != nil {
		p.release(assignment.backend)
		return
	}
	if assignment.create {
		p.mu.Lock()
		p.connecting--
		p.dispatchLocked()
		p.mu.Unlock()
	}
}

func validateBackend(backend *establishedBackend, maxMessageSize uint32, timeout time.Duration) error {
	if err := backend.connection.SetDeadline(time.Now().Add(timeout)); err != nil {
		return fmt.Errorf("set backend validation deadline: %w", err)
	}
	defer backend.connection.SetDeadline(time.Time{})

	query, err := (&pgproto3.Query{String: "DISCARD ALL"}).Encode(nil)
	if err != nil {
		return fmt.Errorf("encode backend validation query: %w", err)
	}
	if err := writeBytes(backend.connection, query); err != nil {
		return fmt.Errorf("write backend validation query: %w", err)
	}

	queryFailed := false
	for {
		message, err := protocol.ReadMessage(backend.connection, maxMessageSize)
		if err != nil {
			return fmt.Errorf("read backend validation response: %w", err)
		}
		switch message.Type() {
		case 'E':
			queryFailed = true
		case 'Z':
			status, ok := message.ReadyForQueryStatus()
			if !ok || status != 'I' || queryFailed {
				return errors.New("backend validation did not finish idle")
			}
			backend.transactionStatus = status
			return nil
		}
	}
}
