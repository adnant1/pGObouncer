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

var errBackendPoolClosed = errors.New("backend pool is closed")

type backendConnector func(context.Context) (*establishedBackend, error)

type backendPool struct {
	mu            sync.Mutex
	maximum       int
	healthTimeout time.Duration
	connecting    int
	all           map[*establishedBackend]struct{}
	idle          []*establishedBackend
	changed       chan struct{}
	closed        bool
	connect       backendConnector
}

func newBackendPool(maximum int, healthTimeout time.Duration, connect backendConnector) *backendPool {
	return &backendPool{
		maximum:       maximum,
		healthTimeout: healthTimeout,
		all:           make(map[*establishedBackend]struct{}),
		changed:       make(chan struct{}),
		connect:       connect,
	}
}

func (p *backendPool) acquire(ctx context.Context, maxMessageSize uint32) (*establishedBackend, error) {
	for {
		backend, create, changed, err := p.takeOrReserve()
		if err != nil {
			return nil, err
		}
		if backend != nil {
			if err := validateBackend(backend, maxMessageSize, p.healthTimeout); err == nil {
				return backend, nil
			}
			p.discard(backend)
			continue
		}
		if create {
			return p.finishConnection(ctx)
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (p *backendPool) takeOrReserve() (*establishedBackend, bool, <-chan struct{}, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, false, nil, errBackendPoolClosed
	}
	if len(p.idle) > 0 {
		last := len(p.idle) - 1
		backend := p.idle[last]
		p.idle = p.idle[:last]
		return backend, false, nil, nil
	}
	if len(p.all)+p.connecting < p.maximum {
		p.connecting++
		return nil, true, nil, nil
	}
	return nil, false, p.changed, nil
}

func (p *backendPool) finishConnection(ctx context.Context) (*establishedBackend, error) {
	backend, err := p.connect(ctx)

	p.mu.Lock()
	p.connecting--
	if err == nil && !p.closed {
		p.all[backend] = struct{}{}
	}
	closed := p.closed
	p.notifyLocked()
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
	defer p.mu.Unlock()

	if p.closed {
		delete(p.all, backend)
		_ = backend.connection.Close()
		return
	}
	p.idle = append(p.idle, backend)
	p.notifyLocked()
}

func (p *backendPool) discard(backend *establishedBackend) {
	_ = backend.connection.Close()
	p.mu.Lock()
	delete(p.all, backend)
	p.notifyLocked()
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
	p.notifyLocked()
	p.mu.Unlock()

	for _, backend := range backends {
		_ = backend.connection.Close()
	}
}

func (p *backendPool) notifyLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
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
