package proxy

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/adnant1/pgobouncer/internal/protocol"
)

type cancellationRegistry struct {
	mu       sync.Mutex
	sessions map[uint32]*clientSession
}

type clientSession struct {
	processID uint32
	secretKey [4]byte

	mu      sync.Mutex
	backend *establishedBackend
	closed  bool
}

func newCancellationRegistry() *cancellationRegistry {
	return &cancellationRegistry{sessions: make(map[uint32]*clientSession)}
}

func (r *cancellationRegistry) register() (*clientSession, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for {
		var keyMaterial [8]byte
		if _, err := rand.Read(keyMaterial[:]); err != nil {
			return nil, fmt.Errorf("generate cancellation key: %w", err)
		}
		processID := binary.BigEndian.Uint32(keyMaterial[:4])
		if processID == 0 || binary.BigEndian.Uint32(keyMaterial[4:]) == 0 {
			continue
		}
		if _, exists := r.sessions[processID]; exists {
			continue
		}

		session := &clientSession{processID: processID}
		copy(session.secretKey[:], keyMaterial[4:])
		r.sessions[processID] = session
		return session, nil
	}
}

func (r *cancellationRegistry) unregister(session *clientSession) {
	session.mu.Lock()
	session.closed = true
	session.backend = nil
	session.mu.Unlock()

	r.mu.Lock()
	if r.sessions[session.processID] == session {
		delete(r.sessions, session.processID)
	}
	r.mu.Unlock()
}

func (r *cancellationRegistry) cancel(
	ctx context.Context,
	packet protocol.StartupPacket,
	forward func(context.Context, *establishedBackend) error,
) error {
	processID, secretKey, err := packet.CancellationKey()
	if err != nil {
		return err
	}

	r.mu.Lock()
	session := r.sessions[processID]
	r.mu.Unlock()
	if session == nil {
		return nil
	}
	return session.cancel(ctx, secretKey, forward)
}

func (s *clientSession) startupKey() (uint32, []byte) {
	secretKey := make([]byte, len(s.secretKey))
	copy(secretKey, s.secretKey[:])
	return s.processID, secretKey
}

func (s *clientSession) assignBackend(backend *establishedBackend) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("client session is closed")
	}
	if s.backend != nil {
		return errors.New("client session already owns a backend")
	}
	s.backend = backend
	return nil
}

func (s *clientSession) clearBackend(backend *establishedBackend) {
	s.mu.Lock()
	if s.backend == backend {
		s.backend = nil
	}
	s.mu.Unlock()
}

func (s *clientSession) cancel(
	ctx context.Context,
	secretKey []byte,
	forward func(context.Context, *establishedBackend) error,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if subtle.ConstantTimeCompare(secretKey, s.secretKey[:]) != 1 || s.closed || s.backend == nil {
		return nil
	}

	// Keep the session lock through delivery so the relay cannot return this
	// backend to the pool and let the cancellation target a later owner.
	return forward(ctx, s.backend)
}

func (s *Server) forwardCancellation(ctx context.Context, packet protocol.StartupPacket) error {
	return s.cancellations.cancel(ctx, packet, s.forwardBackendCancellation)
}

func (s *Server) forwardBackendCancellation(ctx context.Context, backend *establishedBackend) error {
	packet, err := protocol.NewCancelRequest(backend.processID, backend.secretKey)
	if err != nil {
		return fmt.Errorf("create backend cancellation request: %w", err)
	}
	connection, err := s.dialer.DialContext(ctx, "tcp", s.backendAddress)
	if err != nil {
		return fmt.Errorf("connect backend for cancellation: %w", err)
	}
	defer connection.Close()

	if _, err := packet.WriteTo(connection); err != nil {
		return fmt.Errorf("forward cancellation request: %w", err)
	}
	return nil
}
