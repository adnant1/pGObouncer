package proxy

import (
	"context"
	"testing"
	"time"

	"github.com/adnant1/pgobouncer/internal/protocol"
)

func TestCancellationRegistryTargetsCurrentBackend(t *testing.T) {
	registry := newCancellationRegistry()
	session, err := registry.register()
	if err != nil {
		t.Fatalf("register client session: %v", err)
	}
	defer registry.unregister(session)
	backend := &establishedBackend{processID: 10, secretKey: []byte{1, 2, 3, 4}}
	if err := session.assignBackend(backend); err != nil {
		t.Fatalf("assign backend: %v", err)
	}

	packet := clientCancellationPacket(t, session)
	var forwarded *establishedBackend
	if err := registry.cancel(context.Background(), packet, func(_ context.Context, target *establishedBackend) error {
		forwarded = target
		return nil
	}); err != nil {
		t.Fatalf("cancel current backend: %v", err)
	}
	if forwarded != backend {
		t.Fatal("cancellation did not target the client's current backend")
	}

	session.clearBackend(backend)
	forwarded = nil
	if err := registry.cancel(context.Background(), packet, func(_ context.Context, target *establishedBackend) error {
		forwarded = target
		return nil
	}); err != nil {
		t.Fatalf("cancel idle session: %v", err)
	}
	if forwarded != nil {
		t.Fatal("idle client cancellation targeted a backend")
	}
}

func TestCancellationRegistryRejectsWrongAndStaleKeys(t *testing.T) {
	registry := newCancellationRegistry()
	first, err := registry.register()
	if err != nil {
		t.Fatalf("register first session: %v", err)
	}
	backend := &establishedBackend{}
	if err := first.assignBackend(backend); err != nil {
		t.Fatalf("assign first backend: %v", err)
	}
	processID, secretKey := first.startupKey()
	wrongSecret := append([]byte(nil), secretKey...)
	wrongSecret[0] ^= 0xff
	wrongPacket, err := protocol.NewCancelRequest(processID, wrongSecret)
	if err != nil {
		t.Fatalf("create wrong cancellation request: %v", err)
	}
	forwardCount := 0
	forward := func(context.Context, *establishedBackend) error {
		forwardCount++
		return nil
	}
	if err := registry.cancel(context.Background(), wrongPacket, forward); err != nil {
		t.Fatalf("cancel with wrong secret: %v", err)
	}
	if forwardCount != 0 {
		t.Fatal("wrong cancellation secret targeted a backend")
	}

	stalePacket := clientCancellationPacket(t, first)
	first.clearBackend(backend)
	registry.unregister(first)
	second, err := registry.register()
	if err != nil {
		t.Fatalf("register second session: %v", err)
	}
	defer registry.unregister(second)
	if err := second.assignBackend(backend); err != nil {
		t.Fatalf("assign reused backend: %v", err)
	}
	if err := registry.cancel(context.Background(), stalePacket, forward); err != nil {
		t.Fatalf("cancel with stale key: %v", err)
	}
	if forwardCount != 0 {
		t.Fatal("stale cancellation key targeted a later backend owner")
	}
}

func TestCancellationDeliveryBlocksBackendRelease(t *testing.T) {
	registry := newCancellationRegistry()
	session, err := registry.register()
	if err != nil {
		t.Fatalf("register client session: %v", err)
	}
	defer registry.unregister(session)
	backend := &establishedBackend{}
	if err := session.assignBackend(backend); err != nil {
		t.Fatalf("assign backend: %v", err)
	}

	forwardStarted := make(chan struct{})
	allowForward := make(chan struct{})
	cancelDone := make(chan error, 1)
	packet := clientCancellationPacket(t, session)
	go func() {
		cancelDone <- registry.cancel(context.Background(), packet, func(context.Context, *establishedBackend) error {
			close(forwardStarted)
			<-allowForward
			return nil
		})
	}()
	<-forwardStarted
	clearDone := make(chan struct{})
	go func() {
		session.clearBackend(backend)
		close(clearDone)
	}()

	select {
	case <-clearDone:
		t.Fatal("backend was cleared while cancellation delivery was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	close(allowForward)
	if err := <-cancelDone; err != nil {
		t.Fatalf("deliver cancellation: %v", err)
	}
	select {
	case <-clearDone:
	case <-time.After(time.Second):
		t.Fatal("backend was not cleared after cancellation delivery")
	}
}

func TestClosedSessionRejectsBackendAssignment(t *testing.T) {
	registry := newCancellationRegistry()
	session, err := registry.register()
	if err != nil {
		t.Fatalf("register client session: %v", err)
	}
	registry.unregister(session)
	if err := session.assignBackend(&establishedBackend{}); err == nil {
		t.Fatal("closed session accepted a backend")
	}
}

func clientCancellationPacket(t *testing.T, session *clientSession) protocol.StartupPacket {
	t.Helper()
	processID, secretKey := session.startupKey()
	packet, err := protocol.NewCancelRequest(processID, secretKey)
	if err != nil {
		t.Fatalf("create client cancellation request: %v", err)
	}
	return packet
}
