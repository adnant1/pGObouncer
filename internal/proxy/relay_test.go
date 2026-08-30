package proxy

import (
	"bytes"
	"errors"
	"testing"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

func TestBackendRelayStateRequiresEveryProtocolCycleToFinish(t *testing.T) {
	state := new(backendRelayState)

	state.forwarded('P')
	if state.readyForQuery() {
		t.Fatal("ReadyForQuery matched without a cycle-ending frontend message")
	}
	if state.certain() {
		t.Fatal("state became certain without a cycle-ending frontend message")
	}

	state.forwarded('S')
	if !state.readyForQuery() {
		t.Fatal("ReadyForQuery did not match the extended protocol cycle")
	}
	if !state.certain() {
		t.Fatal("state remained uncertain after the extended protocol cycle finished")
	}

	state.forwarded('Q')
	state.forwarded('Q')
	state.readyForQuery()
	if state.certain() {
		t.Fatal("state became certain while a pipelined query remained unfinished")
	}
	state.readyForQuery()
	if !state.certain() {
		t.Fatal("state remained uncertain after every pipelined query finished")
	}
}

func TestValidateTransactionMessageRejectsMalformedTerminate(t *testing.T) {
	message, err := protocol.ReadMessage(bytes.NewReader(wireMessage('X', []byte{1})), 1024)
	if err != nil {
		t.Fatalf("read malformed Terminate: %v", err)
	}
	if err := validateTransactionMessage(message); err == nil {
		t.Fatal("malformed Terminate was accepted")
	}
}

func TestValidateTransactionMessageAllowsUnnamedExtendedProtocol(t *testing.T) {
	messages := []pgproto3.FrontendMessage{
		&pgproto3.Parse{Query: "select $1::int"},
		&pgproto3.Bind{},
		&pgproto3.Describe{ObjectType: 'P'},
		&pgproto3.Execute{},
		&pgproto3.Close{ObjectType: 'P'},
	}
	for _, message := range messages {
		if err := validateTransactionMessage(readFrontendMessage(t, message)); err != nil {
			t.Errorf("%T was rejected: %v", message, err)
		}
	}
}

func TestValidateTransactionMessageRejectsSessionBoundProtocol(t *testing.T) {
	messages := []pgproto3.FrontendMessage{
		&pgproto3.Parse{Name: "statement", Query: "select 1"},
		&pgproto3.Bind{PreparedStatement: "statement"},
		&pgproto3.Bind{DestinationPortal: "portal"},
		&pgproto3.Describe{ObjectType: 'S', Name: "statement"},
		&pgproto3.Execute{Portal: "portal"},
		&pgproto3.Close{ObjectType: 'S', Name: "statement"},
	}
	for _, message := range messages {
		err := validateTransactionMessage(readFrontendMessage(t, message))
		if !errors.Is(err, errSessionFeatureNotSupported) {
			t.Errorf("%T error = %v, want unsupported session feature", message, err)
		}
	}
}

func readFrontendMessage(t *testing.T, message pgproto3.FrontendMessage) protocol.Message {
	t.Helper()
	encoded, err := message.Encode(nil)
	if err != nil {
		t.Fatalf("encode %T: %v", message, err)
	}
	framed, err := protocol.ReadMessage(bytes.NewReader(encoded), 1024)
	if err != nil {
		t.Fatalf("read %T: %v", message, err)
	}
	return framed
}
