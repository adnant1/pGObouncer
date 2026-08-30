package proxy

import "testing"

func TestBackendRelayStateRequiresEveryProtocolCycleToFinish(t *testing.T) {
	state := new(backendRelayState)

	state.forwarded('P')
	state.readyForQuery()
	if state.certain() {
		t.Fatal("state became certain without a cycle-ending frontend message")
	}

	state.forwarded('S')
	state.readyForQuery()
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
