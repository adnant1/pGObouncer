package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

const testMaxMessageSize = 1024

func TestReadStartupPacketFromFragmentedReads(t *testing.T) {
	wirePacket := startupPacket(196608, []byte("user\x00alice\x00database\x00app\x00\x00"))

	packet, err := ReadStartupPacket(&chunkReader{data: wirePacket, chunkSize: 2}, testMaxMessageSize)
	if err != nil {
		t.Fatalf("read startup packet: %v", err)
	}
	if packet.Kind() != StartupMessage {
		t.Fatalf("kind = %q, want %q", packet.Kind(), StartupMessage)
	}
	if packet.Code() != 196608 {
		t.Fatalf("code = %d, want 196608", packet.Code())
	}
	if packet.Size() != len(wirePacket) {
		t.Fatalf("size = %d, want %d", packet.Size(), len(wirePacket))
	}

	var forwarded bytes.Buffer
	written, err := packet.WriteTo(&forwarded)
	if err != nil {
		t.Fatalf("write startup packet: %v", err)
	}
	if written != int64(len(wirePacket)) {
		t.Fatalf("written = %d, want %d", written, len(wirePacket))
	}
	if !bytes.Equal(forwarded.Bytes(), wirePacket) {
		t.Fatalf("forwarded packet = %v, want %v", forwarded.Bytes(), wirePacket)
	}
}

func TestReadStartupPacketKinds(t *testing.T) {
	tests := []struct {
		name    string
		code    uint32
		payload []byte
		kind    StartupKind
	}{
		{name: "SSL", code: sslRequestCode, kind: SSLRequest},
		{name: "cancel", code: cancelRequestCode, payload: make([]byte, 8), kind: CancelRequest},
		{name: "GSS encryption", code: gssENCRequestCode, kind: GSSENCRequest},
		{name: "protocol version", code: 196608, kind: StartupMessage},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			packet, err := ReadStartupPacket(bytes.NewReader(startupPacket(test.code, test.payload)), testMaxMessageSize)
			if err != nil {
				t.Fatalf("read startup packet: %v", err)
			}
			if packet.Kind() != test.kind {
				t.Fatalf("kind = %q, want %q", packet.Kind(), test.kind)
			}
		})
	}
}

func TestCancellationKeyRoundTrip(t *testing.T) {
	wantSecret := []byte{1, 2, 3, 4}
	packet, err := NewCancelRequest(42, wantSecret)
	if err != nil {
		t.Fatalf("create cancellation request: %v", err)
	}
	var encoded bytes.Buffer
	if _, err := packet.WriteTo(&encoded); err != nil {
		t.Fatalf("encode cancellation request: %v", err)
	}
	decoded, err := ReadStartupPacket(&encoded, testMaxMessageSize)
	if err != nil {
		t.Fatalf("read cancellation request: %v", err)
	}
	processID, secretKey, err := decoded.CancellationKey()
	if err != nil {
		t.Fatalf("read cancellation key: %v", err)
	}
	if processID != 42 || !bytes.Equal(secretKey, wantSecret) {
		t.Fatalf("cancellation key = %d, %v, want 42, %v", processID, secretKey, wantSecret)
	}

	wantSecret[0] = 9
	_, secretKey, _ = decoded.CancellationKey()
	if secretKey[0] != 1 {
		t.Fatal("cancellation request retained mutable caller secret")
	}
}

func TestParseStartup(t *testing.T) {
	packet, err := ReadStartupPacket(
		bytes.NewReader(startupPacket(ProtocolVersion3, []byte("user\x00alice\x00database\x00app\x00application_name\x00test\x00\x00"))),
		testMaxMessageSize,
	)
	if err != nil {
		t.Fatalf("read startup packet: %v", err)
	}

	startup, err := ParseStartup(packet)
	if err != nil {
		t.Fatalf("parse startup packet: %v", err)
	}
	if startup.ProtocolVersion != ProtocolVersion3 {
		t.Fatalf("protocol version = %d, want %d", startup.ProtocolVersion, ProtocolVersion3)
	}
	if startup.User != "alice" {
		t.Fatalf("user = %q, want alice", startup.User)
	}
	if startup.Database != "app" {
		t.Fatalf("database = %q, want app", startup.Database)
	}
	if startup.Parameters["application_name"] != "test" {
		t.Fatalf("application_name = %q, want test", startup.Parameters["application_name"])
	}
}

func TestParseStartupDefaultsDatabaseToUser(t *testing.T) {
	packet, err := ReadStartupPacket(
		bytes.NewReader(startupPacket(ProtocolVersion3, []byte("user\x00alice\x00\x00"))),
		testMaxMessageSize,
	)
	if err != nil {
		t.Fatalf("read startup packet: %v", err)
	}

	startup, err := ParseStartup(packet)
	if err != nil {
		t.Fatalf("parse startup packet: %v", err)
	}
	if startup.Database != "alice" {
		t.Fatalf("database = %q, want alice", startup.Database)
	}
}

func TestParseStartupRejectsInvalidMessages(t *testing.T) {
	tests := []struct {
		name      string
		code      uint32
		payload   []byte
		targetErr error
	}{
		{name: "unsupported protocol", code: 196609, payload: []byte("user\x00alice\x00\x00"), targetErr: ErrUnsupportedProtocol},
		{name: "missing user", code: ProtocolVersion3, payload: []byte("database\x00app\x00\x00"), targetErr: ErrInvalidStartupMessage},
		{name: "missing list terminator", code: ProtocolVersion3, payload: []byte("user\x00alice\x00"), targetErr: ErrInvalidStartupMessage},
		{name: "unterminated value", code: ProtocolVersion3, payload: []byte("user\x00alice"), targetErr: ErrInvalidStartupMessage},
		{name: "duplicate parameter", code: ProtocolVersion3, payload: []byte("user\x00alice\x00user\x00bob\x00\x00"), targetErr: ErrInvalidStartupMessage},
		{name: "data after terminator", code: ProtocolVersion3, payload: []byte("user\x00alice\x00\x00extra"), targetErr: ErrInvalidStartupMessage},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			packet, err := ReadStartupPacket(bytes.NewReader(startupPacket(test.code, test.payload)), testMaxMessageSize)
			if err != nil {
				t.Fatalf("read startup packet: %v", err)
			}
			if _, err := ParseStartup(packet); !errors.Is(err, test.targetErr) {
				t.Fatalf("error = %v, want %v", err, test.targetErr)
			}
		})
	}
}

func TestReadMultipleMessagesFromOneRead(t *testing.T) {
	firstWireMessage := typedMessage('Q', []byte("select 1\x00"))
	secondWireMessage := typedMessage('X', nil)
	reader := bytes.NewReader(append(firstWireMessage, secondWireMessage...))

	first, err := ReadMessage(reader, testMaxMessageSize)
	if err != nil {
		t.Fatalf("read first message: %v", err)
	}
	second, err := ReadMessage(reader, testMaxMessageSize)
	if err != nil {
		t.Fatalf("read second message: %v", err)
	}

	if first.Type() != 'Q' {
		t.Fatalf("first type = %q, want Q", first.Type())
	}
	if second.Type() != 'X' {
		t.Fatalf("second type = %q, want X", second.Type())
	}
	if reader.Len() != 0 {
		t.Fatalf("reader has %d bytes remaining", reader.Len())
	}
}

func TestReadMessageFromFragmentedReads(t *testing.T) {
	wireMessage := typedMessage('D', []byte("row data"))

	message, err := ReadMessage(&chunkReader{data: wireMessage, chunkSize: 1}, testMaxMessageSize)
	if err != nil {
		t.Fatalf("read message: %v", err)
	}
	if message.Type() != 'D' {
		t.Fatalf("type = %q, want D", message.Type())
	}
	if message.Size() != len(wireMessage) {
		t.Fatalf("size = %d, want %d", message.Size(), len(wireMessage))
	}

	var forwarded bytes.Buffer
	written, err := message.WriteTo(&forwarded)
	if err != nil {
		t.Fatalf("write message: %v", err)
	}
	if written != int64(len(wireMessage)) {
		t.Fatalf("written = %d, want %d", written, len(wireMessage))
	}
	if !bytes.Equal(forwarded.Bytes(), wireMessage) {
		t.Fatalf("forwarded message = %v, want %v", forwarded.Bytes(), wireMessage)
	}
}

func TestReadyForQueryStatus(t *testing.T) {
	message, err := ReadMessage(bytes.NewReader(typedMessage('Z', []byte{'I'})), testMaxMessageSize)
	if err != nil {
		t.Fatalf("read ReadyForQuery: %v", err)
	}
	status, ok := message.ReadyForQueryStatus()
	if !ok || status != 'I' {
		t.Fatalf("ReadyForQueryStatus() = %q, %t, want I, true", status, ok)
	}
	if body := message.Body(); !bytes.Equal(body, []byte{'I'}) {
		t.Fatalf("Body() = %v, want [I]", body)
	}
	body := message.Body()
	body[0] = 'E'
	status, ok = message.ReadyForQueryStatus()
	if !ok || status != 'I' {
		t.Fatalf("mutating Body result changed frame status to %q, %t", status, ok)
	}

	notReady, err := ReadMessage(bytes.NewReader(typedMessage('Q', []byte{'I'})), testMaxMessageSize)
	if err != nil {
		t.Fatalf("read query: %v", err)
	}
	if _, ok := notReady.ReadyForQueryStatus(); ok {
		t.Fatal("query message reported a ReadyForQuery status")
	}
}

func TestReadRejectsInvalidLengths(t *testing.T) {
	tests := []struct {
		name string
		read func([]byte) error
		data []byte
	}{
		{
			name: "startup packet shorter than header",
			data: uint32Bytes(7),
			read: func(data []byte) error {
				_, err := ReadStartupPacket(bytes.NewReader(data), testMaxMessageSize)
				return err
			},
		},
		{
			name: "typed message shorter than length field",
			data: append([]byte{'Q'}, uint32Bytes(3)...),
			read: func(data []byte) error {
				_, err := ReadMessage(bytes.NewReader(data), testMaxMessageSize)
				return err
			},
		},
		{
			name: "length with signed bit set",
			data: append([]byte{'Q'}, uint32Bytes(1<<31)...),
			read: func(data []byte) error {
				_, err := ReadMessage(bytes.NewReader(data), ^uint32(0))
				return err
			},
		},
		{
			name: "SSL request with payload",
			data: startupPacket(sslRequestCode, []byte{0}),
			read: func(data []byte) error {
				_, err := ReadStartupPacket(bytes.NewReader(data), testMaxMessageSize)
				return err
			},
		},
		{
			name: "short cancellation request",
			data: startupPacket(cancelRequestCode, nil),
			read: func(data []byte) error {
				_, err := ReadStartupPacket(bytes.NewReader(data), testMaxMessageSize)
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.read(test.data); !errors.Is(err, ErrInvalidLength) {
				t.Fatalf("error = %v, want ErrInvalidLength", err)
			}
		})
	}
}

func TestReadRejectsOversizedMessagesBeforeReadingBodies(t *testing.T) {
	tests := []struct {
		name string
		read func([]byte) error
		data []byte
	}{
		{
			name: "startup packet",
			data: uint32Bytes(testMaxMessageSize + 1),
			read: func(data []byte) error {
				_, err := ReadStartupPacket(bytes.NewReader(data), testMaxMessageSize)
				return err
			},
		},
		{
			name: "typed message",
			data: append([]byte{'Q'}, uint32Bytes(testMaxMessageSize+1)...),
			read: func(data []byte) error {
				_, err := ReadMessage(bytes.NewReader(data), testMaxMessageSize)
				return err
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.read(test.data); !errors.Is(err, ErrMessageTooLarge) {
				t.Fatalf("error = %v, want ErrMessageTooLarge", err)
			}
		})
	}
}

func TestReadReportsTruncatedBodies(t *testing.T) {
	_, err := ReadMessage(bytes.NewReader(typedMessage('Q', []byte("query"))[:7]), testMaxMessageSize)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("error = %v, want io.ErrUnexpectedEOF", err)
	}
}

type chunkReader struct {
	data      []byte
	chunkSize int
}

func (r *chunkReader) Read(destination []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	readSize := min(len(destination), r.chunkSize, len(r.data))
	copy(destination, r.data[:readSize])
	r.data = r.data[readSize:]
	return readSize, nil
}

func startupPacket(code uint32, payload []byte) []byte {
	packet := make([]byte, lengthFieldSize+startupCodeSize+len(payload))
	binary.BigEndian.PutUint32(packet, uint32(len(packet)))
	binary.BigEndian.PutUint32(packet[lengthFieldSize:], code)
	copy(packet[lengthFieldSize+startupCodeSize:], payload)
	return packet
}

func typedMessage(messageType byte, payload []byte) []byte {
	message := make([]byte, messageTypeSize+lengthFieldSize+len(payload))
	message[0] = messageType
	binary.BigEndian.PutUint32(message[messageTypeSize:], uint32(lengthFieldSize+len(payload)))
	copy(message[messageTypeSize+lengthFieldSize:], payload)
	return message
}

func uint32Bytes(value uint32) []byte {
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, value)
	return data
}
