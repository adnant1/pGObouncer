package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

const (
	lengthFieldSize = 4
	startupCodeSize = 4
	messageTypeSize = 1
)

var (
	ErrInvalidLength         = errors.New("invalid PostgreSQL message length")
	ErrMessageTooLarge       = errors.New("PostgreSQL message exceeds size limit")
	ErrInvalidStartupMessage = errors.New("invalid PostgreSQL startup message")
	ErrUnsupportedProtocol   = errors.New("unsupported PostgreSQL protocol version")
)

const ProtocolVersion3 uint32 = 196608

type StartupKind string

const (
	StartupMessage    StartupKind = "startup"
	SSLRequest        StartupKind = "SSL request"
	CancelRequest     StartupKind = "cancel request"
	GSSENCRequest     StartupKind = "GSS encryption request"
	sslRequestCode                = 80877103
	cancelRequestCode             = 80877102
	gssENCRequestCode             = 80877104
)

type StartupPacket struct {
	data []byte
	kind StartupKind
	code uint32
}

type Startup struct {
	ProtocolVersion uint32
	User            string
	Database        string
	Parameters      map[string]string
}

func ReadStartupPacket(reader io.Reader, maxSize uint32) (StartupPacket, error) {
	lengthBytes := make([]byte, lengthFieldSize)
	if _, err := io.ReadFull(reader, lengthBytes); err != nil {
		return StartupPacket{}, err
	}

	length := binary.BigEndian.Uint32(lengthBytes)
	if err := validateLength(length, lengthFieldSize+startupCodeSize, maxSize); err != nil {
		return StartupPacket{}, fmt.Errorf("read startup packet: %w", err)
	}

	data := make([]byte, length)
	copy(data, lengthBytes)
	if _, err := io.ReadFull(reader, data[lengthFieldSize:]); err != nil {
		return StartupPacket{}, fmt.Errorf("read startup packet body: %w", err)
	}

	code := binary.BigEndian.Uint32(data[lengthFieldSize : lengthFieldSize+startupCodeSize])
	kind := startupKind(code)
	if err := validateStartupPacketSize(kind, length); err != nil {
		return StartupPacket{}, err
	}
	return StartupPacket{
		data: data,
		kind: kind,
		code: code,
	}, nil
}

func (p StartupPacket) Kind() StartupKind {
	return p.kind
}

func (p StartupPacket) Code() uint32 {
	return p.code
}

func (p StartupPacket) Size() int {
	return len(p.data)
}

// CancellationKey returns the process ID and secret from a cancellation request.
func (p StartupPacket) CancellationKey() (uint32, []byte, error) {
	if p.kind != CancelRequest || len(p.data) != 16 {
		return 0, nil, fmt.Errorf("%w: packet is not a cancellation request", ErrInvalidStartupMessage)
	}
	secretKey := make([]byte, 4)
	copy(secretKey, p.data[12:16])
	return binary.BigEndian.Uint32(p.data[8:12]), secretKey, nil
}

// NewCancelRequest constructs a PostgreSQL cancellation request packet.
func NewCancelRequest(processID uint32, secretKey []byte) (StartupPacket, error) {
	if len(secretKey) != 4 {
		return StartupPacket{}, fmt.Errorf("cancellation secret key has length %d, want 4", len(secretKey))
	}
	data := make([]byte, 16)
	binary.BigEndian.PutUint32(data, uint32(len(data)))
	binary.BigEndian.PutUint32(data[4:8], cancelRequestCode)
	binary.BigEndian.PutUint32(data[8:12], processID)
	copy(data[12:16], secretKey)
	return StartupPacket{data: data, kind: CancelRequest, code: cancelRequestCode}, nil
}

func (p StartupPacket) WriteTo(writer io.Writer) (int64, error) {
	written, err := writeFull(writer, p.data)
	if err != nil {
		return int64(written), fmt.Errorf("write startup packet: %w", err)
	}
	return int64(written), nil
}

func ParseStartup(packet StartupPacket) (Startup, error) {
	if packet.Kind() != StartupMessage {
		return Startup{}, fmt.Errorf("%w: packet kind is %s", ErrInvalidStartupMessage, packet.Kind())
	}
	if packet.Code() != ProtocolVersion3 {
		return Startup{}, fmt.Errorf("%w: got %d, want %d", ErrUnsupportedProtocol, packet.Code(), ProtocolVersion3)
	}

	payload := packet.data[lengthFieldSize+startupCodeSize:]
	parameters, err := parseStartupParameters(payload)
	if err != nil {
		return Startup{}, err
	}

	user := parameters["user"]
	if user == "" {
		return Startup{}, fmt.Errorf("%w: user parameter is required", ErrInvalidStartupMessage)
	}
	database := parameters["database"]
	if database == "" {
		database = user
	}

	return Startup{
		ProtocolVersion: packet.Code(),
		User:            user,
		Database:        database,
		Parameters:      parameters,
	}, nil
}

type Message struct {
	data        []byte
	messageType byte
}

func ReadMessage(reader io.Reader, maxSize uint32) (Message, error) {
	header := make([]byte, messageTypeSize+lengthFieldSize)
	if _, err := io.ReadFull(reader, header); err != nil {
		return Message{}, err
	}

	length := binary.BigEndian.Uint32(header[messageTypeSize:])
	if err := validateLength(length, lengthFieldSize, maxSize); err != nil {
		return Message{}, fmt.Errorf("read message type %q: %w", header[0], err)
	}

	data := make([]byte, messageTypeSize+int(length))
	copy(data, header)
	if _, err := io.ReadFull(reader, data[len(header):]); err != nil {
		return Message{}, fmt.Errorf("read message type %q body: %w", header[0], err)
	}

	return Message{
		data:        data,
		messageType: header[0],
	}, nil
}

func (m Message) Type() byte {
	return m.messageType
}

func (m Message) Size() int {
	return len(m.data)
}

// Body returns a copy of the message bytes after its type and length fields.
func (m Message) Body() []byte {
	body := make([]byte, len(m.data)-messageTypeSize-lengthFieldSize)
	copy(body, m.data[messageTypeSize+lengthFieldSize:])
	return body
}

// ReadyForQueryStatus returns the transaction status only when the message is
// a complete ReadyForQuery frame.
func (m Message) ReadyForQueryStatus() (byte, bool) {
	if m.messageType != 'Z' || len(m.data) != messageTypeSize+lengthFieldSize+1 {
		return 0, false
	}
	return m.data[len(m.data)-1], true
}

func (m Message) WriteTo(writer io.Writer) (int64, error) {
	written, err := writeFull(writer, m.data)
	if err != nil {
		return int64(written), fmt.Errorf("write message type %q: %w", m.messageType, err)
	}
	return int64(written), nil
}

func validateLength(length, minimum, maximum uint32) error {
	if length < minimum {
		return fmt.Errorf("%w: got %d, minimum is %d", ErrInvalidLength, length, minimum)
	}
	if length > math.MaxInt32 {
		return fmt.Errorf("%w: got %d, maximum protocol length is %d", ErrInvalidLength, length, math.MaxInt32)
	}
	if length > maximum {
		return fmt.Errorf("%w: got %d, maximum is %d", ErrMessageTooLarge, length, maximum)
	}
	return nil
}

func startupKind(code uint32) StartupKind {
	switch code {
	case sslRequestCode:
		return SSLRequest
	case cancelRequestCode:
		return CancelRequest
	case gssENCRequestCode:
		return GSSENCRequest
	default:
		return StartupMessage
	}
}

func validateStartupPacketSize(kind StartupKind, size uint32) error {
	var expectedSize uint32
	switch kind {
	case SSLRequest, GSSENCRequest:
		expectedSize = 8
	case CancelRequest:
		expectedSize = 16
	default:
		return nil
	}
	if size != expectedSize {
		return fmt.Errorf("%w: %s has size %d, want %d", ErrInvalidLength, kind, size, expectedSize)
	}
	return nil
}

func parseStartupParameters(payload []byte) (map[string]string, error) {
	parameters := make(map[string]string)
	for len(payload) > 0 {
		if payload[0] == 0 {
			if len(payload) != 1 {
				return nil, fmt.Errorf("%w: data follows parameter terminator", ErrInvalidStartupMessage)
			}
			return parameters, nil
		}

		name, remaining, ok := readCString(payload)
		if !ok || name == "" {
			return nil, fmt.Errorf("%w: parameter name is not terminated or is empty", ErrInvalidStartupMessage)
		}
		value, remaining, ok := readCString(remaining)
		if !ok {
			return nil, fmt.Errorf("%w: value for parameter %q is not terminated", ErrInvalidStartupMessage, name)
		}
		if _, exists := parameters[name]; exists {
			return nil, fmt.Errorf("%w: duplicate parameter %q", ErrInvalidStartupMessage, name)
		}

		parameters[name] = value
		payload = remaining
	}

	return nil, fmt.Errorf("%w: parameter list has no terminator", ErrInvalidStartupMessage)
}

func readCString(data []byte) (string, []byte, bool) {
	terminator := bytes.IndexByte(data, 0)
	if terminator < 0 {
		return "", nil, false
	}
	return string(data[:terminator]), data[terminator+1:], true
}

func writeFull(writer io.Writer, data []byte) (int, error) {
	totalWritten := 0
	for len(data) > 0 {
		written, err := writer.Write(data)
		totalWritten += written
		if err != nil {
			return totalWritten, err
		}
		if written == 0 {
			return totalWritten, io.ErrShortWrite
		}
		data = data[written:]
	}
	return totalWritten, nil
}
