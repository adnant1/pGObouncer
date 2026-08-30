package protocol

import (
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
	ErrInvalidLength   = errors.New("invalid PostgreSQL message length")
	ErrMessageTooLarge = errors.New("PostgreSQL message exceeds size limit")
)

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
	return StartupPacket{
		data: data,
		kind: startupKind(code),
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

func (p StartupPacket) WriteTo(writer io.Writer) (int64, error) {
	written, err := writeFull(writer, p.data)
	if err != nil {
		return int64(written), fmt.Errorf("write startup packet: %w", err)
	}
	return int64(written), nil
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
