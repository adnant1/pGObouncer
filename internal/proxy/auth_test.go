package proxy

import (
	"bytes"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/adnant1/pgobouncer/internal/protocol"
)

func TestLoadSCRAMVerifierFile(t *testing.T) {
	verifier := testSCRAMVerifier(t, "correct horse battery staple", []byte("0123456789abcdef"), 4096)
	path := writeTestVerifierFile(t, "# client users\nalice:"+verifier+"\n")

	set, err := loadSCRAMVerifierFile(path)
	if err != nil {
		t.Fatalf("load verifier file: %v", err)
	}
	loaded, ok := set.users["alice"]
	if !ok {
		t.Fatal("alice verifier was not loaded")
	}
	if loaded.iterations != 4096 || !bytes.Equal(loaded.salt, []byte("0123456789abcdef")) {
		t.Fatalf("loaded verifier parameters = %d, %q", loaded.iterations, loaded.salt)
	}
}

func TestLoadSCRAMVerifierFileRejectsUnsafeOrInvalidFiles(t *testing.T) {
	validVerifier := testSCRAMVerifier(t, "password", []byte("0123456789abcdef"), 4096)
	differentIterations := testSCRAMVerifier(t, "password", []byte("fedcba9876543210"), 8192)
	tests := []struct {
		name    string
		content string
		mode    os.FileMode
	}{
		{name: "group readable", content: "alice:" + validVerifier + "\n", mode: 0o640},
		{name: "empty", content: "# no users\n", mode: 0o600},
		{name: "duplicate user", content: "alice:" + validVerifier + "\nalice:" + validVerifier + "\n", mode: 0o600},
		{name: "mixed iterations", content: "alice:" + validVerifier + "\nbob:" + differentIterations + "\n", mode: 0o600},
		{name: "unsupported verifier", content: "alice:md5deadbeef\n", mode: 0o600},
		{name: "short key", content: "alice:SCRAM-SHA-256$4096:c2FsdA==$c2hvcnQ=:c2hvcnQ=\n", mode: 0o600},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "users.conf")
			if err := os.WriteFile(path, []byte(test.content), test.mode); err != nil {
				t.Fatalf("write verifier file: %v", err)
			}
			if _, err := loadSCRAMVerifierFile(path); err == nil {
				t.Fatal("loadSCRAMVerifierFile accepted invalid input")
			}
		})
	}
}

func TestLoadSCRAMVerifierFileRejectsSymlink(t *testing.T) {
	target := writeTestVerifierFile(t, "alice:"+testSCRAMVerifier(t, "password", []byte("0123456789abcdef"), 4096)+"\n")
	link := filepath.Join(t.TempDir(), "users.conf")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("create verifier symlink: %v", err)
	}
	if _, err := loadSCRAMVerifierFile(link); err == nil {
		t.Fatal("loadSCRAMVerifierFile accepted a symbolic link")
	}
}

func TestAuthenticateClientSCRAM(t *testing.T) {
	const (
		user     = "alice"
		password = "correct horse battery staple"
	)
	verifierText := testSCRAMVerifier(t, password, []byte("0123456789abcdef"), 4096)
	verifier, err := parseSCRAMVerifier(verifierText)
	if err != nil {
		t.Fatalf("parse test verifier: %v", err)
	}
	server := &Server{
		clientAuthMode: ClientAuthSCRAM,
		clientSCRAMVerifiers: &scramVerifierSet{
			users: map[string]scramVerifier{user: verifier},
			dummy: verifier,
		},
		maxMessageSize: 1024,
	}
	serverConnection, clientConnection := net.Pipe()
	defer serverConnection.Close()
	defer clientConnection.Close()

	serverResult := make(chan error, 1)
	go func() {
		serverResult <- server.authenticateClient(serverConnection, user)
	}()
	clientResult := make(chan error, 1)
	go func() {
		clientResult <- completeTestSCRAMExchange(clientConnection, password)
	}()

	select {
	case err := <-serverResult:
		if err != nil {
			t.Fatalf("authenticate client: %v", err)
		}
		if err := <-clientResult; err != nil {
			t.Fatalf("complete SCRAM exchange: %v", err)
		}
	case err := <-clientResult:
		if err != nil {
			t.Fatalf("complete SCRAM exchange: %v", err)
		}
		if err := <-serverResult; err != nil {
			t.Fatalf("authenticate client: %v", err)
		}
	}
}

func TestAuthenticateClientSCRAMRejectsWrongPasswordAndUnknownUser(t *testing.T) {
	verifierText := testSCRAMVerifier(t, "correct-password", []byte("0123456789abcdef"), 4096)
	verifier, err := parseSCRAMVerifier(verifierText)
	if err != nil {
		t.Fatalf("parse test verifier: %v", err)
	}
	for _, user := range []string{"alice", "unknown"} {
		t.Run(user, func(t *testing.T) {
			server := &Server{
				clientAuthMode: ClientAuthSCRAM,
				clientSCRAMVerifiers: &scramVerifierSet{
					users: map[string]scramVerifier{"alice": verifier},
					dummy: verifier,
				},
				maxMessageSize: 1024,
			}
			serverConnection, clientConnection := net.Pipe()
			defer serverConnection.Close()
			defer clientConnection.Close()

			serverResult := make(chan error, 1)
			go func() {
				serverResult <- server.authenticateClient(serverConnection, user)
			}()
			if _, err := completeTestSCRAMExchangeUntilProof(clientConnection, "wrong-password"); err != nil {
				t.Fatalf("send SCRAM proof: %v", err)
			}
			if err := <-serverResult; !errors.Is(err, errClientAuthentication) {
				t.Fatalf("authentication error = %v, want %v", err, errClientAuthentication)
			}
		})
	}
}

func completeTestSCRAMExchange(connection net.Conn, password string) error {
	serverSignature, err := completeTestSCRAMExchangeUntilProof(connection, password)
	if err != nil {
		return err
	}
	message, err := protocol.ReadMessage(connection, 1024)
	if err != nil {
		return err
	}
	if message.Type() != 'R' || len(message.Body()) < 4 || binary.BigEndian.Uint32(message.Body()[:4]) != 12 {
		return errors.New("expected AuthenticationSASLFinal")
	}
	want := "v=" + base64.StdEncoding.EncodeToString(serverSignature)
	if string(message.Body()[4:]) != want {
		return errors.New("server signature did not match")
	}
	return nil
}

func completeTestSCRAMExchangeUntilProof(connection net.Conn, password string) ([]byte, error) {
	message, err := protocol.ReadMessage(connection, 1024)
	if err != nil {
		return nil, err
	}
	if message.Type() != 'R' || len(message.Body()) < 4 || binary.BigEndian.Uint32(message.Body()[:4]) != 10 {
		return nil, errors.New("expected AuthenticationSASL")
	}

	clientNonce := "fixed-client-nonce"
	clientFirstBare := "n=,r=" + clientNonce
	clientFirst := "n,," + clientFirstBare
	initialBody := append([]byte(scramMechanism+"\x00"), make([]byte, 4)...)
	binary.BigEndian.PutUint32(initialBody[len(scramMechanism)+1:], uint32(len(clientFirst)))
	initialBody = append(initialBody, clientFirst...)
	if err := writeTestFrontendMessage(connection, 'p', initialBody); err != nil {
		return nil, err
	}

	message, err = protocol.ReadMessage(connection, 1024)
	if err != nil {
		return nil, err
	}
	if message.Type() != 'R' || len(message.Body()) < 4 || binary.BigEndian.Uint32(message.Body()[:4]) != 11 {
		return nil, errors.New("expected AuthenticationSASLContinue")
	}
	serverFirst := string(message.Body()[4:])
	attributes, err := parseSCRAMAttributes(serverFirst)
	if err != nil {
		return nil, err
	}
	iterations, err := strconv.Atoi(attributes['i'])
	if err != nil {
		return nil, err
	}
	salt, err := base64.StdEncoding.DecodeString(attributes['s'])
	if err != nil {
		return nil, err
	}
	saltedPassword, err := pbkdf2.Key(sha256.New, password, salt, iterations, scramKeySize)
	if err != nil {
		return nil, err
	}
	clientKey := testHMAC(saltedPassword, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	clientFinalWithoutProof := "c=biws,r=" + attributes['r']
	authMessage := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	clientSignature := testHMAC(storedKey[:], authMessage)
	proof := make([]byte, scramKeySize)
	for index := range proof {
		proof[index] = clientKey[index] ^ clientSignature[index]
	}
	clientFinal := clientFinalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
	if err := writeTestFrontendMessage(connection, 'p', []byte(clientFinal)); err != nil {
		return nil, err
	}
	return testHMAC(testHMAC(saltedPassword, "Server Key"), authMessage), nil
}

func testSCRAMVerifier(t *testing.T, password string, salt []byte, iterations int) string {
	t.Helper()
	saltedPassword, err := pbkdf2.Key(sha256.New, password, salt, iterations, scramKeySize)
	if err != nil {
		t.Fatalf("derive test password: %v", err)
	}
	storedKey := sha256.Sum256(testHMAC(saltedPassword, "Client Key"))
	serverKey := testHMAC(saltedPassword, "Server Key")
	return fmt.Sprintf(
		"SCRAM-SHA-256$%d:%s$%s:%s",
		iterations,
		base64.StdEncoding.EncodeToString(salt),
		base64.StdEncoding.EncodeToString(storedKey[:]),
		base64.StdEncoding.EncodeToString(serverKey),
	)
}

func testHMAC(key []byte, message string) []byte {
	digest := hmac.New(sha256.New, key)
	_, _ = digest.Write([]byte(message))
	return digest.Sum(nil)
}

func writeTestVerifierFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "users.conf")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write verifier file: %v", err)
	}
	return path
}

func writeTestFrontendMessage(connection net.Conn, messageType byte, body []byte) error {
	message := make([]byte, 5+len(body))
	message[0] = messageType
	binary.BigEndian.PutUint32(message[1:], uint32(4+len(body)))
	copy(message[5:], body)
	_, err := connection.Write(message)
	return err
}
