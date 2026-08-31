package proxy

import (
	"bufio"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/adnant1/pgobouncer/internal/protocol"
	"github.com/jackc/pgx/v5/pgproto3"
)

const (
	scramMechanism    = "SCRAM-SHA-256"
	minimumIterations = 4096
	maximumIterations = 10_000_000
	scramKeySize      = sha256.Size
)

var errClientAuthentication = errors.New("client authentication failed")

type scramVerifier struct {
	iterations int
	salt       []byte
	storedKey  [scramKeySize]byte
	serverKey  [scramKeySize]byte
}

type scramVerifierSet struct {
	users map[string]scramVerifier
	dummy scramVerifier
}

func loadSCRAMVerifierFile(path string) (*scramVerifierSet, error) {
	fileInfo, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if fileInfo.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("verifier file must not be a symbolic link")
	}
	if !fileInfo.Mode().IsRegular() {
		return nil, errors.New("verifier file must be a regular file")
	}
	if fileInfo.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("verifier file must not be accessible by group or other users")
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	openedFileInfo, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(fileInfo, openedFileInfo) {
		return nil, errors.New("verifier file changed while it was being opened")
	}
	if !openedFileInfo.Mode().IsRegular() || openedFileInfo.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("opened verifier file is not a protected regular file")
	}

	verifiers := make(map[string]scramVerifier)
	commonIterations := 0
	commonSaltSize := 0
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 64*1024)
	for lineNumber := 1; scanner.Scan(); lineNumber++ {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		user, encodedVerifier, found := strings.Cut(line, ":")
		if !found || user == "" || encodedVerifier == "" {
			return nil, fmt.Errorf("line %d must contain user:verifier", lineNumber)
		}
		if _, exists := verifiers[user]; exists {
			return nil, fmt.Errorf("line %d duplicates user %q", lineNumber, user)
		}
		verifier, err := parseSCRAMVerifier(encodedVerifier)
		if err != nil {
			return nil, fmt.Errorf("line %d has an invalid verifier: %w", lineNumber, err)
		}
		if commonIterations == 0 {
			commonIterations = verifier.iterations
			commonSaltSize = len(verifier.salt)
		} else if verifier.iterations != commonIterations || len(verifier.salt) != commonSaltSize {
			// Public challenge parameters must not reveal whether a user exists.
			return nil, fmt.Errorf("line %d must use the same iteration count and salt length as the other verifiers", lineNumber)
		}
		verifiers[user] = verifier
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(verifiers) == 0 {
		return nil, errors.New("verifier file contains no users")
	}

	dummy, err := newDummySCRAMVerifier(commonIterations, commonSaltSize)
	if err != nil {
		return nil, fmt.Errorf("create dummy verifier: %w", err)
	}
	return &scramVerifierSet{users: verifiers, dummy: dummy}, nil
}

func parseSCRAMVerifier(encoded string) (scramVerifier, error) {
	fields := strings.Split(encoded, "$")
	if len(fields) != 3 {
		return scramVerifier{}, errors.New("invalid field layout")
	}
	if fields[0] != scramMechanism {
		return scramVerifier{}, errors.New("unsupported mechanism")
	}
	iterationText, saltText, found := strings.Cut(fields[1], ":")
	if !found {
		return scramVerifier{}, errors.New("missing salt")
	}
	iterations, err := strconv.Atoi(iterationText)
	if err != nil || iterations < minimumIterations || iterations > maximumIterations {
		return scramVerifier{}, fmt.Errorf("iteration count must be between %d and %d", minimumIterations, maximumIterations)
	}
	storedKeyText, serverKeyText, found := strings.Cut(fields[2], ":")
	if !found || strings.Contains(serverKeyText, ":") {
		return scramVerifier{}, errors.New("invalid key layout")
	}
	salt, err := base64.StdEncoding.DecodeString(saltText)
	if err != nil || len(salt) == 0 || len(salt) > 1024 {
		return scramVerifier{}, errors.New("salt must be valid base64 between 1 and 1024 decoded bytes")
	}
	storedKey, err := decodeSCRAMKey(storedKeyText)
	if err != nil {
		return scramVerifier{}, errors.New("StoredKey is not a valid SHA-256 key")
	}
	serverKey, err := decodeSCRAMKey(serverKeyText)
	if err != nil {
		return scramVerifier{}, errors.New("ServerKey is not a valid SHA-256 key")
	}
	return scramVerifier{iterations: iterations, salt: salt, storedKey: storedKey, serverKey: serverKey}, nil
}

func decodeSCRAMKey(encoded string) ([scramKeySize]byte, error) {
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(decoded) != scramKeySize {
		return [scramKeySize]byte{}, errors.New("invalid SCRAM key")
	}
	var key [scramKeySize]byte
	copy(key[:], decoded)
	return key, nil
}

func newDummySCRAMVerifier(iterations, saltSize int) (scramVerifier, error) {
	verifier := scramVerifier{iterations: iterations, salt: make([]byte, saltSize)}
	if _, err := io.ReadFull(rand.Reader, verifier.salt); err != nil {
		return scramVerifier{}, err
	}
	if _, err := io.ReadFull(rand.Reader, verifier.storedKey[:]); err != nil {
		return scramVerifier{}, err
	}
	if _, err := io.ReadFull(rand.Reader, verifier.serverKey[:]); err != nil {
		return scramVerifier{}, err
	}
	return verifier, nil
}

func (s *Server) authenticateClient(client io.ReadWriter, user string) error {
	if s.clientAuthMode == ClientAuthTrust {
		return nil
	}
	if s.clientAuthMode != ClientAuthSCRAM || s.clientSCRAMVerifiers == nil {
		return errors.New("client authentication is not configured")
	}
	return s.authenticateClientSCRAM(client, user)
}

func (s *Server) authenticateClientSCRAM(client io.ReadWriter, user string) error {
	if err := writeBackendMessages(client, &pgproto3.AuthenticationSASL{AuthMechanisms: []string{scramMechanism}}); err != nil {
		return err
	}

	initialMessage, err := protocol.ReadMessage(client, s.maxMessageSize)
	if err != nil {
		return err
	}
	mechanism, clientFirst, err := parseSASLInitialResponse(initialMessage)
	if err != nil {
		return fmt.Errorf("%w: invalid SASL initial response", errClientAuthentication)
	}
	if mechanism != scramMechanism {
		return fmt.Errorf("%w: unsupported SASL mechanism", errClientAuthentication)
	}
	clientFirstBare, clientNonce, err := parseSCRAMClientFirst(clientFirst)
	if err != nil {
		return fmt.Errorf("%w: invalid SCRAM client-first message", errClientAuthentication)
	}

	verifier, knownUser := s.clientSCRAMVerifiers.users[user]
	if !knownUser {
		// Unknown users complete the proof calculation instead of failing early.
		verifier = s.clientSCRAMVerifiers.dummy
	}
	serverNonce, err := randomSCRAMNonce()
	if err != nil {
		return err
	}
	combinedNonce := clientNonce + serverNonce
	serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", combinedNonce, base64.StdEncoding.EncodeToString(verifier.salt), verifier.iterations)
	if err := writeBackendMessages(client, &pgproto3.AuthenticationSASLContinue{Data: []byte(serverFirst)}); err != nil {
		return err
	}

	finalMessage, err := protocol.ReadMessage(client, s.maxMessageSize)
	if err != nil {
		return err
	}
	clientFinalWithoutProof, proof, err := parseSCRAMClientFinal(finalMessage, combinedNonce)
	if err != nil {
		return fmt.Errorf("%w: invalid SCRAM client-final message", errClientAuthentication)
	}
	authMessage := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	clientSignature := scramHMAC(verifier.storedKey[:], authMessage)
	clientKey := xorSCRAMKeys(proof, clientSignature)
	computedStoredKey := sha256.Sum256(clientKey)
	validProof := subtle.ConstantTimeCompare(computedStoredKey[:], verifier.storedKey[:]) == 1
	if !knownUser || !validProof {
		return errClientAuthentication
	}

	serverSignature := scramHMAC(verifier.serverKey[:], authMessage)
	serverFinal := "v=" + base64.StdEncoding.EncodeToString(serverSignature)
	if err := writeBackendMessages(client, &pgproto3.AuthenticationSASLFinal{Data: []byte(serverFinal)}); err != nil {
		return err
	}
	return nil
}

func parseSASLInitialResponse(message protocol.Message) (string, string, error) {
	if message.Type() != 'p' {
		return "", "", errors.New("expected SASL initial response")
	}
	body := message.Body()
	nullIndex := strings.IndexByte(string(body), 0)
	if nullIndex <= 0 || len(body) < nullIndex+5 {
		return "", "", errors.New("invalid SASL initial response")
	}
	responseLength := int32(binary.BigEndian.Uint32(body[nullIndex+1 : nullIndex+5]))
	response := body[nullIndex+5:]
	if responseLength < 0 || int(responseLength) != len(response) {
		return "", "", errors.New("invalid SASL initial response length")
	}
	return string(body[:nullIndex]), string(response), nil
}

func parseSCRAMClientFirst(message string) (string, string, error) {
	if !strings.HasPrefix(message, "n,,") {
		return "", "", errors.New("unsupported SCRAM channel binding")
	}
	bare := strings.TrimPrefix(message, "n,,")
	attributes, err := parseSCRAMAttributes(bare)
	_, hasMandatoryExtension := attributes['m']
	_, hasUsername := attributes['n']
	if err != nil || hasMandatoryExtension || !hasUsername || !validSCRAMNonce(attributes['r']) {
		return "", "", errors.New("invalid SCRAM client-first message")
	}
	return bare, attributes['r'], nil
}

func parseSCRAMClientFinal(message protocol.Message, nonce string) (string, []byte, error) {
	if message.Type() != 'p' {
		return "", nil, errors.New("expected SASL response")
	}
	encoded := string(message.Body())
	proofIndex := strings.LastIndex(encoded, ",p=")
	if proofIndex < 0 || strings.Contains(encoded[proofIndex+3:], ",") {
		return "", nil, errors.New("SCRAM proof is missing")
	}
	withoutProof := encoded[:proofIndex]
	attributes, err := parseSCRAMAttributes(encoded)
	if err != nil || attributes['c'] != "biws" || attributes['r'] != nonce || attributes['p'] == "" {
		return "", nil, errors.New("invalid SCRAM client-final message")
	}
	proof, err := base64.StdEncoding.DecodeString(attributes['p'])
	if err != nil || len(proof) != scramKeySize {
		return "", nil, errors.New("invalid SCRAM proof")
	}
	return withoutProof, proof, nil
}

func parseSCRAMAttributes(message string) (map[byte]string, error) {
	attributes := make(map[byte]string)
	for _, field := range strings.Split(message, ",") {
		if len(field) < 2 || field[1] != '=' {
			return nil, errors.New("invalid SCRAM attribute")
		}
		name := field[0]
		if _, exists := attributes[name]; exists {
			return nil, errors.New("duplicate SCRAM attribute")
		}
		attributes[name] = field[2:]
	}
	return attributes, nil
}

func validSCRAMNonce(nonce string) bool {
	if nonce == "" {
		return false
	}
	for _, character := range []byte(nonce) {
		if character < 0x21 || character > 0x7e || character == ',' {
			return false
		}
	}
	return true
}

func randomSCRAMNonce() (string, error) {
	randomBytes := make([]byte, 18)
	if _, err := io.ReadFull(rand.Reader, randomBytes); err != nil {
		return "", err
	}
	return base64.RawStdEncoding.EncodeToString(randomBytes), nil
}

func scramHMAC(key []byte, message string) []byte {
	digest := hmac.New(sha256.New, key)
	_, _ = digest.Write([]byte(message))
	return digest.Sum(nil)
}

func xorSCRAMKeys(left, right []byte) []byte {
	result := make([]byte, scramKeySize)
	for index := range result {
		result[index] = left[index] ^ right[index]
	}
	return result
}
