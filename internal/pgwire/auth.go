package pgwire

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"strings"

	"gosql/internal/config"
)

// Authenticate performs client authentication based on configured auth_method.
func Authenticate(r io.Reader, w io.Writer, user string, cfg *config.Config) error {
	switch cfg.AuthMethod {
	case config.AuthTrust, "":
		return WriteAuthenticationOk(w)

	case config.AuthPassword:
		if err := WriteAuthenticationCleartextPassword(w); err != nil {
			return err
		}
		flushWriter(w)
		pass, err := readPasswordMsg(r)
		if err != nil {
			return err
		}
		if user == cfg.Superuser && pass == cfg.SuperuserPassword {
			return WriteAuthenticationOk(w)
		}
		_ = WriteErrorResponse(w, "FATAL", "28P01", fmt.Sprintf("password authentication failed for user %q", user))
		flushWriter(w)
		return fmt.Errorf("authentication failed for user %q", user)

	case config.AuthMD5:
		var salt [4]byte
		_, _ = rand.Read(salt[:])
		if err := writeAuthMD5(w, salt); err != nil {
			return err
		}
		flushWriter(w)
		resp, err := readPasswordMsg(r)
		if err != nil {
			return err
		}
		inner := md5Hex(cfg.SuperuserPassword + user)
		expected := "md5" + md5Hex(inner+string(salt[:]))
		if user == cfg.Superuser && resp == expected {
			return WriteAuthenticationOk(w)
		}
		_ = WriteErrorResponse(w, "FATAL", "28P01", fmt.Sprintf("password authentication failed for user %q", user))
		flushWriter(w)
		return fmt.Errorf("md5 authentication failed for user %q", user)

	case config.AuthSCRAM:
		return authenticateSCRAM(r, w, user, cfg)

	default:
		return WriteAuthenticationOk(w)
	}
}

func readPasswordMsg(r io.Reader) (string, error) {
	msgType, length, err := ReadMessageHeader(r)
	if err != nil {
		return "", fmt.Errorf("failed to read password message: %w", err)
	}
	if msgType != TypePassword {
		return "", fmt.Errorf("expected password message ('p'), got %c", msgType)
	}
	payload := make([]byte, length-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return "", fmt.Errorf("failed to read password payload: %w", err)
	}
	return string(bytes.TrimRight(payload, "\x00")), nil
}

func writeAuthMD5(w io.Writer, salt [4]byte) error {
	var buf [13]byte
	buf[0] = TypeAuth
	binary.BigEndian.PutUint32(buf[1:5], 12)
	binary.BigEndian.PutUint32(buf[5:9], 5)
	copy(buf[9:13], salt[:])
	_, err := w.Write(buf[:])
	return err
}

func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func authenticateSCRAM(r io.Reader, w io.Writer, user string, cfg *config.Config) error {
	// Send AuthenticationSASL (code 10) listing SCRAM-SHA-256
	mech := "SCRAM-SHA-256\x00\x00"
	hdr := make([]byte, 9+len(mech))
	hdr[0] = TypeAuth
	binary.BigEndian.PutUint32(hdr[1:5], uint32(8+len(mech)))
	binary.BigEndian.PutUint32(hdr[5:9], 10)
	copy(hdr[9:], mech)
	if _, err := w.Write(hdr); err != nil {
		return err
	}
	flushWriter(w)

	// Read SASLInitialResponse ('p')
	msgType, length, err := ReadMessageHeader(r)
	if err != nil || msgType != TypePassword {
		return fmt.Errorf("expected SASL initial response, got %c (%v)", msgType, err)
	}
	payload := make([]byte, length-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return err
	}
	off := 0
	_, _ = readCString(payload, &off) // mechanism name
	if off+4 > len(payload) {
		return fmt.Errorf("malformed SASLInitialResponse")
	}
	initLen := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))
	off += 4
	if initLen <= 0 || off+initLen > len(payload) {
		return fmt.Errorf("missing client-first-message")
	}
	clientFirst := string(payload[off : off+initLen])
	// strip gs2-header (e.g. "n,,")
	gs2End := strings.Index(clientFirst, "n=")
	if gs2End < 0 {
		return fmt.Errorf("invalid SCRAM client-first-message")
	}
	clientFirstBare := clientFirst[gs2End:]
	clientNonce := extractScramAttr(clientFirstBare, "r=")

	var srvRand [18]byte
	_, _ = rand.Read(srvRand[:])
	combinedNonce := clientNonce + base64.StdEncoding.EncodeToString(srvRand[:])

	var saltBytes [16]byte
	_, _ = rand.Read(saltBytes[:])
	saltB64 := base64.StdEncoding.EncodeToString(saltBytes[:])
	iters := 4096
	serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", combinedNonce, saltB64, iters)

	// Send AuthenticationSASLContinue (code 11)
	contBuf := make([]byte, 9+len(serverFirst))
	contBuf[0] = TypeAuth
	binary.BigEndian.PutUint32(contBuf[1:5], uint32(8+len(serverFirst)))
	binary.BigEndian.PutUint32(contBuf[5:9], 11)
	copy(contBuf[9:], serverFirst)
	if _, err := w.Write(contBuf); err != nil {
		return err
	}
	flushWriter(w)

	// Read SASLResponse ('p')
	msgType, length, err = ReadMessageHeader(r)
	if err != nil || msgType != TypePassword {
		return fmt.Errorf("expected SASL response, got %c (%v)", msgType, err)
	}
	respPayload := make([]byte, length-4)
	if _, err := io.ReadFull(r, respPayload); err != nil {
		return err
	}
	clientFinal := string(respPayload)
	pIdx := strings.Index(clientFinal, ",p=")
	if pIdx < 0 {
		return fmt.Errorf("missing client proof")
	}
	clientFinalWithoutProof := clientFinal[:pIdx]
	clientProofB64 := clientFinal[pIdx+3:]
	clientProof, err := base64.StdEncoding.DecodeString(clientProofB64)
	if err != nil {
		return err
	}

	saltedPassword := pbkdf2SHA256([]byte(cfg.SuperuserPassword), saltBytes[:], iters)
	clientKey := hmacSHA256(saltedPassword, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	authMessage := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	clientSig := hmacSHA256(storedKey[:], []byte(authMessage))

	recoveredClientKey := make([]byte, len(clientProof))
	for i := range clientProof {
		if i < len(clientSig) {
			recoveredClientKey[i] = clientProof[i] ^ clientSig[i]
		}
	}
	recoveredStored := sha256.Sum256(recoveredClientKey)
	if user != cfg.Superuser || !hmac.Equal(recoveredStored[:], storedKey[:]) {
		_ = WriteErrorResponse(w, "FATAL", "28P01", fmt.Sprintf("SCRAM authentication failed for user %q", user))
		return fmt.Errorf("scram authentication failed for user %q", user)
	}

	serverKey := hmacSHA256(saltedPassword, []byte("Server Key"))
	serverSig := hmacSHA256(serverKey, []byte(authMessage))
	serverFinal := "v=" + base64.StdEncoding.EncodeToString(serverSig)

	finBuf := make([]byte, 9+len(serverFinal))
	finBuf[0] = TypeAuth
	binary.BigEndian.PutUint32(finBuf[1:5], uint32(8+len(serverFinal)))
	binary.BigEndian.PutUint32(finBuf[5:9], 12)
	copy(finBuf[9:], serverFinal)
	if _, err := w.Write(finBuf); err != nil {
		return err
	}
	return WriteAuthenticationOk(w)
}

func flushWriter(w io.Writer) {
	if f, ok := w.(interface{ Flush() error }); ok {
		_ = f.Flush()
	}
}

func extractScramAttr(msg, prefix string) string {
	for _, part := range strings.Split(msg, ",") {
		if strings.HasPrefix(part, prefix) {
			return strings.TrimPrefix(part, prefix)
		}
	}
	return ""
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

func pbkdf2SHA256(password, salt []byte, iter int) []byte {
	mac := hmac.New(sha256.New, password)
	var u [32]byte
	var dk [32]byte
	var block [4]byte
	binary.BigEndian.PutUint32(block[:], 1)
	mac.Write(salt)
	mac.Write(block[:])
	sum := mac.Sum(u[:0])
	copy(dk[:], sum)
	for i := 2; i <= iter; i++ {
		mac.Reset()
		mac.Write(u[:])
		_ = mac.Sum(u[:0])
		for j := range dk {
			dk[j] ^= u[j]
		}
	}
	res := make([]byte, 32)
	copy(res, dk[:])
	return res
}
