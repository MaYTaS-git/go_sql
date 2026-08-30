package pgwire

import (
	"bytes"
	"fmt"
	"io"

	"gosql/internal/config"
)

// Authenticate performs client authentication based on configured auth_method.
func Authenticate(r io.Reader, w io.Writer, user string, cfg *config.Config) error {
	switch cfg.AuthMethod {
	case config.AuthTrust:
		return WriteAuthenticationOk(w)

	case config.AuthPassword, config.AuthMD5, config.AuthSCRAM:
		if err := WriteAuthenticationCleartextPassword(w); err != nil {
			return err
		}

		msgType, length, err := ReadMessageHeader(r)
		if err != nil {
			return fmt.Errorf("failed to read password message: %w", err)
		}
		if msgType != TypePassword {
			return fmt.Errorf("expected password message ('p'), got %c", msgType)
		}

		payload := make([]byte, length-4)
		if _, err := io.ReadFull(r, payload); err != nil {
			return fmt.Errorf("failed to read password payload: %w", err)
		}

		// Remove null terminator
		password := string(bytes.TrimRight(payload, "\x00"))

		if user == cfg.Superuser && password == cfg.SuperuserPassword {
			return WriteAuthenticationOk(w)
		}

		_ = WriteErrorResponse(w, "FATAL", "28P01", fmt.Sprintf("password authentication failed for user %q", user))
		return fmt.Errorf("authentication failed for user %q", user)

	default:
		return WriteAuthenticationOk(w)
	}
}
