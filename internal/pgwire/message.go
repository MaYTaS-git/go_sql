package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
)

// PostgreSQL Frontend / Backend Message Types
const (
	MsgStartup         = 196608
	MsgSSLRequest      = 80877103
	MsgCancelRequest   = 80877102

	// Frontend -> Backend
	TypePassword   = 'p'
	TypeQuery      = 'Q'
	TypeParse      = 'P'
	TypeBind       = 'B'
	TypeExecute    = 'E'
	TypeDescribe   = 'D'
	TypeSync       = 'S'
	TypeFlush      = 'H'
	TypeClose      = 'C'
	TypeTerminate  = 'X'

	// Backend -> Frontend
	TypeAuth             = 'R'
	TypeBackendKeyData   = 'K'
	TypeParameterStatus  = 'S'
	TypeReadyForQuery    = 'Z'
	TypeRowDescription   = 'T'
	TypeDataRow          = 'D'
	TypeCommandComplete  = 'C'
	TypeErrorResponse    = 'E'
	TypeNoticeResponse   = 'N'
	TypeEmptyQuery       = 'I'
	TypeNoData           = 'n'
	TypeParseComplete    = '1'
	TypeBindComplete     = '2'
	TypeCloseComplete    = '3'
	TypeParamDesc        = 't'
)

// Transaction status indicators for ReadyForQuery ('Z')
const (
	TxStatusIdle  = 'I'
	TxStatusInTxn = 'T'
	TxStatusError = 'E'
)

// ReadStartupMessage reads the initial connection startup packet or SSL request.
func ReadStartupMessage(r io.Reader) (int32, map[string]string, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	msgLen := binary.BigEndian.Uint32(lenBuf[:])
	if msgLen < 8 || msgLen > 10000 {
		return 0, nil, fmt.Errorf("invalid startup message length: %d", msgLen)
	}

	payload := make([]byte, msgLen-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}

	protoVer := int32(binary.BigEndian.Uint32(payload[:4]))
	if protoVer == MsgSSLRequest || protoVer == MsgCancelRequest {
		return protoVer, nil, nil
	}

	// Parse null-terminated string key-value pairs
	params := make(map[string]string)
	data := payload[4:]
	for len(data) > 0 {
		idx := -1
		for i, b := range data {
			if b == 0 {
				idx = i
				break
			}
		}
		if idx == -1 || idx == 0 {
			break
		}
		key := string(data[:idx])
		data = data[idx+1:]

		// Find value
		idxVal := -1
		for i, b := range data {
			if b == 0 {
				idxVal = i
				break
			}
		}
		if idxVal == -1 {
			break
		}
		val := string(data[:idxVal])
		data = data[idxVal+1:]

		params[key] = val
	}

	return protoVer, params, nil
}

// ReadMessageHeader reads 1-byte message type and 4-byte payload length.
func ReadMessageHeader(r io.Reader) (byte, int32, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, err
	}
	msgType := hdr[0]
	length := int32(binary.BigEndian.Uint32(hdr[1:5]))
	return msgType, length, nil
}
