package pgwire

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
)

// PostgreSQL Frontend / Backend Message Types
const (
	MsgStartup       = 196608
	MsgSSLRequest    = 80877103
	MsgCancelRequest = 80877102

	// Frontend -> Backend
	TypePassword  = 'p'
	TypeQuery     = 'Q'
	TypeParse     = 'P'
	TypeBind      = 'B'
	TypeExecute   = 'E'
	TypeDescribe  = 'D'
	TypeSync      = 'S'
	TypeFlush     = 'H'
	TypeClose     = 'C'
	TypeTerminate = 'X'
	TypeCopyData  = 'd'
	TypeCopyDone  = 'c'
	TypeCopyFail  = 'f'

	// Backend -> Frontend
	TypeAuth            = 'R'
	TypeBackendKeyData  = 'K'
	TypeParameterStatus = 'S'
	TypeReadyForQuery   = 'Z'
	TypeRowDescription  = 'T'
	TypeDataRow         = 'D'
	TypeCommandComplete = 'C'
	TypeErrorResponse   = 'E'
	TypeNoticeResponse  = 'N'
	TypeEmptyQuery      = 'I'
	TypeNoData          = 'n'
	TypeParseComplete   = '1'
	TypeBindComplete    = '2'
	TypeCloseComplete   = '3'
	TypePortalSuspended = 's'
	TypeParamDesc       = 't'
	TypeCopyInResponse  = 'G'
)

// Transaction status indicators for ReadyForQuery ('Z')
const (
	TxStatusIdle  = 'I'
	TxStatusInTxn = 'T'
	TxStatusError = 'E'
)

// ReadStartupMessage reads the initial connection startup packet, SSLRequest, or CancelRequest.
// For CancelRequest, params["_pid"] and params["_secret"] carry the target backend ID and secret key.
func ReadStartupMessage(r io.Reader) (int32, map[string]string, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	msgLen := binary.BigEndian.Uint32(lenBuf[:])
	if msgLen < 8 || msgLen > 65536 {
		return 0, nil, fmt.Errorf("invalid startup message length: %d", msgLen)
	}

	payload := make([]byte, msgLen-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}

	protoVer := int32(binary.BigEndian.Uint32(payload[:4]))
	if protoVer == MsgSSLRequest {
		return protoVer, nil, nil
	}
	if protoVer == MsgCancelRequest {
		params := make(map[string]string, 2)
		if len(payload) >= 12 {
			params["_pid"] = fmt.Sprintf("%d", int32(binary.BigEndian.Uint32(payload[4:8])))
			params["_secret"] = fmt.Sprintf("%d", int32(binary.BigEndian.Uint32(payload[8:12])))
		}
		return protoVer, params, nil
	}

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
		if idx <= 0 {
			break
		}
		key := string(data[:idx])
		data = data[idx+1:]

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
		params[key] = string(data[:idxVal])
		data = data[idxVal+1:]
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
	if length < 4 {
		return 0, 0, fmt.Errorf("invalid message length %d for type %c", length, msgType)
	}
	return msgType, length, nil
}

// ReadMessageBuffered reads a full PG wire frame with zero intermediate payload copy when buffered.
func ReadMessageBuffered(r *bufio.Reader, msgBuf *[]byte) (byte, []byte, error) {
	hdr, err := r.Peek(5)
	if err != nil {
		return 0, nil, err
	}
	msgType := hdr[0]
	length := int32(binary.BigEndian.Uint32(hdr[1:5]))
	if length < 4 || length > 64*1024*1024 {
		return 0, nil, fmt.Errorf("invalid message length %d for type %c", length, msgType)
	}
	need := int(length - 4)
	total := 5 + need
	if total <= r.Size() && r.Buffered() >= total {
		frame, err := r.Peek(total)
		if err == nil {
			_, _ = r.Discard(total)
			return msgType, frame[5:total], nil
		}
	}
	_, _ = r.Discard(5)
	if cap(*msgBuf) < need {
		*msgBuf = make([]byte, need)
	} else {
		*msgBuf = (*msgBuf)[:need]
	}
	if _, err := io.ReadFull(r, *msgBuf); err != nil {
		return 0, nil, err
	}
	return msgType, *msgBuf, nil
}

// readCString reads a null-terminated string from buf at offset, advancing offset.
func readCString(buf []byte, off *int) (string, bool) {
	if *off >= len(buf) {
		return "", false
	}
	for i := *off; i < len(buf); i++ {
		if buf[i] == 0 {
			s := string(buf[*off:i])
			*off = i + 1
			return s, true
		}
	}
	return "", false
}
