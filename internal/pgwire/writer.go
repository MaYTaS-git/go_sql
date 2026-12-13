package pgwire

import (
	"encoding/binary"
	"io"
	"strconv"

	"gosql/internal/catalog"
)

// WriteAuthenticationOk writes AuthenticationOk (R, len 8, code 0).
func WriteAuthenticationOk(w io.Writer) error {
	var buf [9]byte
	buf[0] = TypeAuth
	binary.BigEndian.PutUint32(buf[1:5], 8)
	binary.BigEndian.PutUint32(buf[5:9], 0)
	_, err := w.Write(buf[:])
	return err
}

// WriteAuthenticationCleartextPassword writes AuthenticationCleartextPassword (R, len 8, code 3).
func WriteAuthenticationCleartextPassword(w io.Writer) error {
	var buf [9]byte
	buf[0] = TypeAuth
	binary.BigEndian.PutUint32(buf[1:5], 8)
	binary.BigEndian.PutUint32(buf[5:9], 3)
	_, err := w.Write(buf[:])
	return err
}

// WriteParameterStatus writes ParameterStatus ('S', name\0, value\0).
func WriteParameterStatus(w io.Writer, name, value string) error {
	payloadLen := 4 + len(name) + 1 + len(value) + 1
	var stack [256]byte
	buf := stack[:0]
	buf = append(buf, TypeParameterStatus, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(buf[1:5], uint32(payloadLen))
	buf = append(buf, name...)
	buf = append(buf, 0)
	buf = append(buf, value...)
	buf = append(buf, 0)
	_, err := w.Write(buf)
	return err
}

// WriteBackendKeyData writes BackendKeyData ('K', pid, secret).
func WriteBackendKeyData(w io.Writer, pid, secret int32) error {
	var buf [13]byte
	buf[0] = TypeBackendKeyData
	binary.BigEndian.PutUint32(buf[1:5], 12)
	binary.BigEndian.PutUint32(buf[5:9], uint32(pid))
	binary.BigEndian.PutUint32(buf[9:13], uint32(secret))
	_, err := w.Write(buf[:])
	return err
}

// WriteReadyForQuery writes ReadyForQuery ('Z', len 5, status).
func WriteReadyForQuery(w io.Writer, status byte) error {
	var buf [6]byte
	buf[0] = TypeReadyForQuery
	binary.BigEndian.PutUint32(buf[1:5], 5)
	buf[5] = status
	_, err := w.Write(buf[:])
	return err
}

// WriteParseComplete writes ParseComplete ('1').
func WriteParseComplete(w io.Writer) error { return writeFixed5(w, TypeParseComplete) }

// WriteBindComplete writes BindComplete ('2').
func WriteBindComplete(w io.Writer) error { return writeFixed5(w, TypeBindComplete) }

// WriteCloseComplete writes CloseComplete ('3').
func WriteCloseComplete(w io.Writer) error { return writeFixed5(w, TypeCloseComplete) }

// WriteNoData writes NoData ('n').
func WriteNoData(w io.Writer) error { return writeFixed5(w, TypeNoData) }

// WritePortalSuspended writes PortalSuspended ('s').
func WritePortalSuspended(w io.Writer) error { return writeFixed5(w, TypePortalSuspended) }

// WriteEmptyQueryResponse writes EmptyQueryResponse ('I').
func WriteEmptyQueryResponse(w io.Writer) error { return writeFixed5(w, TypeEmptyQuery) }

func writeFixed5(w io.Writer, msgType byte) error {
	var buf [5]byte
	buf[0] = msgType
	binary.BigEndian.PutUint32(buf[1:5], 4)
	_, err := w.Write(buf[:])
	return err
}

// WriteParameterDescription writes ParameterDescription ('t') with parameter OIDs.
func WriteParameterDescription(w io.Writer, oids []uint32) error {
	totalLen := 4 + 2 + len(oids)*4
	var stack [128]byte
	var buf []byte
	if 1+totalLen <= len(stack) {
		buf = stack[:1+totalLen]
	} else {
		buf = make([]byte, 1+totalLen)
	}
	buf[0] = TypeParamDesc
	binary.BigEndian.PutUint32(buf[1:5], uint32(totalLen))
	binary.BigEndian.PutUint16(buf[5:7], uint16(len(oids)))
	for i, oid := range oids {
		binary.BigEndian.PutUint32(buf[7+i*4:11+i*4], oid)
	}
	_, err := w.Write(buf)
	return err
}

// WriteRowDescription writes RowDescription ('T') with text format (0) for all columns.
func WriteRowDescription(w io.Writer, cols []catalog.Column) error {
	return WriteRowDescriptionFormats(w, cols, nil)
}

// appendRowDescriptionFormats appends RowDescription ('T') frame bytes to dst.
func appendRowDescriptionFormats(buf []byte, cols []catalog.Column, formats []int16) []byte {
	start := len(buf)
	buf = append(buf, TypeRowDescription, 0, 0, 0, 0)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(cols)))

	for i, col := range cols {
		buf = append(buf, col.Name...)
		buf = append(buf, 0)

		var fmtCode int16
		if len(formats) == 1 {
			fmtCode = formats[0]
		} else if i < len(formats) {
			fmtCode = formats[i]
		}

		var fieldBuf [18]byte
		binary.BigEndian.PutUint32(fieldBuf[0:4], 0)
		binary.BigEndian.PutUint16(fieldBuf[4:6], uint16(col.ID))
		binary.BigEndian.PutUint32(fieldBuf[6:10], uint32(col.Type.OID()))
		binary.BigEndian.PutUint16(fieldBuf[10:12], uint16(col.Type.TypeSize()))
		binary.BigEndian.PutUint32(fieldBuf[12:16], 0xFFFFFFFF)
		binary.BigEndian.PutUint16(fieldBuf[16:18], uint16(fmtCode))
		buf = append(buf, fieldBuf[:]...)
	}

	binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(len(buf)-start-1))
	return buf
}

// WriteRowDescriptionFormats writes RowDescription ('T') with optional per-column format codes.
func WriteRowDescriptionFormats(w io.Writer, cols []catalog.Column, formats []int16) error {
	var stack [512]byte
	buf := appendRowDescriptionFormats(stack[:0], cols, formats)
	_, err := w.Write(buf)
	return err
}

// Pre-baked CommandComplete frames for hot-path zero-alloc writes.
var (
	frameCmdSelect0 = buildCmdCompleteFrame("SELECT 0")
	frameCmdSelect1 = buildCmdCompleteFrame("SELECT 1")
	frameCmdInsert1 = buildCmdCompleteFrame("INSERT 0 1")
	frameCmdUpdate1 = buildCmdCompleteFrame("UPDATE 1")
	frameCmdDelete1 = buildCmdCompleteFrame("DELETE 1")
	frameCmdBegin   = buildCmdCompleteFrame("BEGIN")
	frameCmdCommit  = buildCmdCompleteFrame("COMMIT")
)

func buildCmdCompleteFrame(tag string) []byte {
	buf := make([]byte, 5+len(tag)+1)
	buf[0] = TypeCommandComplete
	binary.BigEndian.PutUint32(buf[1:5], uint32(4+len(tag)+1))
	copy(buf[5:], tag)
	return buf
}

// WriteCommandCompleteCount writes CommandComplete ('C', "<prefix> <count>\0") without string allocation.
func WriteCommandCompleteCount(w io.Writer, prefix string, count int) error {
	if count == 1 {
		switch prefix {
		case "SELECT":
			_, err := w.Write(frameCmdSelect1)
			return err
		case "INSERT 0":
			_, err := w.Write(frameCmdInsert1)
			return err
		case "UPDATE":
			_, err := w.Write(frameCmdUpdate1)
			return err
		case "DELETE":
			_, err := w.Write(frameCmdDelete1)
			return err
		}
	} else if count == 0 && prefix == "SELECT" {
		_, err := w.Write(frameCmdSelect0)
		return err
	}
	var stack [64]byte
	buf := stack[:0]
	buf = append(buf, TypeCommandComplete, 0, 0, 0, 0)
	buf = append(buf, prefix...)
	buf = append(buf, ' ')
	buf = strconv.AppendInt(buf, int64(count), 10)
	buf = append(buf, 0)
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	_, err := w.Write(buf)
	return err
}

// WriteCommandComplete writes CommandComplete ('C', tag\0).
func WriteCommandComplete(w io.Writer, tag string) error {
	switch tag {
	case "SELECT 1":
		_, err := w.Write(frameCmdSelect1)
		return err
	case "SELECT 0":
		_, err := w.Write(frameCmdSelect0)
		return err
	case "INSERT 0 1":
		_, err := w.Write(frameCmdInsert1)
		return err
	case "UPDATE 1":
		_, err := w.Write(frameCmdUpdate1)
		return err
	case "DELETE 1":
		_, err := w.Write(frameCmdDelete1)
		return err
	case "BEGIN":
		_, err := w.Write(frameCmdBegin)
		return err
	case "COMMIT":
		_, err := w.Write(frameCmdCommit)
		return err
	}
	payloadLen := 4 + len(tag) + 1
	var stack [64]byte
	buf := stack[:0]
	buf = append(buf, TypeCommandComplete, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(buf[1:5], uint32(payloadLen))
	buf = append(buf, tag...)
	buf = append(buf, 0)
	_, err := w.Write(buf)
	return err
}

// WriteErrorResponse writes basic ErrorResponse ('E') with SQLSTATE code.
func WriteErrorResponse(w io.Writer, severity, code, message string) error {
	return WriteDetailedErrorResponse(w, severity, code, message, "", "", 0)
}

// WriteDetailedErrorResponse writes rich ErrorResponse ('E') with Hint, Detail, and Position.
func WriteDetailedErrorResponse(w io.Writer, severity, code, message, detail, hint string, position int) error {
	var stack [512]byte
	buf := stack[:0]
	buf = append(buf, TypeErrorResponse, 0, 0, 0, 0)

	buf = append(buf, 'S')
	buf = append(buf, severity...)
	buf = append(buf, 0, 'C')
	buf = append(buf, code...)
	buf = append(buf, 0, 'M')
	buf = append(buf, message...)
	buf = append(buf, 0)
	if detail != "" {
		buf = append(buf, 'D')
		buf = append(buf, detail...)
		buf = append(buf, 0)
	}
	if hint != "" {
		buf = append(buf, 'H')
		buf = append(buf, hint...)
		buf = append(buf, 0)
	}
	if position > 0 {
		buf = append(buf, 'P')
		buf = strconv.AppendInt(buf, int64(position), 10)
		buf = append(buf, 0)
	}
	buf = append(buf, 0)

	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	_, err := w.Write(buf)
	return err
}
