package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"strconv"

	"gosql/internal/catalog"
	"gosql/pkg/util"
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
	buf := util.GetBuffer()
	defer util.PutBuffer(buf)

	buf.WriteByte(TypeParameterStatus)
	var lenB [4]byte
	binary.BigEndian.PutUint32(lenB[:], uint32(payloadLen))
	buf.Write(lenB[:])
	buf.WriteString(name)
	buf.WriteByte(0)
	buf.WriteString(value)
	buf.WriteByte(0)

	_, err := w.Write(buf.Bytes())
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

// WriteRowDescription writes RowDescription ('T') with column metadata.
func WriteRowDescription(w io.Writer, cols []catalog.Column) error {
	buf := util.GetBuffer()
	defer util.PutBuffer(buf)

	buf.WriteByte(TypeRowDescription)
	var lenPlaceholder [4]byte
	buf.Write(lenPlaceholder[:])

	var numCols [2]byte
	binary.BigEndian.PutUint16(numCols[:], uint16(len(cols)))
	buf.Write(numCols[:])

	for _, col := range cols {
		buf.WriteString(col.Name)
		buf.WriteByte(0)

		var fieldBuf [18]byte
		binary.BigEndian.PutUint32(fieldBuf[0:4], 0) // table OID
		binary.BigEndian.PutUint16(fieldBuf[4:6], uint16(col.ID))
		binary.BigEndian.PutUint32(fieldBuf[6:10], uint32(col.Type.OID()))
		binary.BigEndian.PutUint16(fieldBuf[10:12], uint16(col.Type.TypeSize()))
		binary.BigEndian.PutUint32(fieldBuf[12:16], 0xFFFFFFFF) // type modifier
		binary.BigEndian.PutUint16(fieldBuf[16:18], 0)          // format code (text=0)
		buf.Write(fieldBuf[:])
	}

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[1:5], uint32(len(data)-1))
	_, err := w.Write(data)
	return err
}

// WriteDataRow writes a single DataRow ('D') frame with zero-allocation serialization.
func WriteDataRow(w io.Writer, vals []any) error {
	buf := util.GetBuffer()
	defer util.PutBuffer(buf)

	buf.WriteByte(TypeDataRow)
	var lenPlaceholder [4]byte
	buf.Write(lenPlaceholder[:])

	var numCols [2]byte
	binary.BigEndian.PutUint16(numCols[:], uint16(len(vals)))
	buf.Write(numCols[:])

	var tmpBuf [64]byte

	for _, v := range vals {
		if v == nil {
			var nullLen [4]byte
			binary.BigEndian.PutUint32(nullLen[:], 0xFFFFFFFF) // -1 for NULL
			buf.Write(nullLen[:])
			continue
		}

		var valBytes []byte
		switch val := v.(type) {
		case string:
			valBytes = util.StringToBytes(val)
		case []byte:
			valBytes = val
		case int64:
			valBytes = strconv.AppendInt(tmpBuf[:0], val, 10)
		case int:
			valBytes = strconv.AppendInt(tmpBuf[:0], int64(val), 10)
		case int32:
			valBytes = strconv.AppendInt(tmpBuf[:0], int64(val), 10)
		case float64:
			valBytes = strconv.AppendFloat(tmpBuf[:0], val, 'f', -1, 64)
		case bool:
			if val {
				valBytes = []byte{'t'}
			} else {
				valBytes = []byte{'f'}
			}
		default:
			valBytes = util.StringToBytes(fmt.Sprintf("%v", v))
		}

		var lenB [4]byte
		binary.BigEndian.PutUint32(lenB[:], uint32(len(valBytes)))
		buf.Write(lenB[:])
		buf.Write(valBytes)
	}

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[1:5], uint32(len(data)-1))
	_, err := w.Write(data)
	return err
}

// WriteCommandComplete writes CommandComplete ('C', tag\0).
func WriteCommandComplete(w io.Writer, tag string) error {
	payloadLen := 4 + len(tag) + 1
	buf := util.GetBuffer()
	defer util.PutBuffer(buf)

	buf.WriteByte(TypeCommandComplete)
	var lenB [4]byte
	binary.BigEndian.PutUint32(lenB[:], uint32(payloadLen))
	buf.Write(lenB[:])
	buf.WriteString(tag)
	buf.WriteByte(0)

	_, err := w.Write(buf.Bytes())
	return err
}

// WriteErrorResponse writes basic ErrorResponse ('E') with SQLSTATE code.
func WriteErrorResponse(w io.Writer, severity, code, message string) error {
	return WriteDetailedErrorResponse(w, severity, code, message, "", "", 0)
}

// WriteDetailedErrorResponse writes rich ErrorResponse ('E') with Hint, Detail, and Position.
func WriteDetailedErrorResponse(w io.Writer, severity, code, message, detail, hint string, position int) error {
	buf := util.GetBuffer()
	defer util.PutBuffer(buf)

	buf.WriteByte(TypeErrorResponse)
	var lenPlaceholder [4]byte
	buf.Write(lenPlaceholder[:])

	// 'S' - Severity
	buf.WriteByte('S')
	buf.WriteString(severity)
	buf.WriteByte(0)

	// 'C' - SQLSTATE Code
	buf.WriteByte('C')
	buf.WriteString(code)
	buf.WriteByte(0)

	// 'M' - Message
	buf.WriteByte('M')
	buf.WriteString(message)
	buf.WriteByte(0)

	// 'D' - Detail (if present)
	if detail != "" {
		buf.WriteByte('D')
		buf.WriteString(detail)
		buf.WriteByte(0)
	}

	// 'H' - Hint / "Did you mean?"
	if hint != "" {
		buf.WriteByte('H')
		buf.WriteString(hint)
		buf.WriteByte(0)
	}

	// 'P' - Statement Position (if > 0)
	if position > 0 {
		buf.WriteByte('P')
		buf.WriteString(strconv.Itoa(position))
		buf.WriteByte(0)
	}

	// Terminator
	buf.WriteByte(0)

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[1:5], uint32(len(data)-1))
	_, err := w.Write(data)
	return err
}

// WriteEmptyQueryResponse writes EmptyQueryResponse ('I').
func WriteEmptyQueryResponse(w io.Writer) error {
	var buf [5]byte
	buf[0] = TypeEmptyQuery
	binary.BigEndian.PutUint32(buf[1:5], 4)
	_, err := w.Write(buf[:])
	return err
}
