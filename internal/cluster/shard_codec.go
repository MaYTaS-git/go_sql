package cluster

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"gosql/internal/catalog"
)

const (
	shardRPCMagic          = "GSN1"
	shardOpExecSQL   uint8 = 1
	shardOpPrepare2P uint8 = 2
	shardOpCommit2PC uint8 = 3
	shardOpAbort2PC  uint8 = 4
	shardOpSyncCat   uint8 = 5
	shardOpGetCat    uint8 = 6
)

const (
	valTagNil    byte = 0
	valTagInt64  byte = 1
	valTagFloat  byte = 2
	valTagBool   byte = 3
	valTagString byte = 4
	valTagBytes  byte = 5
	valTagVec    byte = 6
)

// ShardResult carries typed schema columns, rows, command tag, SQLSTATE, and HLC timestamp across shard RPCs.
type ShardResult struct {
	Cols     []catalog.Column
	Rows     [][]any
	Tag      string
	ErrStr   string
	SQLState string
	HLC      uint64
}

func writeRPCFrame(w io.Writer, op uint8, hlc uint64, payload []byte) error {
	var hdr [13]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(9+len(payload)))
	hdr[4] = op
	binary.BigEndian.PutUint64(hdr[5:13], hlc)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func readRPCFrame(r io.Reader) (op uint8, hlc uint64, payload []byte, err error) {
	var hdr [4]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[:]))
	if n < 9 || n > 64*1024*1024 {
		return 0, 0, nil, fmt.Errorf("invalid rpc frame size: %d", n)
	}
	buf := make([]byte, n)
	if _, err = io.ReadFull(r, buf); err != nil {
		return 0, 0, nil, err
	}
	return buf[0], binary.BigEndian.Uint64(buf[1:9]), buf[9:], nil
}

func appendLPString(dst []byte, s string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}

func appendLPBytes(dst, b []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(b)))
	return append(dst, b...)
}

func readLPString(b []byte, pos *int) (string, bool) {
	if *pos+4 > len(b) {
		return "", false
	}
	n := int(binary.BigEndian.Uint32(b[*pos : *pos+4]))
	*pos += 4
	if *pos+n > len(b) {
		return "", false
	}
	s := string(b[*pos : *pos+n])
	*pos += n
	return s, true
}

func readLPBytes(b []byte, pos *int) ([]byte, bool) {
	if *pos+4 > len(b) {
		return nil, false
	}
	n := int(binary.BigEndian.Uint32(b[*pos : *pos+4]))
	*pos += 4
	if *pos+n > len(b) {
		return nil, false
	}
	out := bytes.Clone(b[*pos : *pos+n])
	*pos += n
	return out, true
}

func encodeShardResult(res ShardResult) []byte {
	return encodeShardResultInto(make([]byte, 0, 128), res)
}

func encodeShardResultInto(b []byte, res ShardResult) []byte {
	b = appendLPString(b, res.ErrStr)
	b = appendLPString(b, res.SQLState)
	b = appendLPString(b, res.Tag)
	b = binary.BigEndian.AppendUint32(b, uint32(len(res.Cols)))
	for _, c := range res.Cols {
		b = binary.BigEndian.AppendUint32(b, c.ID)
		b = appendLPString(b, c.Name)
		b = append(b, byte(c.Type))
	}
	b = binary.BigEndian.AppendUint32(b, uint32(len(res.Rows)))
	for _, row := range res.Rows {
		b = binary.BigEndian.AppendUint32(b, uint32(len(row)))
		for _, v := range row {
			b = encodeTypedValue(b, v)
		}
	}
	return b
}

func decodeShardResult(b []byte, hlc uint64) (ShardResult, error) {
	pos := 0
	errStr, ok1 := readLPString(b, &pos)
	state, ok2 := readLPString(b, &pos)
	tag, ok3 := readLPString(b, &pos)
	if !ok1 || !ok2 || !ok3 || pos+4 > len(b) {
		return ShardResult{}, fmt.Errorf("corrupt shard result header")
	}
	nCols := int(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	cols := make([]catalog.Column, nCols)
	for i := 0; i < nCols; i++ {
		if pos+4 > len(b) {
			return ShardResult{}, fmt.Errorf("corrupt shard col")
		}
		id := binary.BigEndian.Uint32(b[pos : pos+4])
		pos += 4
		name, ok := readLPString(b, &pos)
		if !ok || pos >= len(b) {
			return ShardResult{}, fmt.Errorf("corrupt shard col name")
		}
		dt := catalog.DataType(b[pos])
		pos++
		cols[i] = catalog.Column{ID: id, Slot: i, Name: name, Type: dt}
	}
	if pos+4 > len(b) {
		return ShardResult{}, fmt.Errorf("corrupt shard row count")
	}
	nRows := int(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	rows := make([][]any, nRows)
	for r := 0; r < nRows; r++ {
		if pos+4 > len(b) {
			return ShardResult{}, fmt.Errorf("corrupt shard row len")
		}
		rLen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		pos += 4
		row := make([]any, rLen)
		for c := 0; c < rLen; c++ {
			v, ok := decodeTypedValue(b, &pos)
			if !ok {
				return ShardResult{}, fmt.Errorf("corrupt shard value")
			}
			row[c] = v
		}
		rows[r] = row
	}
	return ShardResult{Cols: cols, Rows: rows, Tag: tag, ErrStr: errStr, SQLState: state, HLC: hlc}, nil
}

func encodeTypedValue(dst []byte, v any) []byte {
	switch val := v.(type) {
	case nil:
		return append(dst, valTagNil)
	case int:
		dst = append(dst, valTagInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(int64(val)))
	case int64:
		dst = append(dst, valTagInt64)
		return binary.BigEndian.AppendUint64(dst, uint64(val))
	case float64:
		dst = append(dst, valTagFloat)
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(val))
	case bool:
		dst = append(dst, valTagBool)
		if val {
			return append(dst, 1)
		}
		return append(dst, 0)
	case string:
		dst = append(dst, valTagString)
		return appendLPString(dst, val)
	case []byte:
		dst = append(dst, valTagBytes)
		return appendLPBytes(dst, val)
	case []float64:
		dst = append(dst, valTagVec)
		dst = binary.BigEndian.AppendUint32(dst, uint32(len(val)))
		for _, f := range val {
			dst = binary.BigEndian.AppendUint64(dst, math.Float64bits(f))
		}
		return dst
	default:
		dst = append(dst, valTagString)
		return appendLPString(dst, fmt.Sprint(val))
	}
}

func decodeTypedValue(b []byte, pos *int) (any, bool) {
	if *pos >= len(b) {
		return nil, false
	}
	tag := b[*pos]
	*pos++
	switch tag {
	case valTagNil:
		return nil, true
	case valTagInt64:
		if *pos+8 > len(b) {
			return nil, false
		}
		u := binary.BigEndian.Uint64(b[*pos : *pos+8])
		*pos += 8
		return int64(u), true
	case valTagFloat:
		if *pos+8 > len(b) {
			return nil, false
		}
		u := binary.BigEndian.Uint64(b[*pos : *pos+8])
		*pos += 8
		return math.Float64frombits(u), true
	case valTagBool:
		if *pos >= len(b) {
			return nil, false
		}
		v := b[*pos] != 0
		*pos++
		return v, true
	case valTagString:
		return readLPString(b, pos)
	case valTagBytes:
		return readLPBytes(b, pos)
	case valTagVec:
		if *pos+4 > len(b) {
			return nil, false
		}
		n := int(binary.BigEndian.Uint32(b[*pos : *pos+4]))
		*pos += 4
		if *pos+n*8 > len(b) {
			return nil, false
		}
		vec := make([]float64, n)
		for i := 0; i < n; i++ {
			vec[i] = math.Float64frombits(binary.BigEndian.Uint64(b[*pos : *pos+8]))
			*pos += 8
		}
		return vec, true
	default:
		return nil, false
	}
}
