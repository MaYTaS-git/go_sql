package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

func marshal2PCIntent(rows []PendingRow, idxs []PendingIndexOp) []byte {
	var b []byte
	b = binary.BigEndian.AppendUint32(b, uint32(len(rows)))
	b = binary.BigEndian.AppendUint32(b, uint32(len(idxs)))
	for _, r := range rows {
		b = binary.BigEndian.AppendUint32(b, r.TableID)
		var del byte
		if r.IsDelete {
			del = 1
		}
		b = append(b, del)
		b = binary.BigEndian.AppendUint32(b, uint32(len(r.PKBytes)))
		b = binary.BigEndian.AppendUint32(b, uint32(len(r.Payload)))
		b = append(b, r.PKBytes...)
		b = append(b, r.Payload...)
	}
	for _, idx := range idxs {
		b = binary.BigEndian.AppendUint32(b, idx.TableID)
		b = binary.BigEndian.AppendUint32(b, idx.IndexID)
		var del byte
		if idx.IsDelete {
			del = 1
		}
		b = append(b, del)
		b = binary.BigEndian.AppendUint32(b, uint32(len(idx.IndexedBytes)))
		b = binary.BigEndian.AppendUint32(b, uint32(len(idx.PKBytes)))
		b = append(b, idx.IndexedBytes...)
		b = append(b, idx.PKBytes...)
	}
	return b
}

func unmarshal2PCIntent(b []byte) ([]PendingRow, []PendingIndexOp, error) {
	if len(b) < 8 {
		return nil, nil, fmt.Errorf("corrupt 2PC intent")
	}
	nr := int(binary.BigEndian.Uint32(b[0:4]))
	ni := int(binary.BigEndian.Uint32(b[4:8]))
	pos := 8
	rows := make([]PendingRow, nr)
	for i := 0; i < nr; i++ {
		if pos+13 > len(b) {
			return nil, nil, fmt.Errorf("truncated 2PC row")
		}
		tid := binary.BigEndian.Uint32(b[pos : pos+4])
		isDel := b[pos+4] != 0
		pkL := int(binary.BigEndian.Uint32(b[pos+5 : pos+9]))
		plL := int(binary.BigEndian.Uint32(b[pos+9 : pos+13]))
		pos += 13
		if pos+pkL+plL > len(b) {
			return nil, nil, fmt.Errorf("truncated 2PC row data")
		}
		pk := bytes.Clone(b[pos : pos+pkL])
		pos += pkL
		var pl []byte
		if plL > 0 {
			pl = bytes.Clone(b[pos : pos+plL])
			pos += plL
		}
		rows[i] = PendingRow{TableID: tid, PKBytes: pk, Payload: pl, IsDelete: isDel}
	}
	idxs := make([]PendingIndexOp, ni)
	for i := 0; i < ni; i++ {
		if pos+17 > len(b) {
			return nil, nil, fmt.Errorf("truncated 2PC idx")
		}
		tid := binary.BigEndian.Uint32(b[pos : pos+4])
		iid := binary.BigEndian.Uint32(b[pos+4 : pos+8])
		isDel := b[pos+8] != 0
		ibL := int(binary.BigEndian.Uint32(b[pos+9 : pos+13]))
		pkL := int(binary.BigEndian.Uint32(b[pos+13 : pos+17]))
		pos += 17
		if pos+ibL+pkL > len(b) {
			return nil, nil, fmt.Errorf("truncated 2PC idx data")
		}
		ib := bytes.Clone(b[pos : pos+ibL])
		pos += ibL
		pk := bytes.Clone(b[pos : pos+pkL])
		pos += pkL
		idxs[i] = PendingIndexOp{TableID: tid, IndexID: iid, IndexedBytes: ib, PKBytes: pk, IsDelete: isDel}
	}
	return rows, idxs, nil
}
