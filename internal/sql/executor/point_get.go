package executor

import (
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// PointGetExecutor performs an O(1) point lookup directly by primary key.
type PointGetExecutor struct {
	table     *catalog.Table
	txn       *storage.Txn
	pkBytes   []byte
	schema    []catalog.Column
	slotToOut []int
	chunk     *BatchChunk
	done      bool
}

// NewPointGetExecutor creates a new point lookup executor.
func NewPointGetExecutor(table *catalog.Table, txn *storage.Txn, pkBytes []byte) *PointGetExecutor {
	slots := table.SlotCount()
	slotToOut := make([]int, slots)
	for i := range slotToOut {
		slotToOut[i] = -1
	}
	for outIdx := range table.Columns {
		sl := table.GetSlot(outIdx)
		if sl >= 0 && sl < len(slotToOut) {
			slotToOut[sl] = outIdx
		}
	}
	return &PointGetExecutor{
		table:     table,
		txn:       txn,
		pkBytes:   pkBytes,
		schema:    table.Columns,
		slotToOut: slotToOut,
	}
}

func (p *PointGetExecutor) Init() error {
	p.done = false
	return nil
}

func (p *PointGetExecutor) Schema() []catalog.Column {
	return p.schema
}

func (p *PointGetExecutor) Next() (*BatchChunk, error) {
	if p.done {
		return nil, nil
	}
	p.done = true

	raw, found, err := p.txn.GetRawRow(p.table.ID, p.pkBytes)
	if err != nil || !found {
		return nil, err
	}

	if p.chunk == nil {
		p.chunk = AllocChunk(p.schema)
	} else {
		p.chunk.Reset()
	}

	decodePayloadDirect(raw, p.slotToOut, p.chunk)
	return p.chunk, nil
}

func (p *PointGetExecutor) Close() error {
	if p.chunk != nil {
		FreeChunk(p.chunk)
		p.chunk = nil
	}
	return nil
}
