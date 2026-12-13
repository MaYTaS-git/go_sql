package catalog

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// Column represents a table column definition.
type Column struct {
	ID           uint32   `json:"id"`
	Slot         int      `json:"slot"`
	Name         string   `json:"name"`
	TableName    string   `json:"-"` // Optional runtime table/alias qualifier for JOIN resolution
	Type         DataType `json:"type"`
	IsPrimaryKey bool     `json:"is_primary_key"`
	IsUnique     bool     `json:"is_unique,omitempty"`
	IsSerial     bool     `json:"is_serial,omitempty"`
	Nullable     bool     `json:"nullable"`
	DefaultValue any      `json:"default_value,omitempty"`
}

// Index represents an index over one or more columns.
type Index struct {
	ID        uint32   `json:"id"`
	Name      string   `json:"name"`
	TableID   uint32   `json:"table_id"`
	ColumnIDs []uint32 `json:"column_ids"`
	Columns   []string `json:"columns"`
	IsUnique  bool     `json:"is_unique"`
	IsPrimary bool     `json:"is_primary"`
	Method    string   `json:"method,omitempty"`
}

// Table represents a database table schema.
type Table struct {
	ID           uint32         `json:"id"`
	Name         string         `json:"name"`
	Columns      []Column       `json:"columns"`
	ColMap       map[string]int `json:"-"`
	PrimaryKey   []uint32       `json:"primary_key"`
	ShardKey     []uint32       `json:"shard_key,omitempty"`
	Indexes      []Index        `json:"indexes"`
	NextColumnID uint32         `json:"next_column_id"`
	NextIndexID  uint32         `json:"next_index_id"`
	NumSlots     int            `json:"num_slots"`
	AutoIncr     int64          `json:"auto_incr"`
	SlotToOut    []int          `json:"-"`
	pkColIdx     int            `json:"-"`
	pkIdxReady   bool           `json:"-"`
	autoSeq      atomic.Int64   `json:"-"`
}

// EffectiveShardKey returns explicit SHARD BY column IDs when set, otherwise PrimaryKey.
func (t *Table) EffectiveShardKey() []uint32 {
	if t != nil && len(t.ShardKey) > 0 {
		return t.ShardKey
	}
	if t == nil {
		return nil
	}
	return t.PrimaryKey
}

// InitRuntime initializes non-serialized lookups and counters on a table.
func (t *Table) InitRuntime() {
	t.RebuildColMap()
	if t.NumSlots < len(t.Columns) {
		for i := range t.Columns {
			if t.Columns[i].Slot == 0 && i > 0 {
				t.Columns[i].Slot = i
			}
		}
		t.NumSlots = len(t.Columns)
	}
	t.rebuildSlotToOut()
	t.rebuildPKColIndex()
	t.autoSeq.Store(t.AutoIncr)
}

func (t *Table) rebuildPKColIndex() {
	idx := -1
	if len(t.PrimaryKey) == 1 {
		pkID := t.PrimaryKey[0]
		for i := range t.Columns {
			if t.Columns[i].ID == pkID {
				idx = i
				break
			}
		}
	}
	t.pkColIdx = idx
	t.pkIdxReady = true
}

func (t *Table) rebuildSlotToOut() {
	slots := t.SlotCount()
	m := make([]int, slots)
	for i := range m {
		m[i] = -1
	}
	for outIdx := range t.Columns {
		sl := t.GetSlot(outIdx)
		if sl >= 0 && sl < len(m) {
			m[sl] = outIdx
		}
	}
	t.SlotToOut = m
}

// GetSlotToOut returns the cached physical-slot to active-column-index mapping.
func (t *Table) GetSlotToOut() []int {
	if len(t.SlotToOut) == 0 && len(t.Columns) > 0 {
		t.rebuildSlotToOut()
	}
	return t.SlotToOut
}

// RebuildColMap rebuilds the internal column name lookup map.
func (t *Table) RebuildColMap() {
	t.ColMap = make(map[string]int, len(t.Columns))
	for i, col := range t.Columns {
		t.ColMap[strings.ToLower(col.Name)] = i
	}
	t.rebuildPKColIndex()
}

// GetColumn returns the column by name (case-insensitive) and its active slice index.
func (t *Table) GetColumn(name string) (*Column, int, bool) {
	if len(t.Columns) <= 12 {
		for i := range t.Columns {
			if strings.EqualFold(t.Columns[i].Name, name) {
				return &t.Columns[i], i, true
			}
		}
		return nil, -1, false
	}
	if t.ColMap == nil {
		t.RebuildColMap()
	}
	idx, ok := t.ColMap[toLowerASCIIFast(name)]
	if !ok || idx < 0 || idx >= len(t.Columns) {
		return nil, -1, false
	}
	return &t.Columns[idx], idx, true
}

// GetColumnByID returns the column matching colID and its active slice index.
func (t *Table) GetColumnByID(id uint32) (*Column, int, bool) {
	if t == nil {
		return nil, -1, false
	}
	for i := range t.Columns {
		if t.Columns[i].ID == id {
			return &t.Columns[i], i, true
		}
	}
	return nil, -1, false
}

// SlotCount returns the number of physical slots allocated in encoded row payloads.
func (t *Table) SlotCount() int {
	if t.NumSlots > 0 {
		return t.NumSlots
	}
	return len(t.Columns)
}

// GetSlot returns the stable physical storage slot for active column index i.
func (t *Table) GetSlot(i int) int {
	if t.NumSlots > 0 && i >= 0 && i < len(t.Columns) {
		return t.Columns[i].Slot
	}
	return i
}

// PKColIndex returns the active slice index of the single primary key column, or -1.
func (t *Table) PKColIndex() int {
	if t.pkIdxReady {
		return t.pkColIdx
	}
	if len(t.PrimaryKey) != 1 {
		return -1
	}
	pkID := t.PrimaryKey[0]
	for i := range t.Columns {
		if t.Columns[i].ID == pkID {
			return i
		}
	}
	return -1
}

// NextAutoID atomically increments and returns the next SERIAL sequence value.
func (t *Table) NextAutoID() int64 {
	return t.autoSeq.Add(1)
}

// EnsureAutoIDAtLeast advances the atomic sequence counter to at least v.
func (t *Table) EnsureAutoIDAtLeast(v int64) {
	for {
		cur := t.autoSeq.Load()
		if cur >= v {
			return
		}
		if t.autoSeq.CompareAndSwap(cur, v) {
			return
		}
	}
}

// AddColumn adds a new column to the table schema without disturbing existing column slots.
func (t *Table) AddColumn(col Column) error {
	if _, _, ok := t.GetColumn(col.Name); ok {
		return fmt.Errorf("column %q already exists in table %q", col.Name, t.Name)
	}
	if t.NumSlots == 0 {
		t.InitRuntime()
	}
	if col.ID == 0 {
		if t.NextColumnID == 0 {
			t.NextColumnID = uint32(len(t.Columns) + 1)
		}
		col.ID = t.NextColumnID
		t.NextColumnID++
	}
	col.Slot = t.NumSlots
	t.NumSlots++
	t.Columns = append(t.Columns, col)
	t.RebuildColMap()
	t.rebuildSlotToOut()
	return nil
}

// DropColumn removes an existing non-primary key column while keeping physical slots stable.
func (t *Table) DropColumn(name string) error {
	col, idx, ok := t.GetColumn(name)
	if !ok {
		return fmt.Errorf("column %q does not exist in table %q", name, t.Name)
	}
	if col.IsPrimaryKey {
		return fmt.Errorf("cannot drop primary key column %q", name)
	}
	if t.NumSlots == 0 {
		t.InitRuntime()
	}
	t.Columns = append(t.Columns[:idx], t.Columns[idx+1:]...)
	t.RebuildColMap()
	t.rebuildSlotToOut()
	return nil
}
