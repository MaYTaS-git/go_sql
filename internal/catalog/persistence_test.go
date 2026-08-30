package catalog

import (
	"io"
	"testing"
)

type mockKV struct {
	store map[string][]byte
}

func (m *mockKV) Get(key []byte) ([]byte, io.Closer, error) {
	val, ok := m.store[string(key)]
	if !ok {
		return nil, nil, nil
	}
	return val, nil, nil
}

func (m *mockKV) Set(key, value []byte) error {
	m.store[string(key)] = append([]byte(nil), value...)
	return nil
}

func TestCatalogPersistenceAndRecovery(t *testing.T) {
	cat := NewCatalog()
	tbl := &Table{
		Name: "users",
		Columns: []Column{
			{ID: 1, Name: "id", Type: TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "username", Type: TypeString},
			{ID: 3, Name: "email", Type: TypeString},
		},
		PrimaryKey: []uint32{1},
	}
	if err := cat.CreateTable("postgres", tbl); err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	kv := &mockKV{store: make(map[string][]byte)}
	if err := cat.SaveToStorage(kv); err != nil {
		t.Fatalf("SaveToStorage failed: %v", err)
	}

	// Create fresh catalog and restore
	restoredCat := NewCatalog()
	if err := restoredCat.LoadFromStorage(kv); err != nil {
		t.Fatalf("LoadFromStorage failed: %v", err)
	}

	fetchedTbl, err := restoredCat.GetTable("postgres", "users")
	if err != nil {
		t.Fatalf("GetTable after restore failed: %v", err)
	}
	if len(fetchedTbl.Columns) != 3 || fetchedTbl.Columns[1].Name != "username" {
		t.Fatalf("restored table columns mismatch: %+v", fetchedTbl)
	}

	col, idx, ok := fetchedTbl.GetColumn("Email")
	if !ok || idx != 2 || col.Name != "email" {
		t.Fatalf("GetColumn on restored table failed")
	}
}
