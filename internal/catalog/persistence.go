package catalog

import (
	"encoding/json"
	"fmt"
	"io"
)

// CatalogMetaKey is the storage key where table schemas and database catalog state are stored.
var CatalogMetaKey = []byte("/meta/catalog/v1")

// StorageKV is an adapter interface for Pebble/Storage Engine.
type StorageKV interface {
	Get(key []byte) ([]byte, io.Closer, error)
	Set(key, value []byte) error
}

// Serialize serializes the catalog databases and tables to JSON.
func (c *Catalog) Serialize() ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, db := range c.Databases {
		for _, tbl := range db.Tables {
			tbl.AutoIncr = tbl.autoSeq.Load()
		}
	}
	return json.Marshal(c)
}

// RestoreFromBytes restores databases and tables from serialized bytes.
func (c *Catalog) RestoreFromBytes(data []byte) error {
	if len(data) == 0 {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	var loaded Catalog
	if err := json.Unmarshal(data, &loaded); err != nil {
		return fmt.Errorf("failed to deserialize catalog: %w", err)
	}

	if loaded.Databases != nil {
		c.Databases = loaded.Databases
		maxID := loaded.NextGlobalTableID
		if maxID < 1000 {
			maxID = 1000
		}
		// Rebuild column index lookup maps and ensure global tableID ceiling is monotonic.
		for _, db := range c.Databases {
			if db.NextTableID > maxID {
				maxID = db.NextTableID
			}
			hasHNSW := false
			for _, tbl := range db.Tables {
				tbl.InitRuntime()
				if tbl.ID >= maxID {
					maxID = tbl.ID + 1
				}
				if !hasHNSW {
					for _, idx := range tbl.Indexes {
						if idx.Method == "hnsw" {
							hasHNSW = true
							break
						}
					}
				}
			}
			if hasHNSW {
				c.mayHaveHNSW.Store(true)
			}
		}
		c.NextGlobalTableID = maxID
		c.epoch.Add(1)
	}
	return nil
}

// SaveToStorage persists catalog schema state into storage engine.
func (c *Catalog) SaveToStorage(kv StorageKV) error {
	data, err := c.Serialize()
	if err != nil {
		return err
	}
	return kv.Set(CatalogMetaKey, data)
}

// LoadFromStorage restores catalog schema state from storage engine.
func (c *Catalog) LoadFromStorage(kv StorageKV) error {
	val, closer, err := kv.Get(CatalogMetaKey)
	if err != nil {
		return err
	}
	if closer != nil {
		defer closer.Close()
	}
	if len(val) == 0 {
		return nil // First startup, clean state
	}
	return c.RestoreFromBytes(val)
}
