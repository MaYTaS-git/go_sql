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
			if cur := tbl.autoSeq.Load(); cur > tbl.AutoIncr {
				tbl.AutoIncr = cur
			}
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
		// Rebuild column index lookup maps for fast access
		for _, db := range c.Databases {
			for _, tbl := range db.Tables {
				tbl.InitRuntime()
			}
		}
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
