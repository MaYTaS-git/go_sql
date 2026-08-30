package util

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestByteconv(t *testing.T) {
	str := "Hello, GoSQL Engine!"
	b := StringToBytes(str)
	if string(b) != str {
		t.Fatalf("expected %s, got %s", str, string(b))
	}
	s2 := BytesToString(b)
	if s2 != str {
		t.Fatalf("expected %s, got %s", str, s2)
	}

	clone := CloneBytes(b)
	if !bytes.Equal(clone, b) {
		t.Fatalf("clone does not match original")
	}

	if StringToBytes("") != nil {
		t.Fatalf("expected nil for empty string")
	}
	if BytesToString(nil) != "" {
		t.Fatalf("expected empty string for nil byte slice")
	}
}

func TestMempool(t *testing.T) {
	buf := GetBuffer()
	buf.WriteString("test buffer")
	if buf.String() != "test buffer" {
		t.Fatalf("expected test buffer, got %s", buf.String())
	}
	PutBuffer(buf)

	intSlice := Int64SlicePool.Get().(*[]int64)
	if len(*intSlice) != 1024 {
		t.Fatalf("expected int slice len 1024, got %d", len(*intSlice))
	}
	Int64SlicePool.Put(intSlice)
}

func TestFileUtil(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_util_test_*")
	if err != nil {
		t.Fatalf("failed to create tmp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	subDir := filepath.Join(tmpDir, "a", "b", "c")
	if err := EnsureDir(subDir); err != nil {
		t.Fatalf("EnsureDir failed: %v", err)
	}
	if !FileExists(subDir) {
		t.Fatalf("directory should exist")
	}

	targetFile := filepath.Join(subDir, "test.txt")
	content := []byte("gosql data file")
	if err := AtomicWriteFile(targetFile, content, 0644); err != nil {
		t.Fatalf("AtomicWriteFile failed: %v", err)
	}

	readBack, err := os.ReadFile(targetFile)
	if err != nil || string(readBack) != string(content) {
		t.Fatalf("read back content mismatch")
	}
}
