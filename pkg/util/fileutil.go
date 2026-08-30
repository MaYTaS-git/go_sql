package util

import (
	"fmt"
	"os"
	"path/filepath"
)

// EnsureDir ensures that the directory at the given path exists, creating it if necessary.
func EnsureDir(dirPath string) error {
	if dirPath == "" {
		return nil
	}

	clean := filepath.Clean(dirPath)
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}

	fi, err := os.Stat(clean)
	if err == nil {
		if fi.IsDir() {
			return nil
		}
		return fmt.Errorf("path %s exists and is not a directory", clean)
	}

	return os.MkdirAll(clean, 0755)
}

// FileExists returns true if a file or directory exists at path.
func FileExists(path string) bool {
	clean := filepath.Clean(path)
	if abs, err := filepath.Abs(clean); err == nil {
		clean = abs
	}
	_, err := os.Stat(clean)
	return err == nil || !os.IsNotExist(err)
}

// AtomicWriteFile writes data to a temporary file in the same directory and renames it.
func AtomicWriteFile(filename string, data []byte, perm os.FileMode) error {
	cleanFile := filepath.Clean(filename)
	if abs, err := filepath.Abs(cleanFile); err == nil {
		cleanFile = abs
	}

	dir := filepath.Dir(cleanFile)
	if err := EnsureDir(dir); err != nil {
		return err
	}

	tmpFile, err := os.CreateTemp(dir, "gosql-tmp-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temp file: %w", err)
	}
	tmpName := tmpFile.Name()
	defer func() {
		_ = os.Remove(tmpName)
	}()

	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("failed to write to temp file: %w", err)
	}

	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("failed to sync temp file: %w", err)
	}

	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("failed to close temp file: %w", err)
	}

	if err := os.Chmod(tmpName, perm); err != nil {
		return fmt.Errorf("failed to chmod temp file: %w", err)
	}

	if err := os.Rename(tmpName, cleanFile); err != nil {
		return fmt.Errorf("failed to rename temp file to %s: %w", cleanFile, err)
	}

	return nil
}
