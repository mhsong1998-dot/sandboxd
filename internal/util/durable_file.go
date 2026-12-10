// Copyright (c) 2026 Ant Group Corporation.
// SPDX-License-Identifier: Apache-2.0

package util

import (
	"errors"
	"os"
	"path/filepath"
)

// SyncDirectory commits directory-entry changes using the backing filesystem's
// synchronization contract.
func SyncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// AtomicWriteFileDurable also synchronizes the rename's parent directory before
// reporting success. An error after rename does not imply the old file remains.
func AtomicWriteFileDurable(filename string, data []byte, perm os.FileMode) error {
	if err := AtomicWriteFile(filename, data, perm); err != nil {
		return err
	}
	return SyncDirectory(filepath.Dir(filename))
}
