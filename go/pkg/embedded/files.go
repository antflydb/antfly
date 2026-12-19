// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build cgo

package embedded

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// BackupToFile writes a portable Antfly backup archive (.afb) of this
// database.
func (db *DB) BackupToFile(path string) error {
	if !strings.HasSuffix(path, ".afb") {
		return InvalidArgument
	}
	return db.withBackup(nil, false, func(data []byte) error {
		return writeFileAtomically(path, data, 0o600)
	})
}

// CopyStableSnapshotFile opens srcPath read-only, copies a stable physical
// .aflite snapshot to destPath, and returns the typed snapshot report.
func CopyStableSnapshotFile(srcPath, destPath string, replace bool) (*StableSnapshotReport, error) {
	if !strings.HasSuffix(srcPath, ".aflite") || !strings.HasSuffix(destPath, ".aflite") {
		return nil, InvalidArgument
	}
	body, err := CopyStableSnapshotFileJSON(srcPath, destPath, replace)
	if err != nil {
		return nil, err
	}
	var report StableSnapshotReport
	if err := json.Unmarshal(body, &report); err != nil {
		return nil, err
	}
	return &report, nil
}

// Restore creates a database at path from a portable Antfly backup archive,
// of the storage kind opts.Storage selects. A backup of either kind restores
// into either kind. OutcomeUnknown means the destination was published but
// crash durability could not be confirmed; inspect it and do not retry
// automatically.
func Restore(path string, backup []byte, opts RestoreOptions) error {
	if len(backup) == 0 || (opts.Storage == StorageLite && !strings.HasSuffix(path, ".aflite")) {
		return InvalidArgument
	}
	return restoreBackupBytes(path, backup, opts)
}

// RestoreFile is Restore reading the archive from backupPath. For .aflite
// destinations it streams with bounded memory use. Busy means the source
// changed during streaming or the source/destination is concurrently locked;
// retry after the files are stable and no writer is active. Unsupported
// means the source filesystem lacks required advisory locking; copy the
// archive to a supported local filesystem.
func RestoreFile(path, backupPath string, opts RestoreOptions) error {
	if !strings.HasSuffix(backupPath, ".afb") || (opts.Storage == StorageLite && !strings.HasSuffix(path, ".aflite")) {
		return InvalidArgument
	}
	return restoreBackupFile(path, backupPath, opts)
}

func writeFileAtomically(path string, data []byte, perm fs.FileMode) error {
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	file, err := os.CreateTemp(dir, "."+base+".*.tmp")
	if err != nil {
		return err
	}
	tmpPath := file.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Chmod(perm); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanupTmp = false
	return nil
}
