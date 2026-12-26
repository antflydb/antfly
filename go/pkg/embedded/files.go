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
	"strings"
)

// BackupToFile streams a plaintext portable archive and replaces path atomically.
func (db *DB) BackupToFile(path string) error {
	return db.BackupToFileJSON(path, nil)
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
	if len(backup) == 0 || !validRestorePath(path, opts.Storage) {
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
	if strings.IndexByte(backupPath, 0) >= 0 || !strings.HasSuffix(backupPath, ".afb") || !validRestorePath(path, opts.Storage) {
		return InvalidArgument
	}
	return restoreBackupFile(path, backupPath, opts)
}

func validRestorePath(path string, storage Storage) bool {
	return path != "" && strings.IndexByte(path, 0) < 0 && (storage != StorageLite || strings.HasSuffix(path, ".aflite"))
}
