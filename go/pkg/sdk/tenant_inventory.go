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

package sdk

import (
	"context"
	"crypto/cipher"
	"io"
	"strings"
	"unicode/utf8"
)

// TenantBackupPin identifies a retained ciphertext and the immutable key
// version that must open it. Use trusted inventory, never archive metadata.
// Reference and version must be non-secret identifiers.
type TenantBackupPin struct {
	SHA256       string `json:"sha256"`
	KeyReference string `json:"key_reference"`
	KeyVersion   string `json:"key_version"`
}

// TenantBackupKeyResolver returns a dedicated 32-byte key for the exact
// version requested. Never substitute the current version. The caller owns
// and clears any provider-side buffers.
type TenantBackupKeyResolver func(ctx context.Context, reference, version string) ([32]byte, error)

// TenantBackupInventory describes authenticated inputs, not proof of a
// successful restore. End equals BaseCursor for a standalone snapshot.
type TenantBackupInventory struct {
	Version    int              `json:"version"`
	Tenant     string           `json:"tenant_id"`
	Source     string           `json:"source_table"`
	Cipher     string           `json:"cipher"`
	Base       TenantBackupPin  `json:"base"`
	BaseRows   int              `json:"base_rows"`
	BaseCursor TenantLogCursor  `json:"base_cursor"`
	Segment    *TenantBackupPin `json:"segment,omitempty"`
	End        TenantLogCursor  `json:"end"`
}

func (p TenantBackupPin) valid() bool {
	// Reject identifiers that would change when serialized or trimmed.
	for _, id := range []string{p.KeyReference, p.KeyVersion} {
		if id == "" || !utf8.ValidString(id) || strings.TrimSpace(id) != id || strings.ContainsRune(id, 0) {
			return false
		}
	}
	return validPublicationDigest(p.SHA256)
}

func (p TenantBackupPin) open(ctx context.Context, resolve TenantBackupKeyResolver) (cipher.AEAD, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key, err := resolve(ctx, p.KeyReference, p.KeyVersion)
	defer clear(key[:])
	if err != nil {
		return nil, err
	}
	return tenantBackupCipher(key[:])
}

// VerifyTenantBackupInventory checks a snapshot and optional increment in
// one offline pass without writing scratch or restoring rows. Supply both
// segment and segmentPin or neither. Each distinct key version is resolved
// once. Provider identity depends on the trusted resolver and inventory.
func VerifyTenantBackupInventory(ctx context.Context, tenant, source string, base io.Reader, basePin TenantBackupPin, segment io.Reader, segmentPin *TenantBackupPin, resolve TenantBackupKeyResolver) (*TenantBackupInventory, error) {
	if base == nil || resolve == nil || !tenantIdentifier.MatchString(source) || !basePin.valid() || (segment == nil) != (segmentPin == nil) {
		return nil, errTenantBackup
	}
	if _, err := NewTenantPartition(tenant); err != nil {
		return nil, err
	}
	if segmentPin != nil {
		pin := *segmentPin
		if !pin.valid() {
			return nil, errTenantBackup
		}
		segmentPin = &pin
	}
	aead, err := basePin.open(ctx, resolve)
	if err != nil {
		return nil, err
	}
	var info *tenantStreamInfo
	var end TenantLogCursor
	if segmentPin == nil {
		info, err = readTenantSnapshot(ctx, base, aead, tenant, source, nil, nil)
		if err != nil {
			return nil, err
		}
		if info.archive != basePin.SHA256 {
			return nil, errTenantBackup
		}
		end = info.cursor
	} else {
		second := aead
		if segmentPin.KeyReference != basePin.KeyReference || segmentPin.KeyVersion != basePin.KeyVersion {
			second, err = segmentPin.open(ctx, resolve)
			if err != nil {
				return nil, err
			}
		}
		pins := TenantSegmentPins{BaseSHA256: basePin.SHA256, SegmentSHA256: segmentPin.SHA256}
		info, end, err = verifyTenantIncrement(ctx, base, segment, aead, second, tenant, source, &pins, func(*TenantLogEntry) error { return nil })
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &TenantBackupInventory{
		Version: 1, Tenant: tenant, Source: source, Cipher: "aes256-gcm",
		Base: basePin, BaseRows: info.rows, BaseCursor: info.cursor, Segment: segmentPin, End: end,
	}, nil
}
