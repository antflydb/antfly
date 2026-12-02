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

package sources

import (
	"context"
	"encoding/base64"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
)

func TestMicrosoftKeystoreLargeEncryptedRecordsAndDeletion(t *testing.T) {
	keyring.MockInit()
	store := OSMicrosoftCredentialStore{directory: t.TempDir(), lockDirectory: t.TempDir()}
	credential := standaloneMicrosoftCredential()
	credential.ExpiresAt = time.Now().Add(time.Hour).UTC()
	credential.AccessToken = strings.Repeat("large-synthetic-access-", 1024)
	credential.RefreshToken = strings.Repeat("large-synthetic-refresh-", 2048)
	ok, err := store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, -1, credential)
	require.NoError(t, err)
	require.True(t, ok)
	loaded, err := store.Load(t.Context(), microsoftTestCredentialRef)
	require.NoError(t, err)
	require.Equal(t, credential, loaded)
	key, err := keyring.Get(microsoftKeyringService, microsoftTestCredentialRef)
	require.NoError(t, err)
	require.Len(t, key, 43)
	require.NotContains(t, key, "synthetic")
	path, err := store.recordPath(microsoftTestCredentialRef)
	require.NoError(t, err)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "synthetic-access")
	require.NotContains(t, string(raw), "synthetic-refresh")
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	credential.Generation++
	ok, err = store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, 0, credential)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, store.Delete(t.Context(), microsoftTestCredentialRef))
	_, err = store.Load(t.Context(), microsoftTestCredentialRef)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = keyring.Get(microsoftKeyringService, microsoftTestCredentialRef)
	require.ErrorIs(t, err, keyring.ErrNotFound)
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	credential.Generation++
	ok, err = store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, 1, credential)
	require.NoError(t, err)
	require.False(t, ok, "late refresh must not recreate a deleted credential")
}

func TestMicrosoftEncryptedCredentialRejectsTamperSwapAndOrphans(t *testing.T) {
	for _, scenario := range []string{"tamper", "swap", "orphan-key", "orphan-record"} {
		t.Run(scenario, func(t *testing.T) {
			keyring.MockInit()
			store := OSMicrosoftCredentialStore{directory: t.TempDir(), lockDirectory: t.TempDir()}
			credential := standaloneMicrosoftCredential()
			path, err := store.recordPath(microsoftTestCredentialRef)
			require.NoError(t, err)
			if scenario == "orphan-key" {
				require.NoError(t, keyring.Set(microsoftKeyringService, microsoftTestCredentialRef, base64.RawStdEncoding.EncodeToString(make([]byte, 32))))
				ok, err := store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, -1, credential)
				require.ErrorContains(t, err, "creation incomplete")
				require.False(t, ok)
				return
			}
			if scenario == "orphan-record" {
				require.NoError(t, writeJSON(path, microsoftCredentialBox{Version: 1}, 512<<10))
				ok, err := store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, -1, credential)
				require.ErrorContains(t, err, "record already exists")
				require.False(t, ok)
				return
			}
			ok, err := store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, -1, credential)
			require.NoError(t, err)
			require.True(t, ok)
			var box microsoftCredentialBox
			require.NoError(t, loadJSON(path, &box, 512<<10))
			if scenario == "tamper" {
				box.Ciphertext[0] ^= 0xff
				require.NoError(t, writeJSON(path, box, 512<<10))
			} else {
				other := "55555555-5555-4555-8555-555555555555"
				key, err := keyring.Get(microsoftKeyringService, microsoftTestCredentialRef)
				require.NoError(t, err)
				require.NoError(t, keyring.Set(microsoftKeyringService, other, key))
				otherPath, err := store.recordPath(other)
				require.NoError(t, err)
				require.NoError(t, writeJSON(otherPath, box, 512<<10))
				_, err = store.Load(t.Context(), other)
				require.ErrorContains(t, err, "authentication failed")
				return
			}
			_, err = store.Load(t.Context(), microsoftTestCredentialRef)
			require.ErrorContains(t, err, "authentication failed")
			credential.Generation++
			ok, err = store.CompareAndSwap(context.Background(), microsoftTestCredentialRef, 0, credential)
			require.Error(t, err)
			require.False(t, ok)
		})
	}
}
