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

//go:build microsoft_native_keyring

package sources

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
)

// Run alone in a fresh process to avoid the ordinary mock-keyring tests.
func TestMicrosoftNativeGraphKeyQualification(t *testing.T) {
	if os.Getenv("ANTFLY_TEST_NATIVE_MICROSOFT_KEYSTORE") != "1" || runtime.GOOS != "darwin" {
		t.Skip("explicit macOS native-keychain opt-in required")
	}
	source := Source{ID: uuid.NewString()}
	ref := microsoftGraphHash([]byte(source.ID))
	_, err := keyring.Get(microsoftGraphKeyService, ref)
	require.ErrorIs(t, err, keyring.ErrNotFound, "the random qualification reference must be absent")
	t.Cleanup(func() {
		err := keyring.Delete(microsoftGraphKeyService, ref)
		if err != nil && err != keyring.ErrNotFound {
			t.Error("synthetic graph key cleanup failed")
			return
		}
		_, err = keyring.Get(microsoftGraphKeyService, ref)
		if err != keyring.ErrNotFound {
			t.Error("synthetic graph key cleanup was not confirmed")
		}
	})
	key, err := OSMicrosoftGraphKey(t.Context(), source)
	require.NoError(t, err)
	require.Len(t, key, 32)
	repeated, err := OSMicrosoftGraphKey(t.Context(), source)
	require.NoError(t, err)
	require.Equal(t, key, repeated)
	raw, err := keyring.Get(microsoftGraphKeyService, ref)
	require.NoError(t, err)
	require.Len(t, raw, 43)
	scope, scan, _ := microsoftGraphCodecFixture(t)
	scope.SourceID = source.ID
	store := microsoftFileGraphStore{Directory: filepath.Join(t.TempDir(), "graphs")}
	generation, err := store.stage(t.Context(), scope, key, scan, "")
	require.NoError(t, err)
	require.NoError(t, store.promote(t.Context(), scope, key, generation, "", "synthetic-publication", func(context.Context, string, string) error { return nil }))
	loaded, accepted, found, err := store.load(t.Context(), scope, repeated, "synthetic-publication")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, generation, accepted)
	require.Equal(t, scan.deltaLink, loaded.deltaLink)
	t.Log("synthetic native graph key: 43-character keyring value; repeated key read and encrypted file-store round trip passed; cleanup is required before this test passes")
}
