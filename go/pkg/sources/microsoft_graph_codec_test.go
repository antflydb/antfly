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
	"bytes"
	"crypto/rand"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func microsoftGraphCodecFixture(t *testing.T) (microsoftGraphScope, microsoftInventoryScan, []byte) {
	t.Helper()
	scope := microsoftGraphScope{SourceID: "source", Acquisition: "acquisition", Connection: "connection", TenantID: "tenant", ObjectID: "object", GraphBase: "https://graph.microsoft.com/v1.0", DriveID: "drive", RootID: "root"}
	var item microsoftDriveItem
	require.NoError(t, json.Unmarshal([]byte(`{"id":"file","name":"PRIVATE_FILENAME","webUrl":"https://private.invalid/PRIVATE_URL","eTag":"PRIVATE_ETAG","file":{"mimeType":"PRIVATE_MIME","hashes":{"quickXorHash":"PRIVATE_HASH"}},"parentReference":{"id":"root","driveId":"drive"}}`), &item))
	scan := microsoftInventoryScan{Items: map[string]microsoftDriveItem{"root": {ID: "root", Root: &struct{}{}, Folder: &struct{}{}}, "file": item}, Complete: true, graphBase: scope.GraphBase, driveID: scope.DriveID, deltaLink: scope.GraphBase + "/drives/drive/root/delta?token=PRIVATE_CURSOR"}
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	return scope, scan, key
}
func TestMicrosoftGraphCodecEncryptsOnlyBoundedTopology(t *testing.T) {
	scope, scan, key := microsoftGraphCodecFixture(t)
	sealed, err := sealMicrosoftGraph(scope, scan, key)
	require.NoError(t, err)
	require.False(t, bytes.Contains(sealed, []byte("PRIVATE_")))
	second, err := sealMicrosoftGraph(scope, scan, key)
	require.NoError(t, err)
	require.NotEqual(t, sealed, second, "fresh nonces prevent ciphertext reuse")
	loaded, err := openMicrosoftGraph(scope, sealed, key)
	require.NoError(t, err)
	require.True(t, loaded.Complete)
	require.Equal(t, scan.deltaLink, loaded.deltaLink)
	require.Len(t, loaded.Items, 2)
	file := loaded.Items["file"]
	require.Equal(t, "root", file.Parent.ID)
	require.NotNil(t, file.File)
	require.Empty(t, file.Name)
	require.Empty(t, file.WebURL)
	require.Empty(t, file.ETag)
	require.Empty(t, file.File.MIME)
	require.Empty(t, file.File.Hashes.QuickXorHash)
	_, err = loaded.microsoftPath("root", file)
	require.Error(t, err, "topology cannot replace fresh content metadata")
	aead, err := microsoftGraphCipher(key)
	require.NoError(t, err)
	aad, err := microsoftGraphAAD(scope)
	require.NoError(t, err)
	offset := 1 + aead.NonceSize()
	raw, err := aead.Open(nil, sealed[1:offset], sealed[offset:], aad)
	require.NoError(t, err)
	for _, secret := range []string{"PRIVATE_FILENAME", "PRIVATE_URL", "PRIVATE_ETAG", "PRIVATE_MIME", "PRIVATE_HASH"} {
		require.NotContains(t, string(raw), secret)
	}
	require.Contains(t, string(raw), "PRIVATE_CURSOR")
}
func TestMicrosoftGraphCodecRejectsCrossScopeAndCorruption(t *testing.T) {
	scope, scan, key := microsoftGraphCodecFixture(t)
	sealed, err := sealMicrosoftGraph(scope, scan, key)
	require.NoError(t, err)
	for _, field := range []string{"source", "acquisition", "connection", "tenant", "object", "base", "drive", "root"} {
		t.Run(field, func(t *testing.T) {
			changed := scope
			switch field {
			case "source":
				changed.SourceID = "other"
			case "acquisition":
				changed.Acquisition = "other"
			case "connection":
				changed.Connection = "other"
			case "tenant":
				changed.TenantID = "other"
			case "object":
				changed.ObjectID = "other"
			case "base":
				changed.GraphBase = "https://other.invalid/v1.0"
			case "drive":
				changed.DriveID = "other"
			case "root":
				changed.RootID = "other"
			}
			_, err := openMicrosoftGraph(changed, sealed, key)
			require.ErrorIs(t, err, errMicrosoftGraphState)
			require.NotContains(t, err.Error(), "PRIVATE_")
		})
	}
	corrupted := append([]byte(nil), sealed...)
	corrupted[len(corrupted)-1] ^= 1
	for _, input := range [][]byte{nil, sealed[:8], corrupted, append([]byte{2}, sealed[1:]...)} {
		_, err := openMicrosoftGraph(scope, input, key)
		require.ErrorIs(t, err, errMicrosoftGraphState)
	}
	wrongKey := append([]byte(nil), key...)
	wrongKey[0] ^= 1
	_, err = openMicrosoftGraph(scope, sealed, wrongKey)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	_, err = openMicrosoftGraph(scope, sealed, key[:16])
	require.ErrorIs(t, err, errMicrosoftGraphState)
	oversized := make([]byte, microsoftGraphMaxBytes+100)
	_, err = openMicrosoftGraph(scope, oversized, key)
	require.ErrorIs(t, err, errMicrosoftGraphState)
}
func TestMicrosoftGraphCodecRejectsInvalidCandidateAndDecodedState(t *testing.T) {
	scope, scan, key := microsoftGraphCodecFixture(t)
	for _, mutate := range []func(*microsoftInventoryScan){
		func(s *microsoftInventoryScan) { s.Complete = false },
		func(s *microsoftInventoryScan) { s.driveID = "other" },
		func(s *microsoftInventoryScan) { s.deltaLink = "https://foreign.invalid/PRIVATE_CURSOR" },
		func(s *microsoftInventoryScan) { s.Items = map[string]microsoftDriveItem{} },
	} {
		candidate := scan
		mutate(&candidate)
		_, err := sealMicrosoftGraph(scope, candidate, key)
		require.ErrorIs(t, err, errMicrosoftGraphState)
	}
	aead, err := microsoftGraphCipher(key)
	require.NoError(t, err)
	aad, err := microsoftGraphAAD(scope)
	require.NoError(t, err)
	for _, raw := range []string{
		`{"version":2,"delta":"https://graph.microsoft.com/v1.0/delta","nodes":[]}`,
		`{"version":1,"delta":"https://foreign.invalid/PRIVATE_CURSOR","nodes":[{"id":"root","kind":"root"}]}`,
		`{"version":1,"delta":"https://graph.microsoft.com/v1.0/delta","nodes":[{"id":"root","kind":"root"},{"id":"root","kind":"root"}]}`,
		`{"version":1,"delta":"https://graph.microsoft.com/v1.0/delta","nodes":[{"id":"root","kind":"root"},{"id":"child","parent":"missing","kind":"file"}]}`,
		`{"version":1,"delta":"https://graph.microsoft.com/v1.0/delta","nodes":[{"id":"root","kind":"root"},{"id":"child","parent":"child","kind":"folder"}]}`,
		`{"version":1,"delta":"https://graph.microsoft.com/v1.0/delta","nodes":[{"id":"root","kind":"unknown"}]}`,
		`{"version":1,"delta":"https://graph.microsoft.com/v1.0/delta","nodes":[{"id":"root","kind":"root","url":"PRIVATE_URL"}]}`,
	} {
		nonce := make([]byte, aead.NonceSize())
		_, err := rand.Read(nonce)
		require.NoError(t, err)
		sealed := aead.Seal(append([]byte{1}, nonce...), nonce, []byte(raw), aad)
		_, err = openMicrosoftGraph(scope, sealed, key)
		require.ErrorIs(t, err, errMicrosoftGraphState)
	}
}
