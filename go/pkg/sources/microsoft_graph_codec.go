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
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"sort"
)

const microsoftGraphMaxBytes = 64 << 20

// ErrMicrosoftGraphState reports unusable private graph state without provider details.
var ErrMicrosoftGraphState = errors.New("Microsoft graph state is invalid or unavailable")

var errMicrosoftGraphState = ErrMicrosoftGraphState

// MicrosoftGraphScope is supplied by trusted runtime identity, never provider JSON.
// Acquisition identifies the selected source declaration, independently of a run.
type MicrosoftGraphScope struct {
	SourceID    string
	Acquisition string
	Connection  string
	TenantID    string
	ObjectID    string
	GraphBase   string
	DriveID     string
	RootID      string
}

type microsoftGraphScope = MicrosoftGraphScope

type microsoftGraphNode struct {
	ID      string `json:"id"`
	Parent  string `json:"parent,omitempty"`
	Kind    string `json:"kind"`
	Deleted bool   `json:"deleted,omitempty"`
}
type microsoftGraphPayload struct {
	Version int                  `json:"version"`
	Delta   string               `json:"delta"`
	Nodes   []microsoftGraphNode `json:"nodes"`
}

func (s microsoftGraphScope) valid() bool {
	for _, id := range []string{s.SourceID, s.Acquisition, s.Connection, s.TenantID, s.ObjectID, s.DriveID, s.RootID} {
		if !microsoftID(id) {
			return false
		}
	}
	return len(s.GraphBase) <= 2048 && s.GraphBase != ""
}
func microsoftGraphCipher(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errMicrosoftGraphState
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errMicrosoftGraphState
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errMicrosoftGraphState
	}
	return aead, nil
}
func microsoftGraphAAD(scope microsoftGraphScope) ([]byte, error) {
	if !scope.valid() {
		return nil, errMicrosoftGraphState
	}
	raw, err := json.Marshal(scope)
	if err != nil {
		return nil, errMicrosoftGraphState
	}
	return append([]byte("antfly/microsoft-drive-graph/v1\x00"), raw...), nil
}

// sealMicrosoftGraph stores topology only, never outside-selection metadata.
// Loading it does not establish content metadata or permission authority.
func sealMicrosoftGraph(scope microsoftGraphScope, scan microsoftInventoryScan, key []byte) ([]byte, error) {
	aad, err := microsoftGraphAAD(scope)
	if err != nil {
		return nil, err
	}
	aead, err := microsoftGraphCipher(key)
	if err != nil {
		return nil, err
	}
	if !scan.Complete || scan.graphBase != scope.GraphBase || scan.driveID != scope.DriveID || len(scan.Items) == 0 || len(scan.Items) > microsoftMaxScanItems || len(scan.deltaLink) > 16384 {
		return nil, errMicrosoftGraphState
	}
	if _, err := microsoftGraphURL(scope.GraphBase, scan.deltaLink); err != nil {
		return nil, errMicrosoftGraphState
	}
	if _, err := scan.microsoftSelectedItems(scope.RootID, microsoftMaxScanItems); err != nil {
		return nil, errMicrosoftGraphState
	}
	ids := make([]string, 0, len(scan.Items))
	for id := range scan.Items {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	payload := microsoftGraphPayload{Version: 1, Delta: scan.deltaLink, Nodes: make([]microsoftGraphNode, 0, len(ids))}
	for _, id := range ids {
		item := scan.Items[id]
		if !microsoftID(id) || id != item.ID || (item.Parent.ID != "" && !microsoftID(item.Parent.ID)) || (item.Parent.DriveID != "" && item.Parent.DriveID != scope.DriveID) {
			return nil, errMicrosoftGraphState
		}
		kind := "other"
		switch {
		case item.Root != nil:
			kind = "root"
		case item.Folder != nil:
			kind = "folder"
		case item.File != nil:
			kind = "file"
		}
		payload.Nodes = append(payload.Nodes, microsoftGraphNode{ID: id, Parent: item.Parent.ID, Kind: kind, Deleted: item.Deleted != nil})
	}
	raw, err := json.Marshal(payload)
	if err != nil || len(raw) > microsoftGraphMaxBytes {
		return nil, errMicrosoftGraphState
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, errMicrosoftGraphState
	}
	sealed := append([]byte{1}, nonce...)
	return aead.Seal(sealed, nonce, raw, aad), nil
}

func openMicrosoftGraph(scope microsoftGraphScope, sealed, key []byte) (microsoftInventoryScan, error) {
	fail := func() (microsoftInventoryScan, error) { return microsoftInventoryScan{}, errMicrosoftGraphState }
	aad, err := microsoftGraphAAD(scope)
	if err != nil {
		return fail()
	}
	aead, err := microsoftGraphCipher(key)
	if err != nil {
		return fail()
	}
	offset := 1 + aead.NonceSize()
	if len(sealed) < offset+aead.Overhead() || len(sealed) > microsoftGraphMaxBytes+offset+aead.Overhead() || sealed[0] != 1 {
		return fail()
	}
	raw, err := aead.Open(nil, sealed[1:offset], sealed[offset:], aad)
	if err != nil {
		return fail()
	}
	var payload microsoftGraphPayload
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&payload) != nil || decoder.Decode(new(any)) != io.EOF || payload.Version != 1 || len(payload.Nodes) == 0 || len(payload.Nodes) > microsoftMaxScanItems || len(payload.Delta) > 16384 {
		return fail()
	}
	if _, err := microsoftGraphURL(scope.GraphBase, payload.Delta); err != nil {
		return fail()
	}
	scan := microsoftInventoryScan{Items: make(map[string]microsoftDriveItem, len(payload.Nodes)), Complete: true, deltaLink: payload.Delta, graphBase: scope.GraphBase, driveID: scope.DriveID}
	for _, node := range payload.Nodes {
		if !microsoftID(node.ID) || (node.Parent != "" && !microsoftID(node.Parent)) {
			return fail()
		}
		if _, exists := scan.Items[node.ID]; exists {
			return fail()
		}
		item := microsoftDriveItem{ID: node.ID}
		item.Parent.ID = node.Parent
		item.Parent.DriveID = scope.DriveID
		switch node.Kind {
		case "root":
			item.Root = &struct{}{}
			item.Folder = &struct{}{}
		case "folder":
			item.Folder = &struct{}{}
		case "file":
			item.File = &struct {
				MIME   string `json:"mimeType"`
				Hashes struct {
					QuickXorHash string `json:"quickXorHash"`
				} `json:"hashes"`
			}{}
		case "other":
		default:
			return fail()
		}
		if node.Deleted {
			item.Deleted = &struct{}{}
		}
		scan.Items[node.ID] = item
	}
	if _, err := scan.microsoftSelectedItems(scope.RootID, microsoftMaxScanItems); err != nil {
		return fail()
	}
	return scan, nil
}
