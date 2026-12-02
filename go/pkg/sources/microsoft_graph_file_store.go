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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gofrs/flock"
)

// This private adapter is not enabled by Runner. The caller owns key persistence
// and must verify a complete accepted publication before promoting a candidate.
type microsoftFileGraphStore struct{ Directory string }
type microsoftGraphFile struct {
	Version     int    `json:"version"`
	Scope       string `json:"scope"`
	Generation  string `json:"generation"`
	Prior       string `json:"prior"`
	Publication string `json:"publication,omitempty"`
	Ciphertext  []byte `json:"ciphertext"`
	MAC         string `json:"mac"`
}

const microsoftGraphFileLimit = (microsoftGraphMaxBytes+32)*4/3 + 8192

func microsoftGraphHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func microsoftGraphRef(ref string) bool {
	raw, err := hex.DecodeString(ref)
	return err == nil && len(raw) == 32 && hex.EncodeToString(raw) == ref
}
func (f microsoftGraphFile) signature(key []byte) string {
	mac := hmac.New(sha256.New, key)
	io.WriteString(mac, "antfly/microsoft-graph-file/v1\x00")
	// Generation is the ciphertext digest, so authenticating it covers the blob.
	_ = json.NewEncoder(mac).Encode(struct {
		Version                               int
		Scope, Generation, Prior, Publication string
	}{f.Version, f.Scope, f.Generation, f.Prior, f.Publication})
	return hex.EncodeToString(mac.Sum(nil))
}
func (s microsoftFileGraphStore) lock(ctx context.Context, scope microsoftGraphScope, key []byte) (string, func(), error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if s.Directory == "" || !scope.valid() || len(key) != 32 {
		return "", nil, errMicrosoftGraphState
	}
	directory := filepath.Join(s.Directory, microsoftGraphHash([]byte(scope.SourceID)))
	if os.MkdirAll(directory, 0700) != nil {
		return "", nil, errMicrosoftGraphState
	}
	for _, path := range []string{s.Directory, directory} {
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			return "", nil, errMicrosoftGraphState
		}
	}
	lock := flock.New(filepath.Join(directory, "graph.lock"))
	locked, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil || !locked {
		if canceled := ctx.Err(); canceled != nil {
			return "", nil, canceled
		}
		return "", nil, errMicrosoftGraphState
	}
	// Atomic writes can leave private temporary files after process death. This
	// directory belongs exclusively to this store; remove only its writer prefix.
	entries, err := os.ReadDir(directory)
	if err == nil {
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".source-state-") {
				if !entry.Type().IsRegular() {
					err = errMicrosoftGraphState
					break
				}
				if err = os.Remove(filepath.Join(directory, entry.Name())); err != nil {
					break
				}
			}
		}
	}
	if err != nil {
		_ = lock.Unlock()
		return "", nil, errMicrosoftGraphState
	}
	return directory, func() { _ = lock.Unlock() }, nil
}
func readMicrosoftGraphFile(path string, key []byte) (microsoftGraphFile, bool, error) {
	var state microsoftGraphFile
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return state, false, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > microsoftGraphFileLimit {
		return state, false, errMicrosoftGraphState
	}
	file, err := os.Open(path)
	if err != nil {
		return state, false, errMicrosoftGraphState
	}
	defer file.Close()
	state, err = decodeMicrosoftGraphRecord(file, key)
	return state, err == nil, err
}

func decodeMicrosoftGraphRecord(reader io.Reader, key []byte) (microsoftGraphFile, error) {
	var state microsoftGraphFile
	if len(key) != 32 {
		return state, errMicrosoftGraphState
	}
	decoder := json.NewDecoder(io.LimitReader(reader, microsoftGraphFileLimit+1))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&state) != nil || decoder.Decode(new(any)) != io.EOF || state.Version != 1 || !microsoftGraphRef(state.Scope) || !microsoftGraphRef(state.Generation) || (state.Prior != "" && !microsoftGraphRef(state.Prior)) || len(state.Publication) > 512 || strings.ContainsAny(state.Publication, "\r\n") || len(state.Ciphertext) > microsoftGraphMaxBytes+32 || microsoftGraphHash(state.Ciphertext) != state.Generation {
		return state, errMicrosoftGraphState
	}
	actual, err := hex.DecodeString(state.MAC)
	if err != nil {
		return state, errMicrosoftGraphState
	}
	expected, _ := hex.DecodeString(state.signature(key))
	if !hmac.Equal(actual, expected) {
		return state, errMicrosoftGraphState
	}
	return state, nil
}
func writeMicrosoftGraphFile(path string, state microsoftGraphFile, key []byte) error {
	state.MAC = state.signature(key)
	if writeJSON(path, state, microsoftGraphFileLimit) != nil {
		return errMicrosoftGraphState
	}
	return nil
}

// load returns the current generation even when its scope/publication does not
// match, allowing a fresh baseline to replace it through a fenced promotion.
func (s microsoftFileGraphStore) load(ctx context.Context, scope microsoftGraphScope, key []byte, publication string) (microsoftInventoryScan, string, bool, error) {
	directory, unlock, err := s.lock(ctx, scope, key)
	if err != nil {
		return microsoftInventoryScan{}, "", false, err
	}
	defer unlock()
	state, found, err := readMicrosoftGraphFile(filepath.Join(directory, "accepted.json"), key)
	if err != nil || !found {
		return microsoftInventoryScan{}, "", false, err
	}
	aad, err := microsoftGraphAAD(scope)
	if err != nil {
		return microsoftInventoryScan{}, "", false, err
	}
	if state.Scope != microsoftGraphHash(aad) || publication == "" || state.Publication != publication {
		return microsoftInventoryScan{}, state.Generation, false, nil
	}
	graph, err := openMicrosoftGraph(scope, state.Ciphertext, key)
	return graph, state.Generation, err == nil, err
}
func sameMicrosoftGraphTopology(a, b microsoftInventoryScan) bool {
	if a.deltaLink != b.deltaLink || len(a.Items) != len(b.Items) {
		return false
	}
	for id, item := range a.Items {
		other, found := b.Items[id]
		if !found || item.Parent.ID != other.Parent.ID || (item.Root != nil) != (other.Root != nil) || (item.Folder != nil) != (other.Folder != nil) || (item.File != nil) != (other.File != nil) || (item.Deleted != nil) != (other.Deleted != nil) {
			return false
		}
	}
	return true
}
func (s microsoftFileGraphStore) stage(ctx context.Context, scope microsoftGraphScope, key []byte, scan microsoftInventoryScan, prior string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// Validate before inspecting any existing candidate, including idempotent calls.
	sealed, err := sealMicrosoftGraph(scope, scan, key)
	if err != nil {
		return "", err
	}
	directory, unlock, err := s.lock(ctx, scope, key)
	if err != nil {
		return "", err
	}
	defer unlock()
	accepted, found, err := readMicrosoftGraphFile(filepath.Join(directory, "accepted.json"), key)
	if err != nil {
		return "", err
	}
	current := ""
	if found {
		current = accepted.Generation
	}
	if prior != current {
		return "", errMicrosoftGraphState
	}
	aad, _ := microsoftGraphAAD(scope)
	scopeHash := microsoftGraphHash(aad)
	pending, found, err := readMicrosoftGraphFile(filepath.Join(directory, "pending.json"), key)
	if err != nil {
		return "", err
	}
	if found && pending.Scope == scopeHash && pending.Prior == prior && pending.Publication == "" {
		graph, err := openMicrosoftGraph(scope, pending.Ciphertext, key)
		if err != nil {
			return "", err
		}
		if sameMicrosoftGraphTopology(graph, scan) {
			return pending.Generation, nil
		}
	}
	state := microsoftGraphFile{Version: 1, Scope: scopeHash, Generation: microsoftGraphHash(sealed), Prior: prior, Ciphertext: sealed}
	if err := writeMicrosoftGraphFile(filepath.Join(directory, "pending.json"), state, key); err != nil {
		return "", err
	}
	return state.Generation, nil
}

func (s microsoftFileGraphStore) promote(ctx context.Context, scope microsoftGraphScope, key []byte, generation, prior, publication string, verify func(context.Context, string, string) error) error {
	if !microsoftGraphRef(generation) || (prior != "" && !microsoftGraphRef(prior)) || publication == "" || len(publication) > 512 || strings.ContainsAny(publication, "\r\n") || verify == nil {
		return errMicrosoftGraphState
	}
	directory, unlock, err := s.lock(ctx, scope, key)
	if err != nil {
		return err
	}
	defer unlock()
	accepted, found, err := readMicrosoftGraphFile(filepath.Join(directory, "accepted.json"), key)
	if err != nil {
		return err
	}
	aad, _ := microsoftGraphAAD(scope)
	scopeHash := microsoftGraphHash(aad)
	replay := found && accepted.Scope == scopeHash && accepted.Generation == generation && accepted.Prior == prior && accepted.Publication == publication
	if !replay {
		current := ""
		if found {
			current = accepted.Generation
		}
		if current != prior {
			return errMicrosoftGraphState
		}
		pending, found, err := readMicrosoftGraphFile(filepath.Join(directory, "pending.json"), key)
		if err != nil || !found || pending.Scope != scopeHash || pending.Generation != generation || pending.Prior != prior || pending.Publication != "" {
			return errMicrosoftGraphState
		}
		if _, err := openMicrosoftGraph(scope, pending.Ciphertext, key); err != nil {
			return err
		}
		accepted = pending
		accepted.Publication = publication
	}
	// The trusted runtime checks the accepted catalog/receipt, including generation.
	// The callback must not reacquire this store's lock.
	if err := verify(ctx, generation, publication); err != nil {
		return errMicrosoftGraphState
	}
	if !replay {
		if err := writeMicrosoftGraphFile(filepath.Join(directory, "accepted.json"), accepted, key); err != nil {
			return err
		}
	}
	pending, present, err := readMicrosoftGraphFile(filepath.Join(directory, "pending.json"), key)
	if err != nil {
		return err
	}
	if present && pending.Generation == generation {
		if os.Remove(filepath.Join(directory, "pending.json")) != nil {
			return errMicrosoftGraphState
		}
		dir, err := os.Open(directory)
		if err != nil {
			return errMicrosoftGraphState
		}
		defer dir.Close()
		if dir.Sync() != nil {
			return errMicrosoftGraphState
		}
	}
	return nil
}
