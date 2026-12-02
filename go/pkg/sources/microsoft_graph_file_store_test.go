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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMicrosoftGraphFileStoreStagesBeforeVerifiedPromotion(t *testing.T) {
	scope, scan, key := microsoftGraphCodecFixture(t)
	store := microsoftFileGraphStore{Directory: filepath.Join(t.TempDir(), "graphs")}
	ctx := t.Context()
	ref, err := store.stage(ctx, scope, key, scan, "")
	require.NoError(t, err)
	again, err := store.stage(ctx, scope, key, scan, "")
	require.NoError(t, err)
	require.Equal(t, ref, again, "staging retries keep the same generation")
	_, current, found, err := store.load(ctx, scope, key, "publication-1")
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, current, "staging cannot move the accepted cursor")
	var publishedGeneration, publishedRevision string
	verify := func(_ context.Context, generation, publication string) error {
		if generation != publishedGeneration || publication != publishedRevision {
			return errors.New("publication not accepted")
		}
		return nil
	}
	require.Error(t, store.promote(ctx, scope, key, ref, "", "publication-1", nil))
	require.Error(t, store.promote(ctx, scope, key, ref, "", "publication-1", verify))
	_, current, found, err = store.load(ctx, scope, key, "publication-1")
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, current)
	publishedGeneration, publishedRevision = ref, "publication-1"
	require.NoError(t, store.promote(ctx, scope, key, ref, "", "publication-1", verify))
	loaded, current, found, err := store.load(ctx, scope, key, "publication-1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, ref, current)
	require.Equal(t, scan.deltaLink, loaded.deltaLink)
	directory := filepath.Join(store.Directory, microsoftGraphHash([]byte(scope.SourceID)))
	_, err = os.Stat(filepath.Join(directory, "pending.json"))
	require.True(t, os.IsNotExist(err))
	info, err := os.Stat(filepath.Join(directory, "accepted.json"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	raw, err := os.ReadFile(filepath.Join(directory, "accepted.json"))
	require.NoError(t, err)
	require.NotContains(t, string(raw), "PRIVATE_")
	require.NoError(t, store.promote(ctx, scope, key, ref, "", "publication-1", verify), "committed promotion replay is idempotent")
	_, current, found, err = store.load(ctx, scope, key, "different-publication")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, ref, current, "a full baseline can fence replacement after publication mismatch")
	other := scope
	other.ObjectID = "other-account"
	_, current, found, err = store.load(ctx, other, key, "publication-1")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, ref, current)
	next := scan
	next.deltaLink = scope.GraphBase + "/delta?token=PRIVATE_NEXT"
	nextRef, err := store.stage(ctx, scope, key, next, ref)
	require.NoError(t, err)
	require.NotEqual(t, ref, nextRef)
	require.Error(t, store.promote(ctx, scope, key, nextRef, "", "publication-2", verify), "stale prior generation cannot advance state")
	publishedGeneration, publishedRevision = nextRef, "publication-2"
	require.NoError(t, store.promote(ctx, scope, key, nextRef, ref, "publication-2", verify))
	require.Error(t, store.promote(ctx, scope, key, ref, "", "publication-1", verify), "an earlier publication cannot roll state back")
	loaded, current, found, err = store.load(ctx, scope, key, "publication-2")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, nextRef, current)
	require.Equal(t, next.deltaLink, loaded.deltaLink)
}

func TestMicrosoftGraphFileStoreConcurrentStageAndInterruptedPromotion(t *testing.T) {
	scope, scan, key := microsoftGraphCodecFixture(t)
	store := microsoftFileGraphStore{Directory: filepath.Join(t.TempDir(), "graphs")}
	const workers = 6
	refs := make([]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() { defer wg.Done(); refs[i], errs[i] = store.stage(t.Context(), scope, key, scan, "") }()
	}
	wg.Wait()
	for i := range workers {
		require.NoError(t, errs[i])
		require.Equal(t, refs[0], refs[i])
	}
	directory := filepath.Join(store.Directory, microsoftGraphHash([]byte(scope.SourceID)))
	pending, found, err := readMicrosoftGraphFile(filepath.Join(directory, "pending.json"), key)
	require.NoError(t, err)
	require.True(t, found)
	// Model the crash boundary after durable accepted write but before pending removal.
	accepted := pending
	accepted.Publication = "accepted"
	require.NoError(t, writeMicrosoftGraphFile(filepath.Join(directory, "accepted.json"), accepted, key))
	checked := false
	verify := func(_ context.Context, generation, publication string) error {
		checked = true
		if generation != refs[0] || publication != "accepted" {
			return errors.New("receipt mismatch")
		}
		return nil
	}
	require.NoError(t, store.promote(t.Context(), scope, key, refs[0], "", "accepted", verify))
	require.True(t, checked)
	_, err = os.Stat(filepath.Join(directory, "pending.json"))
	require.True(t, os.IsNotExist(err))
	newer := scan
	newer.deltaLink = scope.GraphBase + "/delta?new"
	newerRef, err := store.stage(t.Context(), scope, key, newer, refs[0])
	require.NoError(t, err)
	require.NoError(t, store.promote(t.Context(), scope, key, refs[0], "", "accepted", verify), "old replay must not remove a newer pending graph")
	pending, found, err = readMicrosoftGraphFile(filepath.Join(directory, "pending.json"), key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, newerRef, pending.Generation)
}

func TestMicrosoftGraphFileStoreRejectsUntrustedDiskState(t *testing.T) {
	for _, scenario := range []string{"publication-header", "prior-header", "ciphertext", "public-mode", "symlink"} {
		t.Run(scenario, func(t *testing.T) {
			scope, scan, key := microsoftGraphCodecFixture(t)
			store := microsoftFileGraphStore{Directory: filepath.Join(t.TempDir(), "graphs")}
			ref, err := store.stage(t.Context(), scope, key, scan, "")
			require.NoError(t, err)
			verify := func(context.Context, string, string) error { return nil }
			require.NoError(t, store.promote(t.Context(), scope, key, ref, "", "accepted", verify))
			path := filepath.Join(store.Directory, microsoftGraphHash([]byte(scope.SourceID)), "accepted.json")
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var state microsoftGraphFile
			require.NoError(t, json.Unmarshal(raw, &state))
			switch scenario {
			case "publication-header":
				state.Publication = "forged"
			case "prior-header":
				state.Prior = ref
			case "ciphertext":
				state.Ciphertext[len(state.Ciphertext)-1] ^= 1
			case "public-mode":
				require.NoError(t, os.Chmod(path, 0644))
			case "symlink":
				require.NoError(t, os.Rename(path, path+".target"))
				require.NoError(t, os.Symlink(path+".target", path))
			}
			if scenario != "public-mode" && scenario != "symlink" {
				raw, err = json.Marshal(state)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, raw, 0600))
			}
			_, _, found, err := store.load(t.Context(), scope, key, "accepted")
			require.ErrorIs(t, err, errMicrosoftGraphState)
			require.False(t, found)
		})
	}
}

func TestMicrosoftGraphFileStoreCancellationAndOrphanCleanup(t *testing.T) {
	scope, scan, key := microsoftGraphCodecFixture(t)
	store := microsoftFileGraphStore{Directory: filepath.Join(t.TempDir(), "graphs")}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := store.stage(ctx, scope, key, scan, "")
	require.ErrorIs(t, err, context.Canceled)
	_, err = os.Stat(store.Directory)
	require.True(t, os.IsNotExist(err), "canceled operations do not create state")
	_, err = store.stage(t.Context(), scope, key, scan, "")
	require.NoError(t, err)
	directory := filepath.Join(store.Directory, microsoftGraphHash([]byte(scope.SourceID)))
	orphan := filepath.Join(directory, ".source-state-interrupted")
	unrelated := filepath.Join(directory, "other-file")
	require.NoError(t, os.WriteFile(orphan, []byte("private partial state"), 0600))
	require.NoError(t, os.WriteFile(unrelated, []byte("preserve"), 0600))
	_, _, _, err = store.load(t.Context(), scope, key, "none")
	require.NoError(t, err)
	_, err = os.Stat(orphan)
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(unrelated)
	require.NoError(t, err)
}
