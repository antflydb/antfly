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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAdditiveProofRecoveryNeverAuthorizesDeletion(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	item := connector.inventory.Objects[0]
	other := item
	other.ID = item.ID + "-retained"
	first, err := NewSyncWriter(runner.Publisher, "sources", testSourceID, []string{item.ID, other.ID}, true)
	require.NoError(t, err)
	first.TrackPublicationProofs()
	documents := map[string]Document{}
	for _, object := range []Item{item, other} {
		doc, err := Normalize(testSourceID, object, connector.data[item.ID], Permissions{}, time.Now())
		require.NoError(t, err)
		id, err := RecordKey(testSourceID, object.ID)
		require.NoError(t, err)
		documents[id] = doc
	}
	_, err = first.Upsert(t.Context(), documents)
	require.NoError(t, err)
	id, err := RecordKey(testSourceID, item.ID)
	require.NoError(t, err)
	proofs := map[string]string{id: first.PublicationProofs()[id]}
	merges := 0
	client := &interceptedSyncClient{SyncClient: runner.Publisher, merge: func(ctx context.Context, table string, body []byte) ([]byte, error) {
		merges++
		return runner.Publisher.Merge(ctx, table, body)
	}}
	partial, err := NewSyncWriter(client, "sources", testSourceID, []string{item.ID}, false)
	require.NoError(t, err)
	partial.TrackPublicationProofs()
	restored, err := partial.RestorePublicationProofs(t.Context(), proofs)
	require.NoError(t, err)
	require.False(t, restored, "existing full-inventory recovery contract remains unchanged")
	restored, err = partial.RestoreAdditivePublicationProofs(t.Context(), proofs)
	require.NoError(t, err)
	require.True(t, restored)
	require.Equal(t, proofs, partial.PublicationProofs())
	require.False(t, partial.authoritative)
	_, err = partial.Finish(t.Context())
	require.NoError(t, err)
	require.Zero(t, merges, "partial Finish cannot dispatch reconciliation")
	backend.mu.Lock()
	count := len(backend.records)
	backend.mu.Unlock()
	require.Equal(t, 2, count, "omitted owned content must remain")
	restored, err = partial.RestoreAdditivePublicationProofs(t.Context(), first.PublicationProofs())
	require.NoError(t, err)
	require.False(t, restored, "receipts outside this writer's inventory cannot expand ownership")
	require.Len(t, partial.verified, 1)
	backend.mu.Lock()
	otherID, keyErr := RecordKey(testSourceID, other.ID)
	if keyErr == nil {
		backend.records[otherID]["permissions"] = map[string]any{"public": true}
	}
	backend.mu.Unlock()
	require.NoError(t, keyErr)
	union, err := NewSyncWriter(client, "sources", testSourceID, []string{item.ID, other.ID}, false)
	require.NoError(t, err)
	union.TrackPublicationProofs()
	restored, err = union.RestoreAdditivePublicationProofs(t.Context(), first.PublicationProofs())
	require.NoError(t, err)
	require.False(t, restored)
	require.Empty(t, union.verified, "mixed matching and mismatching receipts must not partly mutate the writer")
	require.Empty(t, union.PublicationProofs())
	_, err = first.RestoreAdditivePublicationProofs(t.Context(), proofs)
	require.ErrorIs(t, err, ErrInvalidInput, "additive API cannot change a writer's authority mode")
}

func TestAdditiveProofRecoveryRejectsChangedNativeData(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	item := connector.inventory.Objects[0]
	first, err := NewSyncWriter(runner.Publisher, "sources", testSourceID, []string{item.ID}, false)
	require.NoError(t, err)
	first.TrackPublicationProofs()
	doc, err := Normalize(testSourceID, item, connector.data[item.ID], Permissions{}, time.Now())
	require.NoError(t, err)
	id, err := RecordKey(testSourceID, item.ID)
	require.NoError(t, err)
	_, err = first.Upsert(t.Context(), map[string]Document{id: doc})
	require.NoError(t, err)
	backend.mu.Lock()
	backend.records[id]["permissions"] = map[string]any{"public": true}
	backend.mu.Unlock()
	next, err := NewSyncWriter(runner.Publisher, "sources", testSourceID, []string{item.ID}, false)
	require.NoError(t, err)
	next.TrackPublicationProofs()
	restored, err := next.RestoreAdditivePublicationProofs(t.Context(), first.PublicationProofs())
	require.NoError(t, err)
	require.False(t, restored)
	require.Empty(t, next.verified)
	require.Empty(t, next.PublicationProofs())
}
