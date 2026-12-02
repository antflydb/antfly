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
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPublicAdditiveInventoryRetainsCoverageWithoutFreshReport(t *testing.T) {
	prior := Inventory{Authoritative: true, Objects: []Item{{ID: "kept", SourceKind: ProviderMicrosoft365}}, Coverage: &CoverageReport{Complete: true, CheckedAt: 123, Entries: []CoverageEntry{{Reason: "protected", Item: Item{ID: "excluded"}}}}}
	current := Inventory{AdditiveOnly: true, Objects: []Item{{ID: "added", SourceKind: ProviderMicrosoft365}}}
	merged, err := MergeAdditiveInventory(&prior, current, 10)
	require.NoError(t, err)
	require.Len(t, merged.Objects, 2)
	require.False(t, merged.Authoritative)
	require.True(t, merged.AdditiveOnly)
	require.NotNil(t, merged.Coverage)
	require.Len(t, merged.Coverage.Entries, 1)
	require.False(t, merged.Coverage.Complete)
	require.EqualValues(t, 123, merged.Coverage.CheckedAt)
	_, err = MergeAdditiveInventory(&prior, current, 1)
	require.Error(t, err)
	current.Objects = append(current.Objects, current.Objects[0])
	_, err = MergeAdditiveInventory(&prior, current, 10)
	require.Error(t, err)
}

func TestAdditiveCoverageCannotAccumulateUnboundedOmittedFailures(t *testing.T) {
	prior := Inventory{Coverage: &CoverageReport{Entries: []CoverageEntry{{Item: Item{ID: "old"}}}}}
	current := Inventory{AdditiveOnly: true, Coverage: &CoverageReport{Entries: []CoverageEntry{{Item: Item{ID: "new"}}}}}
	_, err := MergeAdditiveInventory(&prior, current, 1)
	require.ErrorIs(t, err, errMicrosoftSelectionLimit)
}
