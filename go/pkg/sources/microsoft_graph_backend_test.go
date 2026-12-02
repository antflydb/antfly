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
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type microsoftMemoryGraphBackend struct {
	records     MicrosoftGraphRecords
	stages      int
	reject      bool
	beforeStage func()
}

func (b *microsoftMemoryGraphBackend) Load(context.Context) (MicrosoftGraphRecords, error) {
	return MicrosoftGraphRecords{CurrentGeneration: b.records.CurrentGeneration, Accepted: append([]byte(nil), b.records.Accepted...), Staged: append([]byte(nil), b.records.Staged...)}, nil
}
func (b *microsoftMemoryGraphBackend) Stage(_ context.Context, record MicrosoftGraphRecord) error {
	b.stages++
	if b.beforeStage != nil {
		b.beforeStage()
	}
	if b.reject || record.Prior != b.records.CurrentGeneration {
		return errors.New("admission or prior-generation mismatch")
	}
	b.records.Staged = append([]byte(nil), record.Payload...)
	return nil
}
func microsoftBackendFixture(t *testing.T) (*microsoftConnectorFixture, *microsoftMemoryGraphBackend, MicrosoftGraphOptions) {
	t.Helper()
	fixture := newMicrosoftConnectorFixture(t)
	backend := &microsoftMemoryGraphBackend{}
	options := MicrosoftGraphOptions{SourceID: "test", Acquisition: "acquisition", Connection: "connection", Key: bytes.Repeat([]byte{7}, 32), Backend: backend}
	return fixture, backend, options
}
func TestMicrosoftSharedGraphBackendStagesAndUsesOnlyBoundAcceptedGraph(t *testing.T) {
	fixture, backend, options := microsoftBackendFixture(t)
	c, r := fixture.connector, fixture.request
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.NotNil(t, inventory.MicrosoftGraph)
	first := *inventory.MicrosoftGraph
	require.Empty(t, backend.records.CurrentGeneration)
	require.Empty(t, backend.records.Accepted)
	require.NotContains(t, string(backend.records.Staged), "token=done")
	inspected, err := InspectMicrosoftGraphRecord(c.microsoftDelta.scope, options.Key, backend.records.Staged)
	require.NoError(t, err)
	require.Equal(t, 2, inspected.ItemCount)
	require.Empty(t, inspected.Publication)
	require.Equal(t, first.Generation, inspected.Generation)
	repeated, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, &first, repeated.MicrosoftGraph)
	require.Equal(t, 2, backend.stages, "staging retries recheck host admission")
	bound, err := BindMicrosoftGraphPublication(c.microsoftDelta.scope, options.Key, backend.records.Staged, first, "publication")
	require.NoError(t, err)
	require.Equal(t, first.Generation, bound.Generation)
	require.Equal(t, "publication", bound.Publication)
	require.Empty(t, backend.records.CurrentGeneration, "binding is not a storage commit")
	backend.records.CurrentGeneration = bound.Generation
	backend.records.Accepted = bound.Payload
	backend.records.Staged = nil
	options.Publication = "publication"
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.NotNil(t, c.microsoftDelta.baseline)
	cursorCalls := 0
	original := c.HTTPClient.Transport
	c.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Query().Get("token") == "done" {
			cursorCalls++
		}
		return original.RoundTrip(request)
	})
	fixture.deltaOmit = map[string]bool{"file": true}
	next, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, next.Objects, 1, "an omitted change is not a deletion")
	require.Equal(t, 1, cursorCalls)
	require.Equal(t, first.Generation, next.MicrosoftGraph.Prior)
	require.Equal(t, first.Generation, backend.records.CurrentGeneration, "enumeration cannot advance accepted state")
	require.Error(t, c.microsoftDelta.promote(t.Context(), c.microsoftDelta.scope, options.Key, next.MicrosoftGraph.Generation, first.Generation, "new-publication", func(context.Context, string, string) error { return nil }), "shared promotion belongs to the host transaction")
}
func TestMicrosoftSharedGraphBackendRejectsStaleWritesAndUnboundRecords(t *testing.T) {
	fixture, backend, options := microsoftBackendFixture(t)
	c, r := fixture.connector, fixture.request
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	backend.beforeStage = func() { backend.records.CurrentGeneration = microsoftGraphHash([]byte("other")) }
	_, err := c.Enumerate(t.Context(), r)
	require.Error(t, err)
	require.Empty(t, backend.records.Staged)
	backend.beforeStage = nil
	backend.records.CurrentGeneration = ""
	backend.reject = true
	_, err = c.Enumerate(t.Context(), r)
	require.Error(t, err)
	require.Empty(t, backend.records.Staged)
	backend.reject = false
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	ref := *inventory.MicrosoftGraph
	wrong := c.microsoftDelta.scope
	wrong.ObjectID = "other"
	_, err = BindMicrosoftGraphPublication(wrong, options.Key, backend.records.Staged, ref, "publication")
	require.Error(t, err)
	wrongRef := ref
	wrongRef.Prior = microsoftGraphHash([]byte("wrong"))
	_, err = BindMicrosoftGraphPublication(c.microsoftDelta.scope, options.Key, backend.records.Staged, wrongRef, "publication")
	require.Error(t, err)
	bound, err := BindMicrosoftGraphPublication(c.microsoftDelta.scope, options.Key, backend.records.Staged, ref, "publication")
	require.NoError(t, err)
	_, err = BindMicrosoftGraphPublication(c.microsoftDelta.scope, options.Key, bound.Payload, ref, "different-publication")
	require.Error(t, err)
	backend.records.CurrentGeneration = ref.Generation
	backend.records.Accepted = bound.Payload
	options.Publication = "publication"
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.NotNil(t, c.microsoftDelta.baseline)
	backend.records.Accepted[len(backend.records.Accepted)-2] ^= 1
	require.Error(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta, "failed reconfiguration discards the previous acquisition runtime")
}
func TestMicrosoftSharedGraphBackendMissingProofAndScopeForceBaseline(t *testing.T) {
	fixture, backend, options := microsoftBackendFixture(t)
	c, r := fixture.connector, fixture.request
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	bound, err := BindMicrosoftGraphPublication(c.microsoftDelta.scope, options.Key, backend.records.Staged, *inventory.MicrosoftGraph, "publication")
	require.NoError(t, err)
	backend.records.CurrentGeneration = bound.Generation
	backend.records.Accepted = nil
	backend.records.Staged = nil
	options.Publication = "publication"
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta.baseline)
	require.Equal(t, bound.Generation, c.microsoftDelta.prior)
	backend.records.Accepted = bound.Payload
	options.Acquisition = "changed-acquisition"
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta.baseline)
	require.Equal(t, bound.Generation, c.microsoftDelta.prior)
	options.Acquisition = "acquisition"
	options.ForceBaseline = true
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta.baseline)
	require.Equal(t, bound.Generation, c.microsoftDelta.prior)
	options.Key[0] ^= 1
	require.Equal(t, byte(7), c.microsoftDelta.key[0], "the acquisition owns a copy of its key")
	options.Key[0] ^= 1
	r.Preview = true
	require.Error(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta)
}

func TestMicrosoftSharedGraphBackendRebaselinesAtMergedGraphCap(t *testing.T) {
	fixture, backend, options := microsoftBackendFixture(t)
	c, r := fixture.connector, fixture.request
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	scope := c.microsoftDelta.scope
	items := make(map[string]microsoftDriveItem, microsoftMaxScanItems)
	for id, item := range fixture.items {
		items[id] = item
	}
	for i := len(items); i < microsoftMaxScanItems; i++ {
		id := fmt.Sprintf("deleted-%06d", i)
		items[id] = microsoftDriveItem{ID: id, Deleted: &struct{}{}}
	}
	scan := microsoftInventoryScan{Items: items, Complete: true, graphBase: scope.GraphBase, driveID: scope.DriveID, deltaLink: scope.GraphBase + "/drives/drive/root/delta?token=cap"}
	ref, err := c.microsoftDelta.store.stage(t.Context(), scope, options.Key, scan, "")
	require.NoError(t, err)
	accepted, err := BindMicrosoftGraphPublication(scope, options.Key, backend.records.Staged, MicrosoftGraphReference{Generation: ref}, "publication")
	require.NoError(t, err)
	backend.records = MicrosoftGraphRecords{CurrentGeneration: ref, Accepted: accepted.Payload}
	options.Publication = "publication"
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	second := fixture.items["file"]
	second.ID = "second"
	second.Name = "second.txt"
	fixture.items[second.ID] = second
	baselines, cursors := 0, 0
	original := c.HTTPClient.Transport
	c.HTTPClient.Transport = microsoftTestTransport(func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, "/root/delta") {
			if request.URL.Query().Get("token") == "" {
				baselines++
			} else {
				cursors++
			}
		}
		return original.RoundTrip(request)
	})
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.True(t, inventory.Authoritative)
	require.Len(t, inventory.Objects, 2)
	require.Equal(t, 1, cursors)
	require.Equal(t, 1, baselines, "a full baseline replaces accumulated tombstones without intervention")
	staged, err := InspectMicrosoftGraphRecord(scope, options.Key, backend.records.Staged)
	require.NoError(t, err)
	require.Equal(t, 3, staged.ItemCount)
	require.Equal(t, ref, staged.Prior)
	require.Equal(t, ref, backend.records.CurrentGeneration, "rebaselining still cannot promote before publication")
}

func TestMicrosoftSharedGraphExplicitRestartReplacesDamagedRecords(t *testing.T) {
	fixture, backend, options := microsoftBackendFixture(t)
	c, r := fixture.connector, fixture.request
	generation := microsoftGraphHash([]byte("accepted"))
	backend.records = MicrosoftGraphRecords{CurrentGeneration: generation, Accepted: []byte("damaged accepted"), Staged: []byte("damaged pending")}
	options.Publication = "publication"
	require.Error(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta)
	options.ForceBaseline = true
	require.NoError(t, c.ConfigureMicrosoftGraph(t.Context(), r, options))
	require.Nil(t, c.microsoftDelta.baseline)
	inventory, err := c.Enumerate(t.Context(), r)
	require.NoError(t, err)
	require.True(t, inventory.Authoritative)
	require.Equal(t, generation, inventory.MicrosoftGraph.Prior)
	require.Equal(t, generation, backend.records.CurrentGeneration)
	_, err = InspectMicrosoftGraphRecord(c.microsoftDelta.scope, options.Key, backend.records.Staged)
	require.NoError(t, err)
	backend.reject = true
	_, err = c.Enumerate(t.Context(), r)
	require.Error(t, err, "restart still requires current host admission")
}

func TestMicrosoftConfiguredGraphCannotStageAnotherSelection(t *testing.T) {
	f, backend, options := microsoftBackendFixture(t)
	require.NoError(t, f.connector.ConfigureMicrosoftGraph(t.Context(), f.request, options))
	request := f.request
	request.Config = []byte(`{"drive_id":"drive","folder_item_id":"root","patterns":["*.md"]}`)
	_, err := f.connector.Enumerate(t.Context(), request)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	request = f.request
	request.SourceNamespace = "job/other"
	_, err = f.connector.Enumerate(t.Context(), request)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	require.Zero(t, backend.stages)
}
