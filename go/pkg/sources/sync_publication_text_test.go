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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The HTTP fixture returns full rows regardless of the requested projection.
type publicationTextProbe struct {
	SyncClient
	fields []string
}

func (p *publicationTextProbe) Query(ctx context.Context, table string, body []byte) ([]byte, error) {
	var request struct{ Fields []string }
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, err
	}
	p.fields = request.Fields
	return p.SyncClient.Query(ctx, table, body)
}

func TestSyncWriterReadPublicationTextChecksIdentityAndBytes(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	const namespace = "fixture-namespace"
	var items []Item
	keys := map[string]string{}
	docs := map[string]Document{}
	want := map[string]string{}
	for _, name := range []string{"intact", "empty", "bytes", "digest", "permissions", "moved", "missing"} {
		item := connector.inventory.Objects[0]
		item.ID += "-" + name
		item.RelativeKey, item.RelativeKeySet = name, true
		items = append(items, item)
		key, err := IdentityKey(testSourceID, namespace, name, item.ID)
		require.NoError(t, err)
		keys[name] = key
		text := "body-" + name
		if name == "empty" {
			text = ""
		}
		docs[key], err = Normalize(testSourceID, item, []byte(text), Permissions{}, time.Now())
		require.NoError(t, err)
		want[key] = text
	}
	first, err := NewSyncWriterWithIdentity(runner.Publisher, "sources", testSourceID, namespace, items, true)
	require.NoError(t, err)
	first.TrackPublicationProofs()
	_, err = first.Upsert(t.Context(), docs)
	require.NoError(t, err)
	proofs := maps.Clone(first.PublicationProofs())

	client := &publicationTextProbe{SyncClient: runner.Publisher}
	next, err := NewSyncWriterWithIdentity(client, "sources", testSourceID, namespace, items, true)
	require.NoError(t, err)
	next.TrackPublicationProofs()
	got, err := next.ReadPublicationText(t.Context(), proofs)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.ElementsMatch(t, append(sourceRowFields(), "content.text"), client.fields)
	require.Empty(t, next.verified)
	require.Empty(t, next.PublicationProofs())

	backend.mu.Lock()
	// One replacement preserves the proven digest. The other updates the
	// digest to match its new bytes, invalidating the original proof.
	backend.records[keys["bytes"]]["content"].(map[string]any)["text"] = "fake-bytes"
	changed := backend.records[keys["digest"]]
	changed["content"].(map[string]any)["text"] = "fake-digest"
	changed["metadata"].(map[string]any)["sha256"] = fmt.Sprintf("%x", sha256.Sum256([]byte("fake-digest")))
	backend.records[keys["permissions"]]["permissions"] = map[string]any{"public": true}
	// Even a matching proof and outer ID cannot move a row to a different relative key.
	backend.records[keys["moved"]] = maps.Clone(backend.records[keys["intact"]])
	backend.records[keys["moved"]]["id"] = keys["moved"]
	proofs[keys["moved"]] = proofs[keys["intact"]]
	delete(backend.records, keys["missing"])
	backend.mu.Unlock()

	got, err = next.ReadPublicationText(t.Context(), proofs)
	require.NoError(t, err)
	require.Equal(t, map[string]string{keys["intact"]: "body-intact", keys["empty"]: ""}, got)
	require.Empty(t, next.verified)
	require.Empty(t, next.PublicationProofs())
	// A redelivery and an ordinary merge must not accept a row whose
	// digest field still matches but whose stored body has changed.
	key := keys["bytes"]
	stale := map[string]string{key: proofs[key]}
	restored, err := next.RestorePublicationProofs(t.Context(), stale)
	require.NoError(t, err)
	require.False(t, restored)
	require.Empty(t, next.verified)
	_, err = next.Upsert(t.Context(), map[string]Document{key: docs[key]})
	require.NoError(t, err)
	repaired, err := next.ReadPublicationText(t.Context(), next.PublicationProofs())
	require.NoError(t, err)
	require.Equal(t, map[string]string{key: want[key]}, repaired)
	restored, err = next.RestorePublicationProofs(t.Context(), next.PublicationProofs())
	require.NoError(t, err)
	require.True(t, restored)
	_, err = next.Finish(t.Context())
	require.ErrorContains(t, err, "not completely verified")
	backend.mu.Lock()
	defer backend.mu.Unlock()
	require.Zero(t, backend.cleanupMerges)
	require.Zero(t, backend.deletes)
}

func TestSyncWriterReadPublicationTextOmitsMedia(t *testing.T) {
	runner, _, _ := runnerFixture(t)
	doc := mediaDocument(t)
	id := configString(doc.Metadata, "identity")
	key, err := RecordKey(testSourceID, id)
	require.NoError(t, err)
	writer, err := NewSyncWriter(runner.Publisher, "sources", testSourceID, []string{id}, true)
	require.NoError(t, err)
	writer.TrackPublicationProofs()
	_, err = writer.Upsert(t.Context(), map[string]Document{key: doc})
	require.NoError(t, err)
	require.Contains(t, writer.PublicationProofs(), key)
	got, err := writer.ReadPublicationText(t.Context(), writer.PublicationProofs())
	require.NoError(t, err)
	require.Empty(t, got)
	restored, err := writer.RestorePublicationProofs(t.Context(), writer.PublicationProofs())
	require.NoError(t, err)
	require.True(t, restored)
}

func TestSyncWriterReadPublicationTextBoundsAndAuthority(t *testing.T) {
	client := &proofQueryFailureClient{err: fmt.Errorf("fixture read failed")}
	var ids []string
	proofs := map[string]string{}
	for i := range 65 {
		id := fmt.Sprintf("s3://job/%s/docs/%d.txt", testSourceID, i)
		ids = append(ids, id)
		key, err := RecordKey(testSourceID, id)
		require.NoError(t, err)
		proofs[key] = strings.Repeat("a", 64)
	}
	writer, err := NewSyncWriter(client, "sources", testSourceID, ids, true)
	require.NoError(t, err)
	got, err := writer.ReadPublicationText(t.Context(), proofs)
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Nil(t, got)
	key, err := RecordKey(testSourceID, ids[64])
	require.NoError(t, err)
	delete(proofs, key)
	additive, err := NewSyncWriter(client, "sources", testSourceID, ids, false)
	require.NoError(t, err)
	got, err = additive.ReadPublicationText(t.Context(), proofs)
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Nil(t, got)
	foreign, err := RecordKey(testSourceID, "s3://job/"+testSourceID+"/docs/unpinned.txt")
	require.NoError(t, err)
	got, err = writer.ReadPublicationText(t.Context(), map[string]string{foreign: strings.Repeat("a", 64)})
	require.NoError(t, err)
	require.Empty(t, got)
	require.Zero(t, client.calls)

	got, err = writer.ReadPublicationText(t.Context(), proofs)
	require.ErrorIs(t, err, client.err)
	require.Nil(t, got)
	require.Equal(t, 1, client.calls)
}

func TestSyncWriterReadPublicationTextBoundsBytesAcrossSplitPages(t *testing.T) {
	runner, connector, backend := runnerFixture(t)
	client := &limitedSyncClient{SyncClient: runner.Publisher}
	var ids []string
	proofs := map[string]string{}
	// Each row fits on its own. The aggregate exceeds the limit by four bytes.
	data := []byte(strings.Repeat("x", maxPublisherResponseBytes/4+1))
	copy(data, "fixture-body")
	for i := range 4 {
		item := connector.inventory.Objects[0]
		item.ID += fmt.Sprint(i)
		ids = append(ids, item.ID)
		key, err := RecordKey(testSourceID, item.ID)
		require.NoError(t, err)
		doc, err := Normalize(testSourceID, item, data, Permissions{}, time.Now())
		require.NoError(t, err)
		backend.records[key], err = SourceRow(key, testSourceID, "", doc)
		require.NoError(t, err)
		digest, err := projectionDigest(doc)
		require.NoError(t, err)
		proofs[key] = fmt.Sprintf("%x", digest)
	}
	writer, err := NewSyncWriter(client, "sources", testSourceID, ids, true)
	require.NoError(t, err)
	got, err := writer.ReadPublicationText(t.Context(), proofs)
	var budget *ResponseBudgetError
	require.ErrorAs(t, err, &budget)
	require.EqualValues(t, maxPublisherResponseBytes, budget.LimitBytes)
	require.NotContains(t, err.Error(), "fixture-body")
	require.Nil(t, got)
	require.Positive(t, client.oversized)
	require.Zero(t, client.writes)
	require.Empty(t, writer.verified)
}

func TestNativePublicationTextProjection(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	if endpoint == "" {
		t.Skip("set ANTFLY_SOURCES_E2E_URL to a disposable local Antfly server")
	}
	u, err := url.Parse(endpoint)
	require.NoError(t, err)
	require.True(t, u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback())
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	p := &Publisher{Endpoint: endpoint}
	table := fmt.Sprintf("published_text_%d", time.Now().UnixNano())
	require.NoError(t, p.EnsureTable(ctx, table))
	const namespace = "personal"
	const text = "inbox test body\nsecond line"
	item := Item{ID: "workspace://job/" + testSourceID + "/gmail/alice/message", SourceKind: ProviderGoogleWorkspace, Path: "gmail/alice/message", Revision: "m1", URL: "https://example.test/m1", Filename: "message.txt"}
	id, err := item.RecordKey(testSourceID, namespace)
	require.NoError(t, err)
	doc, err := Normalize(testSourceID, item, []byte(text), Permissions{Readers: []string{"user:alice"}}, time.Now())
	require.NoError(t, err)
	writer, err := NewSyncWriterWithIdentity(p, table, testSourceID, namespace, []Item{item}, true)
	require.NoError(t, err)
	writer.TrackPublicationProofs()
	_, err = writer.Upsert(ctx, map[string]Document{id: doc})
	require.NoError(t, err)
	_, err = writer.Finish(ctx)
	require.NoError(t, err)
	reader, err := NewSyncWriterWithIdentity(p, table, testSourceID, namespace, []Item{item}, true)
	require.NoError(t, err)
	got, err := reader.ReadPublicationText(ctx, writer.PublicationProofs())
	require.NoError(t, err)
	require.Equal(t, map[string]string{id: text}, got)
	require.Empty(t, reader.verified)
	restored, err := reader.RestorePublicationProofs(ctx, writer.PublicationProofs())
	require.NoError(t, err)
	require.True(t, restored)
	require.Contains(t, reader.verified, id)
}
