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

package integration_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"math/bits"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk"
	"github.com/antflydb/antfly/go/pkg/sources"
	"github.com/stretchr/testify/require"
)

// Use the source E2E owner's actual resolver artifacts, primary and catalog.
// A separate mounted SQL test exercises the authenticated native reader.
func TestSourceTenantPublication(t *testing.T) {
	endpoint := os.Getenv("ANTFLY_SOURCES_E2E_URL")
	require.NoError(t, sources.ValidateEndpoint(endpoint))
	require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"))
	data, err := os.ReadFile(os.Getenv("ANTFLY_SOURCES_KNOWLEDGE_PROBE_STATE"))
	require.NoError(t, err)
	var fixture struct {
		Profile sources.Profile
		Pins    sources.KnowledgeDomains
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	require.Equal(t, endpoint, fixture.Profile.Endpoint)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	publisher := &sources.Publisher{Endpoint: endpoint}
	index, err := fixture.Pins.CompileKnowledgeProjector(publisher, fixture.Profile)
	require.NoError(t, err)
	q, err := index.Open(ctx, "contacts", "one", "red", "people")
	require.NoError(t, err)
	const reader = "basic:reader"
	mentions := []sources.KnowledgeMention{
		{LocalID: "a", Readers: []string{reader}, Embedding: []float32{1, 0}, Targets: []string{"b"}},
		{LocalID: "b", Readers: []string{reader}, Embedding: []float32{0, 1}},
	}
	owners := fixture.Profile.Sources
	var ids []string
	for _, i := range []int{0, 3} {
		pair, err := q.AddRecord(ctx, owners[i].ID, "report", "r1", 1, mentions)
		require.NoError(t, err)
		ids = append(ids, pair...)
	}
	admin, err := sdk.NewAntflyClient(endpoint, nil)
	require.NoError(t, err)
	defer admin.Close()
	const grants = "tenant_grants"
	const membership = "probe_memberships"
	require.NoError(t, publisher.EnsureTable(ctx, grants))
	require.NoError(t, publisher.EnsureTable(ctx, membership))
	table, err := admin.GetTable(ctx, membership)
	require.NoError(t, err)
	tableID, err := strconv.ParseUint(table.TableId, 10, 64)
	require.NoError(t, err)
	scope := sdk.TenantIndexScope{TenantID: "one", AudienceID: "red", Collection: "people", TableID: tableID, Generation: 1, Dimensions: 2}
	pub, err := admin.StageTenantKnowledge(ctx, scope, q)
	require.NoError(t, err)
	key, err := sdk.TenantGrantKey("one", reader)
	require.NoError(t, err)
	initial := sdk.TenantGrant{Enabled: true, Revision: 1, AudienceID: "red"}
	require.NoError(t, publisher.Batch(ctx, grants, map[string]any{key: initial}, nil))
	_, version, err := admin.LookupKeyWithVersion(ctx, grants, key)
	require.NoError(t, err)
	_, err = pub.Grant(ctx, reader, 1, version, time.Now().Add(time.Hour))
	require.NoError(t, err)
	// Confirm which stable evidence IDs the issuer actually activated.
	check := func(expected ...string) {
		t.Helper()
		grant, _, err := admin.LookupKeyWithVersion(ctx, grants, key)
		require.NoError(t, err)
		page, _, err := admin.LookupKeyWithVersion(ctx, grants, "p1/"+grant["access_digest"].(string))
		require.NoError(t, err)
		var access struct{ Allow string }
		require.NoError(t, json.Unmarshal([]byte(page["index_page"].(string)), &access))
		allow, err := base64.StdEncoding.DecodeString(access.Allow)
		require.NoError(t, err)
		require.Len(t, allow, 1)
		require.Equal(t, len(expected), bits.OnesCount8(allow[0]))
		for _, id := range expected {
			pos := 0
			for _, other := range ids {
				if other < id {
					pos++
				}
			}
			require.NotZero(t, allow[0]&(1<<pos), id)
		}
	}
	check(ids[1], ids[2], ids[3])
	_, err = admin.RevokeTenantContributions(ctx, "one", reader, pub.Publication(), ids[3])
	require.NoError(t, err)
	check(ids[1], ids[2])
	owner := owners[0]
	item, err := sources.IdentityKey(owner.ID, owner.Identity.Namespace, "report", "")
	require.NoError(t, err)
	require.NoError(t, publisher.Batch(ctx, owner.Table, nil, []string{item}))
	_, err = pub.Reconcile(ctx, reader)
	require.NoError(t, err)
	check(ids[2])
}
