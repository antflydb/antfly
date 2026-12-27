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

package sdk_test

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk"
	"github.com/antflydb/antfly/go/pkg/sdk/admin"
	adminapi "github.com/antflydb/antfly/go/pkg/sdk/admin/oapi"
	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
	"github.com/antflydb/antfly/go/pkg/sdk/query"
	"github.com/stretchr/testify/require"
)

// Check what each constructor offers on the wire. A certificate error alone
// would also reject this listener and would not establish a hybrid-only offer.
func TestSDKDefaultClientHello(t *testing.T) {
	var hellos atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected HTTP request") }))
	server.TLS = &tls.Config{CurvePreferences: []tls.CurveID{tls.X25519}, GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		hellos.Add(1)
		if !slices.Equal(hello.SupportedVersions, []uint16{tls.VersionTLS13}) || !slices.Equal(hello.SupportedCurves, []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024}) {
			t.Errorf("unexpected TLS versions %v or groups %v", hello.SupportedVersions, hello.SupportedCurves)
		}
		return nil, nil
	}}
	server.StartTLS()
	defer server.Close()
	check := func(err error) {
		t.Helper()
		require.Error(t, err)
		require.Equal(t, int32(1), hellos.Swap(0))
	}
	for _, policy := range []*sdk.RequestAdmissionConfig{nil, {MaxConcurrentRequests: 1}} {
		client, err := sdk.NewClient(sdk.Config{BaseURL: server.URL, RequestAdmission: policy})
		require.NoError(t, err)
		_, err = client.Antfly().ListTables(t.Context())
		check(err)
		_, err = client.Inference().ListModels(t.Context())
		check(err)
		client.Close()
		peer, err := admin.NewInternalClientWithAdmission(server.URL, nil, policy)
		require.NoError(t, err)
		check(peer.AddMetadataPeerContext(t.Context(), 1, "raft://node"))
		peer.Close()
		standby, err := admin.NewStandbyClientWithAdmission(server.URL, nil, policy)
		require.NoError(t, err)
		_, err = standby.PrimaryStatus(t.Context(), nil)
		check(err)
		standby.Close()
	}
	var empty *http.Client
	db, err := oapi.NewClient(server.URL, oapi.WithHTTPClient(empty))
	require.NoError(t, err)
	control, err := adminapi.NewClient(server.URL)
	require.NoError(t, err)
	search, err := query.NewClient(server.URL)
	require.NoError(t, err)
	for _, client := range []oapi.HttpRequestDoer{db.Client, control.Client, search.Client} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		check(err)
	}
}
