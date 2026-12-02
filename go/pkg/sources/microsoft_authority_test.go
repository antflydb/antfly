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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestM365InconclusiveScopeFailsClosed(t *testing.T) {
	valid := func() TokenSnapshot {
		return TokenSnapshot{Bearer: "secret-bearer", Expiry: time.Now().Add(time.Hour), GrantedScopes: []string{"Sites.Read.All"}, TenantID: "tenant", ObjectID: "user", CredentialGeneration: 1}
	}
	cases := map[string]func(*TokenSnapshot){
		"missing-scopes":     func(s *TokenSnapshot) { s.GrantedScopes = nil },
		"partial-grant":      func(s *TokenSnapshot) { s.GrantedScopes = []string{"openid", "profile"} },
		"scope-case":         func(s *TokenSnapshot) { s.GrantedScopes = []string{"sites.read.all"} },
		"expired":            func(s *TokenSnapshot) { s.Expiry = time.Now().Add(-time.Second) },
		"missing-expiry":     func(s *TokenSnapshot) { s.Expiry = time.Time{} },
		"no-bearer":          func(s *TokenSnapshot) { s.Bearer = "" },
		"wrong-tenant":       func(s *TokenSnapshot) { s.TenantID = "other" },
		"wrong-user":         func(s *TokenSnapshot) { s.ObjectID = "other" },
		"invalid-generation": func(s *TokenSnapshot) { s.CredentialGeneration = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			snapshot := valid()
			mutate(&snapshot)
			c := &CollaborationConnector{MicrosoftTenantID: "tenant", MicrosoftObjectID: "user", AccessTokenSnapshot: func(context.Context) (TokenSnapshot, error) { return snapshot, nil }}
			got, err := c.microsoftSnapshot(t.Context(), false)
			require.Error(t, err)
			require.Empty(t, got.Bearer)
			require.NotContains(t, err.Error(), "secret-bearer")
		})
	}
	for _, scope := range []string{"Sites.Read.All", "Files.Read", "https://graph.microsoft.com/Files.Read"} {
		snapshot := valid()
		snapshot.GrantedScopes = []string{scope}
		c := &CollaborationConnector{MicrosoftTenantID: "tenant", MicrosoftObjectID: "user", AccessTokenSnapshot: func(context.Context) (TokenSnapshot, error) { return snapshot, nil }}
		got, err := c.microsoftSnapshot(t.Context(), false)
		require.NoError(t, err)
		require.Equal(t, snapshot, got)
		got.GrantedScopes[0] = "mutated"
		require.Equal(t, scope, snapshot.GrantedScopes[0])
	}
}

func TestM365AuthorityCannotFallBackToBareToken(t *testing.T) {
	c := &CollaborationConnector{AccessToken: func(context.Context) (string, error) { return "secret", nil }}
	_, err := c.microsoftSnapshot(t.Context(), false)
	require.Error(t, err)
	c.MicrosoftTenantID = "tenant"
	c.MicrosoftObjectID = "user"
	c.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) {
		return TokenSnapshot{}, errors.New("secret provider response")
	}
	_, err = c.microsoftSnapshot(t.Context(), false)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret")
}

func TestM365SnapshotBearerNeverSerialized(t *testing.T) {
	data, err := json.Marshal(TokenSnapshot{Bearer: "secret-bearer"})
	require.NoError(t, err)
	require.NotContains(t, string(data), "secret-bearer")
}

func TestM365OneDriveGrantCannotAuthorizeSharePoint(t *testing.T) {
	c := &CollaborationConnector{MicrosoftTenantID: "tenant", MicrosoftObjectID: "user", AccessTokenSnapshot: func(context.Context) (TokenSnapshot, error) {
		return TokenSnapshot{Bearer: "secret", Expiry: time.Now().Add(time.Hour), GrantedScopes: []string{"Files.Read"}, TenantID: "tenant", ObjectID: "user"}, nil
	}}
	_, err := c.microsoftSnapshot(t.Context(), true)
	require.Error(t, err)
	_, err = c.microsoftSnapshot(t.Context(), false)
	require.NoError(t, err)
}

func TestM365MalformedScopeEvidenceDoesNotRenewAuthority(t *testing.T) {
	for _, scope := range []string{"", "bad scope", "bad\nvalue", `bad"value`, `bad\value`} {
		c := &CollaborationConnector{MicrosoftTenantID: "tenant", MicrosoftObjectID: "user", AccessTokenSnapshot: func(context.Context) (TokenSnapshot, error) {
			return TokenSnapshot{Bearer: "secret", Expiry: time.Now().Add(time.Hour), GrantedScopes: []string{"Sites.Read.All", scope}, TenantID: "tenant", ObjectID: "user"}, nil
		}}
		_, err := c.microsoftSnapshot(t.Context(), true)
		require.Error(t, err)
	}
}

func TestM365SnapshotPreservesSafeFailureSemantics(t *testing.T) {
	for _, status := range []int{401, 403, 429, 500, 502, 503, 504} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			retryAt := time.Now().Add(time.Minute)
			c := &CollaborationConnector{MicrosoftTenantID: "tenant", MicrosoftObjectID: "user", AccessTokenSnapshot: func(context.Context) (TokenSnapshot, error) {
				return TokenSnapshot{}, fmt.Errorf("secret wrapper: %w", &ProviderHTTPError{Provider: "secret provider", Status: status, Code: "secret token", RetryAt: retryAt})
			}}
			_, err := c.microsoftSnapshot(t.Context(), true)
			var classified *ProviderHTTPError
			require.ErrorAs(t, err, &classified)
			require.Equal(t, status, classified.Status)
			require.Equal(t, ProviderMicrosoft365, classified.Provider)
			require.Equal(t, retryAt, classified.RetryAt)
			require.NotContains(t, err.Error(), "secret")
		})
	}
}
