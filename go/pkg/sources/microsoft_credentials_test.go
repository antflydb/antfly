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
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
)

const microsoftTestCredentialRef = "11111111-1111-4111-8111-111111111111"

func standaloneMicrosoftCredential() MicrosoftCredential {
	return MicrosoftCredential{Version: 1, Generation: 0, ClientID: "22222222-2222-4222-8222-222222222222", TenantID: "33333333-3333-4333-8333-333333333333", ObjectID: "44444444-4444-4444-8444-444444444444", AccessToken: "old-bearer-secret", RefreshToken: "old-refresh-secret", ExpiresAt: time.Now().Add(-time.Minute), Scopes: []string{"Sites.Read.All"}}
}

type memoryMicrosoftCredentials struct {
	mu        sync.Mutex
	value     MicrosoftCredential
	saveError bool
}

func (s *memoryMicrosoftCredentials) Load(ctx context.Context, _ string) (MicrosoftCredential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return MicrosoftCredential{}, err
	}
	return s.value, nil
}
func (s *memoryMicrosoftCredentials) CompareAndSwap(_ context.Context, _ string, expected int64, next MicrosoftCredential) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saveError {
		return false, errors.New("secret store failure")
	}
	if s.value.Generation != expected {
		return false, nil
	}
	s.value = next
	return true, nil
}

func TestMicrosoftStandaloneRefreshPersistsRotationAndFencesRaces(t *testing.T) {
	for _, scenario := range []string{"refresh", "cached", "missing-scope", "save-fails", "refresh-denied", "late-refresh", "account-replaced", "no-rotation", "audit-refresh", "audit-late-refresh", "rotated-grant-denied"} {
		t.Run(scenario, func(t *testing.T) {
			store := &memoryMicrosoftCredentials{value: standaloneMicrosoftCredential(), saveError: scenario == "save-fails"}
			if scenario == "cached" || scenario == "audit-refresh" || scenario == "audit-late-refresh" {
				store.value.ExpiresAt = time.Now().Add(time.Hour)
			}
			requests := 0
			client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				requests++
				require.Equal(t, "login.microsoftonline.com", r.URL.Host)
				require.Equal(t, "/"+store.value.TenantID+"/oauth2/v2.0/token", r.URL.Path)
				require.NoError(t, r.ParseForm())
				require.Equal(t, "refresh_token", r.Form.Get("grant_type"))
				require.Equal(t, "old-refresh-secret", r.Form.Get("refresh_token"))
				require.Equal(t, "openid profile offline_access Sites.Read.All", r.Form.Get("scope"))
				require.Empty(t, r.Form.Get("client_secret"))
				require.Empty(t, r.Header.Get("Authorization"))
				if scenario == "refresh-denied" {
					return microsoftTestResponse(400, `{"error":"invalid_grant","error_description":"secret-token-url"}`), nil
				}
				if scenario == "late-refresh" || scenario == "audit-late-refresh" || scenario == "rotated-grant-denied" {
					store.mu.Lock()
					store.value.Generation++
					store.value.AccessToken = "winning-bearer"
					store.value.RefreshToken = "winning-refresh"
					store.value.ExpiresAt = time.Now().Add(time.Hour)
					store.mu.Unlock()
					if scenario == "rotated-grant-denied" {
						return microsoftTestResponse(400, `{"error":"invalid_grant"}`), nil
					}
				}
				body := map[string]any{"access_token": "new-bearer-secret", "refresh_token": "new-refresh-secret", "token_type": "Bearer", "expires_in": 3600, "scope": "openid https://graph.microsoft.com/Sites.Read.All"}
				if scenario == "missing-scope" {
					delete(body, "scope")
				}
				if scenario == "no-rotation" {
					delete(body, "refresh_token")
				}
				raw, _ := json.Marshal(body)
				return microsoftTestResponse(200, string(raw)), nil
			})}}
			connector, err := NewMicrosoftCredentialConnector(t.Context(), microsoftTestCredentialRef, store, client)
			require.NoError(t, err)
			if scenario == "account-replaced" {
				store.value.ObjectID = "55555555-5555-4555-8555-555555555555"
			}
			snapshotCtx := t.Context()
			if scenario == "audit-refresh" || scenario == "audit-late-refresh" {
				snapshotCtx = microsoftAuditContext(snapshotCtx)
			}
			snapshot, err := connector.AccessTokenSnapshot(snapshotCtx)
			switch scenario {
			case "missing-scope":
				require.Error(t, err)
				require.Empty(t, snapshot.Bearer)
				require.Equal(t, "new-refresh-secret", store.value.RefreshToken)
				require.Empty(t, store.value.Scopes)
				require.Contains(t, store.value.RequestedScopes, "Sites.Read.All")
			case "save-fails":
				require.ErrorContains(t, err, "could not be saved")
				require.Empty(t, snapshot.Bearer)
				require.Equal(t, int64(0), store.value.Generation)
			case "refresh-denied":
				var denial *ProviderHTTPError
				require.ErrorAs(t, err, &denial)
				require.Equal(t, 401, denial.Status)
				require.NotContains(t, err.Error(), "secret-token-url")
				require.Equal(t, int64(0), store.value.Generation)
			case "account-replaced":
				require.ErrorContains(t, err, "identity changed")
				require.Zero(t, requests)
			case "late-refresh", "audit-late-refresh", "rotated-grant-denied":
				require.NoError(t, err)
				require.Equal(t, "winning-bearer", snapshot.Bearer)
				require.Equal(t, "winning-refresh", store.value.RefreshToken)
				require.Equal(t, 1, requests, "losing audit refresh must accept the newer winning generation")
			case "cached":
				require.NoError(t, err)
				require.Equal(t, "old-bearer-secret", snapshot.Bearer)
				require.Zero(t, requests)
			default:
				require.NoError(t, err)
				require.Equal(t, "new-bearer-secret", snapshot.Bearer)
				require.Equal(t, int64(1), snapshot.CredentialGeneration)
				require.Equal(t, int64(1), store.value.Generation)
				if scenario == "no-rotation" {
					require.Equal(t, "old-refresh-secret", store.value.RefreshToken)
				} else {
					require.Equal(t, "new-refresh-secret", store.value.RefreshToken)
				}
			}
			raw, err := json.Marshal(snapshot)
			require.NoError(t, err)
			require.NotContains(t, string(raw), "bearer")
			require.NotContains(t, fmt.Sprintf("%+v %#v", store.value, store.value), "secret")
		})
	}
}

func TestMicrosoftOSKeystoreCASAndFactory(t *testing.T) {
	keyring.MockInit()

	store := OSMicrosoftCredentialStore{directory: t.TempDir(), lockDirectory: t.TempDir()}
	credential := standaloneMicrosoftCredential()
	credential.ExpiresAt = time.Now().Add(time.Hour).UTC()
	ok, err := store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, -1, credential)
	require.NoError(t, err)
	require.True(t, ok)
	loaded, err := store.Load(t.Context(), microsoftTestCredentialRef)
	require.NoError(t, err)
	require.Equal(t, credential, loaded)
	connector, err := credentialFactory(nil, store)(t.Context(), Connection{Provider: ProviderMicrosoft365, MicrosoftCredential: microsoftTestCredentialRef})
	require.NoError(t, err)
	snapshot, err := connector.(*CollaborationConnector).AccessTokenSnapshot(t.Context())
	require.NoError(t, err)
	require.Equal(t, credential.AccessToken, snapshot.Bearer)
	_, err = EnvironmentFactory(t.Context(), Connection{Provider: ProviderMicrosoft365, MicrosoftCredential: microsoftTestCredentialRef, TokenEnv: "TOKEN"})
	require.ErrorContains(t, err, "not environment tokens")
	credential.Generation++
	credential.AccessToken = "rotated"
	ok, err = store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, 0, credential)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, 0, credential)
	require.NoError(t, err)
	require.False(t, ok)
	credential.Generation++
	credential.ObjectID = "55555555-5555-4555-8555-555555555555"
	ok, err = store.CompareAndSwap(t.Context(), microsoftTestCredentialRef, 1, credential)
	require.ErrorContains(t, err, "identity replacement")
	require.False(t, ok)
	keyring.MockInitWithError(errors.New("locked backend secret"))
	_, err = store.Load(t.Context(), microsoftTestCredentialRef)
	require.ErrorContains(t, err, "unavailable or locked")
	require.NotContains(t, err.Error(), "backend secret")
	keyring.MockInit()
	_, err = store.Load(t.Context(), microsoftTestCredentialRef)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestMicrosoftPublicTokenEndpointDoesNotFollowRedirects(t *testing.T) {
	requests := 0
	client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		requests++
		response := microsoftTestResponse(302, `{}`)
		response.Header.Set("Location", "https://evil.example/steal")
		return response, nil
	})}}
	_, err := client.token(t.Context(), "organizations", map[string][]string{"grant_type": {"refresh_token"}, "refresh_token": {"secret"}})
	require.Error(t, err)
	require.Equal(t, 1, requests)
	for _, raw := range []string{"https://evil.example/token", "../escape", "consumers"} {
		_, err := client.token(t.Context(), raw, nil)
		require.Error(t, err)
	}
	require.Equal(t, 1, requests)
	require.NotContains(t, strings.ToLower(err.Error()), "secret")
}

func TestViewerMicrosoftRefreshCooldown(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		headers    []string
		body       string
		stalled    bool
		wantStatus int
		delay      int
	}{
		{"throttle", 429, []string{"60"}, "proxy diagnostics", false, 429, 60},
		{"outage", 503, []string{"60"}, `{"error":"temporarily_unavailable"}`, false, 503, 60},
		{"absent", 429, nil, "", false, 429, 0},
		{"exponent", 429, []string{"1e2"}, "", false, 429, 0},
		{"duplicate", 429, []string{"60", "90"}, "", false, 429, 0},
		{"excessive", 503, []string{"86401"}, "", false, 503, 0},
		{"revoked", 429, []string{"60"}, `{"error":"invalid_grant"}`, false, 401, 0},
		{"denied", 503, []string{"60"}, `{"error":"access_denied"}`, false, 403, 0},
		{"stalled-throttle", 429, []string{"60"}, "", true, 429, 60},
		{"stalled-outage", 503, []string{"60"}, "", true, 503, 60},
		{"partial", 503, []string{"60"}, `{"error":"access_denied"}`, true, 503, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				store := &memoryMicrosoftCredentials{value: standaloneMicrosoftCredential()}
				calls := 0
				client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					resp := microsoftTestResponse(tc.status, tc.body)
					resp.Header["Retry-After"] = tc.headers
					if tc.stalled {
						resp.Body = io.NopCloser(io.MultiReader(strings.NewReader(tc.body), stalledPublisherBody{r.Context()}))
					}
					return resp, nil
				})}}
				c, err := NewMicrosoftCredentialConnector(ctx, microsoftTestCredentialRef, store, client)
				require.NoError(t, err)
				check := c.DriveViewer(CollaborationConfig{Resource: "drive", DriveID: "drive"})
				allowed, err := check(ctx, []ViewerItem{{Provider: c.ProviderName, FileID: "file", DriveID: "drive", Revision: "1", ContentRevision: "v1", ETag: "etag"}})
				require.Nil(t, allowed)
				require.NoError(t, ctx.Err())
				require.Equal(t, 1, calls)
				var provider *ProviderHTTPError
				require.ErrorAs(t, err, &provider)
				require.Equal(t, tc.wantStatus, provider.Status)
				code := "unavailable"
				if tc.wantStatus == 429 {
					code = "throttled"
				}
				require.Equal(t, &SearchFailure{Code: code, RetryAfter: tc.delay}, indexedFailure(ctx, "viewer_check", err))
			})
		})
	}
}

func TestMicrosoftPublicTokenThrottleKeepsRetryDeadlineWithoutJSON(t *testing.T) {
	client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		response := microsoftTestResponse(429, "provider proxy unavailable")
		response.Header.Set("Retry-After", "600")
		return response, nil
	})}}
	_, err := client.token(t.Context(), "organizations", nil)
	var provider *ProviderHTTPError
	require.ErrorAs(t, err, &provider)
	require.Equal(t, 429, provider.Status)
	require.InDelta(t, time.Now().Add(10*time.Minute).Unix(), provider.RetryAt.Unix(), 2)
	require.NotContains(t, err.Error(), "provider proxy")
}

func TestMicrosoftStandaloneAuditRefreshRejectsRevokedConsentBeforeBearerExpiry(t *testing.T) {
	store := &memoryMicrosoftCredentials{value: standaloneMicrosoftCredential()}
	store.value.ExpiresAt = time.Now().Add(time.Hour)
	requests := 0
	client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		requests++
		return microsoftTestResponse(400, `{"error":"invalid_grant"}`), nil
	})}}
	connector, err := NewMicrosoftCredentialConnector(t.Context(), microsoftTestCredentialRef, store, client)
	require.NoError(t, err)
	snapshot, err := connector.AccessTokenSnapshot(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, snapshot.Bearer)
	require.Zero(t, requests, "ordinary reads keep the token cache")
	snapshot, err = connector.AccessTokenSnapshot(microsoftAuditContext(t.Context()))
	require.Error(t, err)
	require.True(t, microsoftConfirmedDenial(err))
	require.Empty(t, snapshot.Bearer)
	require.Equal(t, 1, requests, "audit must consult the provider before renewing authority")
}
