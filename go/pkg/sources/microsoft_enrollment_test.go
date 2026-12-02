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
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func microsoftEnrollmentFixture(t *testing.T, token func(*http.Request) any) (MicrosoftPublicClient, func(string) string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	credential := standaloneMicrosoftCredential()
	issuer := "https://login.microsoftonline.com/" + credential.TenantID + "/v2.0"
	sign := func(nonce string) string {
		claims := map[string]any{"iss": issuer, "aud": credential.ClientID, "sub": "subject", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "tid": credential.TenantID, "oid": credential.ObjectID, "acct": 0}
		if nonce != "" {
			claims["nonce"] = nonce
		}
		payload, err := json.Marshal(claims)
		require.NoError(t, err)
		signed := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","kid":"fixture"}`)) + "." + base64.RawURLEncoding.EncodeToString(payload)
		digest := sha256.Sum256([]byte(signed))
		signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
		require.NoError(t, err)
		return signed + "." + base64.RawURLEncoding.EncodeToString(signature)
	}
	client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
		require.Equal(t, "https", r.URL.Scheme)
		require.Equal(t, "login.microsoftonline.com", r.URL.Host)
		var body any
		if strings.HasSuffix(r.URL.Path, "/.well-known/openid-configuration") {
			body = map[string]any{"issuer": issuer, "authorization_endpoint": "https://login.microsoftonline.com/organizations/oauth2/v2.0/authorize", "token_endpoint": "https://login.microsoftonline.com/organizations/oauth2/v2.0/token", "jwks_uri": "https://login.microsoftonline.com/common/discovery/v2.0/keys", "id_token_signing_alg_values_supported": []string{"RS256"}}
		} else if strings.HasSuffix(r.URL.Path, "/keys") {
			body = map[string]any{"keys": []any{map[string]any{"kty": "RSA", "use": "sig", "kid": "fixture", "alg": "RS256", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": "AQAB"}}}
		} else {
			require.NoError(t, r.ParseForm())
			body = token(r)
		}
		status := 200
		if object, ok := body.(map[string]any); ok && object["error"] != nil {
			status = 400
			if override, ok := object["_status"].(int); ok {
				status = override
			}
		}
		raw, err := json.Marshal(body)
		require.NoError(t, err)
		return microsoftTestResponse(status, string(raw)), nil
	})}}
	return client, sign
}

func TestMicrosoftBrowserPKCEStateReplayAndSignedEnrollment(t *testing.T) {
	for _, scenario := range []string{"success", "denied", "wrong-nonce", "open-failed"} {
		t.Run(scenario, func(t *testing.T) {
			var challenge, nonce, redirect string
			tokens := 0
			var sign func(string) string
			client, signed := microsoftEnrollmentFixture(t, func(r *http.Request) any {
				tokens++
				require.Equal(t, "authorization_code", r.Form.Get("grant_type"))
				require.Empty(t, r.Form.Get("client_secret"))
				require.Equal(t, "private-code", r.Form.Get("code"))
				require.Equal(t, redirect, r.Form.Get("redirect_uri"))
				hash := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
				require.Equal(t, challenge, base64.RawURLEncoding.EncodeToString(hash[:]))
				if scenario == "wrong-nonce" {
					nonce = strings.Repeat("x", 43)
				}
				return map[string]any{"access_token": "private-bearer", "refresh_token": "private-refresh", "id_token": sign(nonce), "expires_in": 3600, "token_type": "Bearer", "scope": "openid Sites.Read.All"}
			})
			sign = signed
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			credential, err := client.AuthorizeBrowser(ctx, standaloneMicrosoftCredential().ClientID, "sharepoint", func(raw string) error {
				if scenario == "open-failed" {
					return errors.New("launcher failed")
				}
				authorization, err := url.Parse(raw)
				require.NoError(t, err)
				require.Equal(t, "login.microsoftonline.com", authorization.Host)
				require.Equal(t, "S256", authorization.Query().Get("code_challenge_method"))
				require.Equal(t, "openid profile offline_access Sites.Read.All", authorization.Query().Get("scope"))
				challenge = authorization.Query().Get("code_challenge")
				nonce = authorization.Query().Get("nonce")
				redirect = authorization.Query().Get("redirect_uri")
				callback, err := url.Parse(redirect)
				require.NoError(t, err)
				require.Equal(t, "localhost", callback.Hostname())
				local := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: time.Second}
				defer local.CloseIdleConnections()
				get := func(query url.Values, want int) {
					callback.RawQuery = query.Encode()
					response, err := local.Get(callback.String())
					require.NoError(t, err)
					defer response.Body.Close()
					require.Equal(t, want, response.StatusCode)
					body, err := io.ReadAll(response.Body)
					require.NoError(t, err)
					require.NotContains(t, string(body), "private-code")
					require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
				}
				get(url.Values{"state": {"wrong"}, "code": {"private-code"}}, 400)
				state := authorization.Query().Get("state")
				get(url.Values{"state": {state, state}, "code": {"private-code"}}, 400)
				query := url.Values{"state": {state}, "code": {"private-code"}}
				if scenario == "denied" {
					query.Del("code")
					query.Set("error", "access_denied")
					query.Set("error_description", "unchecked-private-provider-message")
				}
				get(query, 200)
				get(query, 409)
				return nil
			})
			if scenario == "success" {
				require.NoError(t, err)
				require.Equal(t, "private-bearer", credential.AccessToken)
				require.Equal(t, "private-refresh", credential.RefreshToken)
				require.Equal(t, standaloneMicrosoftCredential().ObjectID, credential.ObjectID)
			} else {
				require.Error(t, err)
				require.Empty(t, credential.AccessToken)
				require.NotContains(t, err.Error(), "unchecked-private")
			}
			if scenario == "denied" || scenario == "open-failed" {
				require.Zero(t, tokens)
			} else {
				require.Equal(t, 1, tokens)
			}
		})
	}
}

func TestMicrosoftDevicePollingAndDeniedPolicy(t *testing.T) {
	for _, scenario := range []string{"success", "denied", "expired", "foreign-url", "unsafe-code", "cancelled", "throttled-pending"} {
		t.Run(scenario, func(t *testing.T) {
			polls, shown := 0, 0
			var sign func(string) string
			client, signed := microsoftEnrollmentFixture(t, func(r *http.Request) any {
				if strings.HasSuffix(r.URL.Path, "/devicecode") {
					require.Equal(t, "openid profile offline_access Files.Read", r.Form.Get("scope"))
					uri, code := "https://microsoft.com/devicelogin", "ABCD-EFGH"
					if scenario == "foreign-url" {
						uri = "https://evil.example/steal"
					}
					if scenario == "unsafe-code" {
						code = "ABCD\x1b[2J"
					}
					return map[string]any{"device_code": "private-device", "user_code": code, "verification_uri": uri, "expires_in": 900, "interval": 5, "message": "unchecked-private-instructions"}
				}
				polls++
				if scenario == "throttled-pending" {
					return map[string]any{"error": "authorization_pending", "_status": 429}
				}
				require.Equal(t, "urn:ietf:params:oauth:grant-type:device_code", r.Form.Get("grant_type"))
				require.Equal(t, "private-device", r.Form.Get("device_code"))
				require.Empty(t, r.Form.Get("client_secret"))
				if scenario == "denied" {
					return map[string]any{"error": "access_denied"}
				}
				if scenario == "expired" {
					return map[string]any{"error": "expired_token"}
				}
				if polls == 1 {
					return map[string]any{"error": "authorization_pending"}
				}
				if polls == 2 {
					return map[string]any{"error": "slow_down"}
				}
				return map[string]any{"access_token": "private-bearer", "refresh_token": "private-refresh", "id_token": sign(""), "expires_in": 3600, "token_type": "Bearer", "scope": "openid Files.Read"}
			})
			sign = signed
			var waits []time.Duration
			credential, err := client.authorizeDevice(t.Context(), standaloneMicrosoftCredential().ClientID, "onedrive", func(uri, code string) error {
				shown++
				require.Equal(t, "https://microsoft.com/devicelogin", uri)
				require.Equal(t, "ABCD-EFGH", code)
				return nil
			}, func(ctx context.Context, delay time.Duration) error {
				waits = append(waits, delay)
				if scenario == "cancelled" {
					return context.Canceled
				}
				return nil
			})
			if scenario == "success" {
				require.NoError(t, err)
				require.Equal(t, "private-bearer", credential.AccessToken)
				require.Equal(t, []time.Duration{5 * time.Second, 5 * time.Second, 10 * time.Second}, waits)
			} else {
				require.Error(t, err)
				require.Empty(t, credential.AccessToken)
				if scenario == "denied" {
					require.ErrorContains(t, err, "device-code policy")
				}
				if scenario == "throttled-pending" {
					var provider *ProviderHTTPError
					require.ErrorAs(t, err, &provider)
					require.Equal(t, 429, provider.Status)
					require.Equal(t, 1, polls)
				}
			}
			if scenario == "foreign-url" || scenario == "unsafe-code" {
				require.Zero(t, shown)
				require.Zero(t, polls)
			} else {
				require.Equal(t, 1, shown)
			}
		})
	}
}

func TestMicrosoftEnrollmentSaveReconnectAndFailure(t *testing.T) {
	store := &memoryMicrosoftCredentials{value: standaloneMicrosoftCredential()}
	credential := standaloneMicrosoftCredential()
	credential.AccessToken = "interactive-new"
	credential.ExpiresAt = time.Now().Add(time.Hour)
	ref, err := SaveMicrosoftCredential(t.Context(), store, microsoftTestCredentialRef, credential)
	require.NoError(t, err)
	require.Equal(t, microsoftTestCredentialRef, ref)
	require.Equal(t, int64(1), store.value.Generation)
	credential.ObjectID = "55555555-5555-4555-8555-555555555555"
	ref, err = SaveMicrosoftCredential(t.Context(), store, microsoftTestCredentialRef, credential)
	require.ErrorContains(t, err, "account differs")
	require.Empty(t, ref)
	credential = standaloneMicrosoftCredential()
	store.saveError = true
	ref, err = SaveMicrosoftCredential(t.Context(), store, microsoftTestCredentialRef, credential)
	require.Error(t, err)
	require.Empty(t, ref)
	// An absent store must explicitly support atomic generation -1 creation.
	store.saveError = false
	store.value.Generation = -1
	ref, err = SaveMicrosoftCredential(t.Context(), store, "", credential)
	require.NoError(t, err)
	require.True(t, microsoftCredentialGUID(ref))
	require.Equal(t, int64(0), store.value.Generation)
}
