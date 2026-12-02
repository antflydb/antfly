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
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMicrosoftPublicOIDCVerifiesSignedMemberIdentity(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	credential := standaloneMicrosoftCredential()
	issuer := "https://login.microsoftonline.com/" + credential.TenantID + "/v2.0"
	nonce := strings.Repeat("n", 43)
	for _, scenario := range []string{"valid", "nonce", "audience", "issuer", "expired", "guest", "missing-member", "consumer", "signature", "foreign-keys"} {
		t.Run(scenario, func(t *testing.T) {
			claims := map[string]any{"iss": issuer, "aud": credential.ClientID, "sub": "subject", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "tid": credential.TenantID, "oid": credential.ObjectID, "acct": 0, "nonce": nonce}
			switch scenario {
			case "nonce":
				claims["nonce"] = "wrong"
			case "audience":
				claims["aud"] = "other-client"
			case "issuer":
				claims["iss"] = "https://evil.example"
			case "expired":
				claims["exp"] = time.Now().Add(-time.Hour).Unix()
			case "guest":
				claims["acct"] = 1
			case "missing-member":
				delete(claims, "acct")
			case "consumer":
				claims["tid"] = "9188040d-6c67-4c5b-b112-36a304b66dad"
			}
			payload, err := json.Marshal(claims)
			require.NoError(t, err)
			header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","kid":"fixture","typ":"JWT"}`))
			signed := header + "." + base64.RawURLEncoding.EncodeToString(payload)
			digest := sha256.Sum256([]byte(signed))
			signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
			require.NoError(t, err)
			if scenario == "signature" {
				signature[0] ^= 0xff
			}
			token := signed + "." + base64.RawURLEncoding.EncodeToString(signature)
			client := MicrosoftPublicClient{HTTPClient: &http.Client{Transport: microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, "login.microsoftonline.com", r.URL.Host)
				require.Empty(t, r.Header.Get("Authorization"))
				var body any
				if strings.HasSuffix(r.URL.Path, "/.well-known/openid-configuration") {
					keys := "https://login.microsoftonline.com/common/discovery/v2.0/keys"
					if scenario == "foreign-keys" {
						keys = "https://evil.example/keys"
					}
					body = map[string]any{"issuer": issuer, "authorization_endpoint": "https://login.microsoftonline.com/organizations/oauth2/v2.0/authorize", "token_endpoint": "https://login.microsoftonline.com/organizations/oauth2/v2.0/token", "jwks_uri": keys, "id_token_signing_alg_values_supported": []string{"RS256"}}
				} else if strings.HasSuffix(r.URL.Path, "/keys") {
					body = map[string]any{"keys": []any{map[string]any{"kty": "RSA", "use": "sig", "kid": "fixture", "alg": "RS256", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": "AQAB"}}}
				} else {
					t.Fatalf("unexpected metadata request %s", r.URL)
				}
				raw, err := json.Marshal(body)
				require.NoError(t, err)
				return microsoftTestResponse(200, string(raw)), nil
			})}}
			identity, err := client.VerifyIdentity(t.Context(), token, nonce, credential.ClientID)
			if scenario == "valid" {
				require.NoError(t, err)
				require.Equal(t, MicrosoftIdentity{TenantID: credential.TenantID, ObjectID: credential.ObjectID}, identity)
			} else {
				require.Error(t, err)
				require.Empty(t, identity)
			}
		})
	}
}
