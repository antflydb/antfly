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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources"
	"github.com/stretchr/testify/require"
)

type connectCredentialStore struct {
	records map[string]sources.MicrosoftCredential
	saves   int
	fail    bool
}

func (s *connectCredentialStore) Load(_ context.Context, ref string) (sources.MicrosoftCredential, error) {
	c, ok := s.records[ref]
	if !ok {
		return c, os.ErrNotExist
	}
	return c, nil
}
func (s *connectCredentialStore) CompareAndSwap(_ context.Context, ref string, expected int64, next sources.MicrosoftCredential) (bool, error) {
	if s.fail {
		return false, errors.New("keystore failed")
	}
	prior, ok := s.records[ref]
	if (!ok && expected != -1) || (ok && prior.Generation != expected) {
		return false, nil
	}
	s.records[ref] = next
	s.saves++
	return true, nil
}
func connectTestCredential() sources.MicrosoftCredential {
	return sources.MicrosoftCredential{Version: 1, ClientID: sources.DefaultMicrosoftSourceClientID, TenantID: "33333333-3333-4333-8333-333333333333", ObjectID: "44444444-4444-4444-8444-444444444444", AccessToken: "bearer-secret", RefreshToken: "refresh-secret", ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"Sites.Read.All"}, RequestedScopes: []string{"Sites.Read.All"}}
}

func TestConnectMicrosoftPersistsBeforeReportingAndPreservesProfile(t *testing.T) {
	for _, scenario := range []string{"print", "profile", "profile-changed", "keystore-fails", "device", "browser-unavailable", "denied", "no-browser", "reconnect", "onedrive-reconnect", "wrong-account"} {
		t.Run(scenario, func(t *testing.T) {
			var out, diagnostics bytes.Buffer
			store := &connectCredentialStore{records: map[string]sources.MicrosoftCredential{}, fail: scenario == "keystore-fails"}
			credential := connectTestCredential()
			path := filepath.Join(t.TempDir(), "sources.json")
			profile := sources.Profile{Version: 1, Endpoint: "http://localhost:8080/api/v1", Connections: map[string]sources.Connection{}, Sources: []sources.Source{{ID: "11111111-1111-4111-8111-111111111111", Alias: "docs", Connection: "work", Table: "knowledge", URL: "https://contoso.sharepoint.com/sites/research/Documents", Config: json.RawMessage(`{"large_number":9007199254740993}`), Permissions: &sources.Permissions{}}}}
			const existingRef = "55555555-5555-4555-8555-555555555555"
			if scenario == "reconnect" || scenario == "onedrive-reconnect" || scenario == "wrong-account" {
				if scenario == "onedrive-reconnect" {
					credential.RequestedScopes = []string{"Files.Read"}
					credential.Scopes = []string{"Files.Read"}
				}
				prior := credential
				prior.ClientID = "22222222-2222-4222-8222-222222222222"
				prior.Generation = 5
				store.records[existingRef] = prior
				profile.Connections["work"] = sources.Connection{Provider: sources.ProviderMicrosoft365, MicrosoftCredential: existingRef}
			}
			original, err := json.Marshal(profile)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, original, 0600))
			browserCalls, deviceCalls, opened := 0, 0, 0
			deps := microsoftConnectDependencies{store: store, open: func(string) error { opened++; return nil }}
			deps.browser = func(ctx context.Context, client, service string, open func(string) error) (sources.MicrosoftCredential, error) {
				browserCalls++
				if scenario == "onedrive-reconnect" {
					require.Equal(t, "onedrive", service)
				} else {
					require.Equal(t, "sharepoint", service)
				}
				if scenario == "browser-unavailable" {
					return sources.MicrosoftCredential{}, sources.ErrMicrosoftBrowserUnavailable
				}
				if scenario == "denied" {
					return sources.MicrosoftCredential{}, errors.New("sign-in denied")
				}
				require.NoError(t, open("https://login.microsoftonline.com/organizations/oauth2/v2.0/authorize?state=fixture"))
				if scenario == "profile-changed" {
					require.NoError(t, os.WriteFile(path, []byte(`{"version":1,"endpoint":"http://localhost:8080/api/v1","connections":{},"sources":[]}`), 0600))
				}
				credential.ClientID = client
				if scenario == "reconnect" {
					require.Equal(t, "22222222-2222-4222-8222-222222222222", client)
				}
				if scenario == "wrong-account" {
					credential.ObjectID = "66666666-6666-4666-8666-666666666666"
				}
				return credential, nil
			}
			deps.device = func(ctx context.Context, client, service string, show func(string, string) error) (sources.MicrosoftCredential, error) {
				deviceCalls++
				require.NoError(t, show("https://microsoft.com/devicelogin", "ABCD-EFGH"))
				return credential, nil
			}
			args := []string{"microsoft-365", "--connection", "work"}
			useProfile := scenario != "print" && scenario != "device" && scenario != "browser-unavailable"
			if useProfile {
				args = append(args, "--config", path)
			}
			if scenario == "device" {
				args = append(args, "--device-code")
			}
			if scenario == "no-browser" {
				args = append(args, "--no-browser")
			}
			err = connectMicrosoft(t.Context(), args, &out, &diagnostics, deps)
			if scenario == "denied" || scenario == "keystore-fails" || scenario == "wrong-account" {
				require.Error(t, err)
				require.Zero(t, store.saves)
				require.Empty(t, out.String())
				current, readErr := os.ReadFile(path)
				require.NoError(t, readErr)
				require.Equal(t, original, current)
				require.Zero(t, deviceCalls)
				return
			}
			if scenario == "profile-changed" {
				require.ErrorContains(t, err, "credential saved as")
				require.ErrorContains(t, err, "profile changed")
				require.Equal(t, 1, store.saves)
				current, readErr := os.ReadFile(path)
				require.NoError(t, readErr)
				require.NotContains(t, string(current), "large_number")
				return
			}
			require.NoError(t, err)
			require.Equal(t, 1, store.saves)
			if useProfile {
				updated, err := loadProfile(path)
				require.NoError(t, err)
				require.Contains(t, string(updated.Sources[0].Config), "9007199254740993")
				connection := updated.Connections["work"]
				require.NotEmpty(t, connection.MicrosoftCredential)
				require.Equal(t, sources.ProviderMicrosoft365, connection.Provider)
				if scenario == "onedrive-reconnect" {
					require.Equal(t, []string{"onedrive"}, connection.Services)
				} else {
					require.Equal(t, []string{"onedrive", "sharepoint"}, connection.Services)
				}
				if scenario == "reconnect" {
					require.Equal(t, existingRef, connection.MicrosoftCredential)
					require.Equal(t, int64(6), store.records[existingRef].Generation)
				}
				info, err := os.Stat(path)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0600), info.Mode().Perm())
			} else {
				var connection sources.Connection
				require.NoError(t, json.Unmarshal(out.Bytes(), &connection))
				require.NotEmpty(t, connection.MicrosoftCredential)
			}
			if scenario == "device" {
				require.Zero(t, browserCalls)
				require.Equal(t, 1, deviceCalls)
			} else {
				require.Equal(t, 1, browserCalls)
			}
			if scenario == "browser-unavailable" {
				require.Equal(t, 1, deviceCalls)
			}
			if scenario == "no-browser" {
				require.Zero(t, opened)
				require.Zero(t, deviceCalls)
			}
			require.NotContains(t, out.String()+diagnostics.String(), "bearer-secret")
			require.NotContains(t, out.String()+diagnostics.String(), "refresh-secret")
		})
	}
}

func TestConnectMicrosoftRejectsInvalidSetupBeforeSignIn(t *testing.T) {
	for _, args := range [][]string{{}, {"google"}, {"microsoft-365", "--connection", "bad/name"}, {"microsoft-365", "--service", "mail"}, {"microsoft-365", "--device-code", "--no-browser"}} {
		deps := microsoftConnectDependencies{browser: func(context.Context, string, string, func(string) error) (sources.MicrosoftCredential, error) {
			t.Fatal("invalid arguments reached sign-in")
			return sources.MicrosoftCredential{}, nil
		}}
		var output bytes.Buffer
		require.Error(t, connectMicrosoft(t.Context(), args, &output, &output, deps))
		require.False(t, strings.Contains(output.String(), "bearer-secret"))
	}
}
