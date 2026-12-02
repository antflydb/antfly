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

//go:build microsoft_native_keyring

// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

package sources

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
)

// Run only this test in a fresh process: other credential tests intentionally
// replace the library's backend with its mock. No existing keychain item is read.
func TestMicrosoftNativeKeyringQualification(t *testing.T) {
	if os.Getenv("ANTFLY_TEST_NATIVE_MICROSOFT_KEYSTORE") != "1" {
		t.Skip("explicit native-keychain opt-in required")
	}
	if runtime.GOOS != "darwin" {
		t.Skip("this qualification run targets macOS")
	}
	store := OSMicrosoftCredentialStore{directory: t.TempDir(), lockDirectory: t.TempDir(), service: microsoftKeyringService + ".native-qualification"}
	ref := uuid.NewString()
	report := map[string]any{"status": "started", "os": runtime.GOOS, "arch": runtime.GOARCH, "go": runtime.Version(), "service": store.serviceName(), "reference": ref, "synthetic": true}
	writeReport := func() {
		if path := os.Getenv("ANTFLY_NATIVE_KEYSTORE_REPORT"); path != "" {
			raw, err := json.MarshalIndent(report, "", "  ")
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, raw, 0600))
		}
	}
	writeReport()
	t.Cleanup(func() {
		err := store.Delete(context.Background(), ref)
		if err != nil {
			report["status"] = "failed"
			report["cleanup_error"] = err.Error()
			writeReport()
			t.Error(err)
			return
		}
		_, err = keyring.Get(store.serviceName(), ref)
		if err != keyring.ErrNotFound {
			report["status"] = "failed"
			writeReport()
			t.Error("synthetic keychain item cleanup not confirmed")
			return
		}
		report["cleanup_verified"] = true
		if t.Failed() {
			report["status"] = "failed"
		} else {
			report["status"] = "passed"
		}
		writeReport()
	})
	credential := standaloneMicrosoftCredential()
	credential.AccessToken = strings.Repeat("synthetic-access-", 1024)
	credential.RefreshToken = strings.Repeat("synthetic-refresh-", 2048)
	serialized, err := json.Marshal(credential)
	require.NoError(t, err)
	report["record_bytes"] = len(serialized)
	ok, err := store.CompareAndSwap(t.Context(), ref, -1, credential)
	require.NoError(t, err)
	require.True(t, ok)
	report["create_verified"] = true
	loaded, err := store.Load(t.Context(), ref)
	require.NoError(t, err)
	require.Equal(t, credential.AccessToken, loaded.AccessToken)
	require.Equal(t, credential.RefreshToken, loaded.RefreshToken)
	report["read_verified"] = true
	key, err := keyring.Get(store.serviceName(), ref)
	require.NoError(t, err)
	report["keyring_value_bytes"] = len(key)
	credential.Generation++
	ok, err = store.CompareAndSwap(t.Context(), ref, 0, credential)
	require.NoError(t, err)
	require.True(t, ok)
	report["update_verified"] = true
	ok, err = store.CompareAndSwap(t.Context(), ref, 0, credential)
	require.NoError(t, err)
	require.False(t, ok)
	report["stale_cas_rejected"] = true
	report["status"] = "checks_passed"
	writeReport()
}
