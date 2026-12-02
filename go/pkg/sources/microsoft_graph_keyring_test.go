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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
)

func TestMicrosoftGraphKeyringPersistsSmallIsolatedKeys(t *testing.T) {
	keyring.MockInit()
	source := Source{ID: "source"}
	key, err := OSMicrosoftGraphKey(t.Context(), source)
	require.NoError(t, err)
	require.Len(t, key, 32)
	repeated, err := OSMicrosoftGraphKey(t.Context(), source)
	require.NoError(t, err)
	require.Equal(t, key, repeated)
	other, err := OSMicrosoftGraphKey(t.Context(), Source{ID: "other"})
	require.NoError(t, err)
	require.NotEqual(t, key, other)
	raw, err := keyring.Get(microsoftGraphKeyService, microsoftGraphHash([]byte(source.ID)))
	require.NoError(t, err)
	require.Len(t, raw, 43)
	require.NoError(t, keyring.Set(microsoftGraphKeyService, microsoftGraphHash([]byte(source.ID)), "invalid-key"))
	_, err = OSMicrosoftGraphKey(t.Context(), source)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	raw, err = keyring.Get(microsoftGraphKeyService, microsoftGraphHash([]byte(source.ID)))
	require.NoError(t, err)
	require.Equal(t, "invalid-key", raw, "corrupt keys are never silently replaced")
	keyring.MockInitWithError(errors.New("PRIVATE_BACKEND_ERROR"))
	_, err = OSMicrosoftGraphKey(t.Context(), source)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	require.NotContains(t, err.Error(), "PRIVATE_")
	keyring.MockInit()
}
