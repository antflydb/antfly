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
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"

	"github.com/zalando/go-keyring"
)

const microsoftGraphKeyService = "antfly-source.microsoft-graph.v1"

// OSMicrosoftGraphKey supplies a stable graph-encryption key from the native
// keystore. Only the 43-character encoded key enters the keyring; no graph or
// provider cursor is stored there. Source/account/destination isolation is also
// enforced by authenticated graph scope, independently of key reuse.
func OSMicrosoftGraphKey(ctx context.Context, source Source) ([]byte, error) {
	if !microsoftID(source.ID) {
		return nil, errMicrosoftGraphState
	}
	ref := microsoftGraphHash([]byte(source.ID))
	lockStore := OSMicrosoftCredentialStore{service: microsoftGraphKeyService}
	unlock, err := lockStore.lock(ctx, ref)
	if err != nil {
		return nil, errMicrosoftGraphState
	}
	defer unlock()
	decode := func(raw string) ([]byte, error) {
		key, err := base64.RawStdEncoding.DecodeString(raw)
		if err != nil || len(key) != 32 {
			return nil, errMicrosoftGraphState
		}
		return key, nil
	}
	raw, err := keyring.Get(microsoftGraphKeyService, ref)
	if err == nil {
		return decode(raw)
	}
	if !errors.Is(err, keyring.ErrNotFound) {
		return nil, errMicrosoftGraphState
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, errMicrosoftGraphState
	}
	if keyring.Set(microsoftGraphKeyService, ref, base64.RawStdEncoding.EncodeToString(key)) != nil {
		return nil, errMicrosoftGraphState
	}
	raw, err = keyring.Get(microsoftGraphKeyService, ref)
	if err != nil {
		return nil, errMicrosoftGraphState
	}
	saved, err := decode(raw)
	if err != nil || subtle.ConstantTimeCompare(saved, key) != 1 {
		return nil, errMicrosoftGraphState
	}
	return saved, nil
}
