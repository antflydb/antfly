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
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
	"github.com/zalando/go-keyring"
)

const microsoftKeyringService = "antfly-source.microsoft-365.v1"

// OSMicrosoftCredentialStore keeps a small encryption key in the OS keystore
// and AES-GCM records in private files. Native keyring item-size limits must not
// truncate large access/refresh tokens. There is no plaintext fallback.
type OSMicrosoftCredentialStore struct{ directory, lockDirectory, service string }
type microsoftCredentialBox struct {
	Version           int
	Nonce, Ciphertext []byte
}

func (s OSMicrosoftCredentialStore) serviceName() string {
	if s.service != "" {
		return s.service
	}
	return microsoftKeyringService
}
func (s OSMicrosoftCredentialStore) recordPath(ref string) (string, error) {
	directory := s.directory
	if directory == "" {
		root, err := os.UserConfigDir()
		if err != nil {
			return "", fmt.Errorf("Microsoft credential directory unavailable")
		}
		directory = filepath.Join(root, "antfly-source", "microsoft-credentials")
	}
	return filepath.Join(directory, fmt.Sprintf("%x.json", sha256.Sum256([]byte(ref)))), nil
}
func (s OSMicrosoftCredentialStore) key(ref string) ([]byte, error) {
	raw, err := keyring.Get(s.serviceName(), ref)
	if errors.Is(err, keyring.ErrNotFound) {
		return nil, os.ErrNotExist
	}
	if err != nil || len(raw) > 128 {
		return nil, fmt.Errorf("Microsoft OS keystore unavailable or locked")
	}
	key, err := base64.RawStdEncoding.DecodeString(raw)
	if err != nil || len(key) != 32 {
		return nil, fmt.Errorf("Microsoft OS keystore encryption key invalid")
	}
	return key, nil
}
func microsoftCredentialCipher(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
func (s OSMicrosoftCredentialStore) aad(ref string) []byte {
	return []byte(s.serviceName() + "/credential-v1/" + ref)
}
func (s OSMicrosoftCredentialStore) Load(ctx context.Context, ref string) (MicrosoftCredential, error) {
	empty := MicrosoftCredential{}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if !microsoftCredentialGUID(ref) {
		return empty, ErrInvalidInput
	}
	key, err := s.key(ref)
	if err != nil {
		return empty, err
	}
	path, err := s.recordPath(ref)
	if err != nil {
		return empty, err
	}
	var box microsoftCredentialBox
	if err := loadJSON(path, &box, 512<<10); err != nil {
		return empty, err
	}
	aead, err := microsoftCredentialCipher(key)
	if err != nil {
		return empty, err
	}
	if box.Version != 1 || len(box.Nonce) != aead.NonceSize() {
		return empty, fmt.Errorf("Microsoft credential envelope invalid")
	}
	raw, err := aead.Open(nil, box.Nonce, box.Ciphertext, s.aad(ref))
	if err != nil {
		return empty, fmt.Errorf("Microsoft credential authentication failed")
	}
	var record MicrosoftCredential
	if len(raw) > 256<<10 || json.Unmarshal(raw, &record) != nil || !validMicrosoftCredential(record) {
		return empty, fmt.Errorf("Microsoft credential record invalid")
	}
	return record, nil
}
func (s OSMicrosoftCredentialStore) lock(ctx context.Context, ref string) (func(), error) {
	directory := s.lockDirectory
	if directory == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return nil, fmt.Errorf("Microsoft keystore lock directory unavailable")
		}
		directory = filepath.Join(cache, "antfly-source", "credential-locks")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	lock := flock.New(filepath.Join(directory, fmt.Sprintf("%x.lock", sha256.Sum256([]byte(ref)))))
	locked, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil {
		return nil, err
	}
	if !locked {
		return nil, fmt.Errorf("Microsoft keystore locked")
	}
	return func() { _ = lock.Unlock() }, nil
}
func (s OSMicrosoftCredentialStore) CompareAndSwap(ctx context.Context, ref string, expected int64, next MicrosoftCredential) (bool, error) {
	if !microsoftCredentialGUID(ref) || !validMicrosoftCredential(next) || expected < -1 || next.Generation != expected+1 {
		return false, ErrInvalidInput
	}
	raw, err := json.Marshal(next)
	if err != nil || len(raw) > 256<<10 {
		return false, ErrInvalidInput
	}
	unlock, err := s.lock(ctx, ref)
	if err != nil {
		return false, err
	}
	defer unlock()
	prior, err := s.Load(ctx, ref)
	creating := errors.Is(err, os.ErrNotExist)
	if creating {
		if expected != -1 {
			return false, nil
		}
	} else if err != nil {
		return false, err
	} else {
		if prior.Generation != expected {
			return false, nil
		}
		if prior.ClientID != next.ClientID || prior.TenantID != next.TenantID || prior.ObjectID != next.ObjectID {
			return false, fmt.Errorf("Microsoft keystore identity replacement requires a new reference")
		}
	}
	key, err := s.key(ref)
	if creating {
		// An interrupted creation must not replace a surviving key or record.
		if !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return false, err
			}
			return false, fmt.Errorf("Microsoft credential creation incomplete; use a new reference")
		}
		path, pathErr := s.recordPath(ref)
		if pathErr != nil {
			return false, pathErr
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("Microsoft credential record already exists")
		}
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return false, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := keyring.Set(s.serviceName(), ref, base64.RawStdEncoding.EncodeToString(key)); err != nil {
			return false, fmt.Errorf("Microsoft OS keystore could not save encryption key")
		}
		stored, err := s.key(ref)
		if err != nil || subtle.ConstantTimeCompare(stored, key) != 1 {
			return false, fmt.Errorf("Microsoft OS keystore encryption key could not be verified")
		}
	} else if err != nil {
		return false, err
	}
	aead, err := microsoftCredentialCipher(key)
	if err != nil {
		return false, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return false, err
	}
	box := microsoftCredentialBox{Version: 1, Nonce: nonce, Ciphertext: aead.Seal(nil, nonce, raw, s.aad(ref))}
	path, err := s.recordPath(ref)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := writeJSON(path, box, 512<<10); err != nil {
		return false, fmt.Errorf("Microsoft encrypted credential could not be saved")
	}
	return true, nil
}

// Delete removes one explicit credential and its key. Late refresh CAS cannot
// recreate the deleted generation. It never enumerates other keychain items.
func (s OSMicrosoftCredentialStore) Delete(ctx context.Context, ref string) error {
	if !microsoftCredentialGUID(ref) {
		return ErrInvalidInput
	}
	unlock, err := s.lock(ctx, ref)
	if err != nil {
		return err
	}
	defer unlock()
	path, err := s.recordPath(ref)
	if err != nil {
		return err
	}
	if err := removeSourceSecret(path); err != nil {
		return err
	}
	if err := keyring.Delete(s.serviceName(), ref); err != nil && !errors.Is(err, keyring.ErrNotFound) {
		return fmt.Errorf("Microsoft OS keystore could not remove encryption key")
	}
	return nil
}
