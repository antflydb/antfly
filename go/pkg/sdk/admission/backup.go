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

package admission

import (
	"errors"
	"net/http"
)

// BackupNoReplayDoer is the contract for custom backup and restore transports.
// DoBackupNoReplay must return redirects without following them and must not
// replay a possibly delivered request, including one with an idempotency key.
// It must not read or update an ambient cookie jar.
type BackupNoReplayDoer interface {
	DoBackupNoReplay(*http.Request) (*http.Response, error)
}

// DoBackupRequest enforces the same policy with or without an admission owner.
func DoBackupRequest(next Doer, request *http.Request) (*http.Response, error) {
	switch client := next.(type) {
	case *http.Client:
		if client != nil {
			owned := *client
			owned.Jar = nil
			owned.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			// Prevent net/http from rewinding a restore body for a transport
			// retry based solely on the presence of an Idempotency-Key.
			req := request.WithContext(request.Context())
			req.GetBody = nil
			return owned.Do(req)
		}
	case BackupNoReplayDoer:
		return client.DoBackupNoReplay(request)
	}
	if request.Body != nil {
		_ = request.Body.Close()
	}
	return nil, errors.New("backup and restore custom transport must implement BackupNoReplayDoer")
}

// DoBackupNoReplay holds admission through response body retirement.
func (c *Client) DoBackupNoReplay(request *http.Request) (*http.Response, error) {
	return c.do(request, func(req *http.Request) (*http.Response, error) {
		return DoBackupRequest(c.next, req)
	})
}
