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

package httpresponse

import (
	"context"
	"io"
	"net/http"
	"time"
)

// ReadErrorBody bounds optional diagnostics after the HTTP status is known.
// Pass the request's own context and cancel function. A stalled read cancels
// only that attempt, leaving time for the caller to report the status. Read
// synchronously so cancellation never leaves a reader using a closed body.
// The caller closes the body and must not decode an incomplete result.
func ReadErrorBody(ctx context.Context, cancel context.CancelFunc, response *http.Response, limit int64) ([]byte, bool) {
	if response.Body == http.NoBody {
		return nil, true
	}
	budget := 250 * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/2)
	}
	if budget <= 0 || ctx.Err() != nil {
		return nil, false
	}
	timer := time.AfterFunc(budget, cancel)
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	return raw, timer.Stop() && err == nil && int64(len(raw)) <= limit
}
