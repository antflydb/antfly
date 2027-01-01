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
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestReadErrorBodyReservesTimeForCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		parent, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer stop()
		ctx, cancel := context.WithCancel(parent)
		defer cancel()
		reader, writer := io.Pipe()
		defer reader.Close()
		context.AfterFunc(ctx, func() { _ = writer.CloseWithError(ctx.Err()) })
		raw, complete := ReadErrorBody(ctx, cancel, &http.Response{Body: reader}, 32)
		if complete || len(raw) != 0 || parent.Err() != nil || time.Since(start) != 50*time.Millisecond {
			t.Fatal("stalled error read exhausted the caller's budget or returned a complete response")
		}
	})
}

func TestReadErrorBodySizeAndTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		for _, body := range []string{"abc", "abcd", "longer"} {
			response := &http.Response{Body: io.NopCloser(strings.NewReader(body))}
			raw, complete := ReadErrorBody(ctx, cancel, response, 3)
			response.Body.Close()
			if complete != (len(body) <= 3) || string(raw) != body[:min(len(body), 4)] {
				t.Fatal("error body exceeded its limit or lost the completion flag")
			}
		}
		time.Sleep(time.Second)
		if ctx.Err() != nil {
			t.Fatal("completed error read left a cancellation timer active")
		}
	})
}
