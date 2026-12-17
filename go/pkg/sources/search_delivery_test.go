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
	"errors"
	"testing"
	"time"
)

func TestSearchDeliveryChecksAccessAfterEncoding(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	until := time.Now().Add(time.Minute).Unix()
	b := Binding{ValidUntil: &until}
	response := []byte("private hits")
	if got, err := deliverSearchResponse(ctx, b, response); err != nil || string(got) != string(response) {
		t.Fatal("valid delivery rejected")
	}
	until = time.Now().Unix()
	if got, err := deliverSearchResponse(ctx, b, response); err == nil || got != nil {
		t.Fatal("expired delivery returned evidence")
	}
	until += 60
	cancel()
	if got, err := deliverSearchResponse(ctx, b, response); !errors.Is(err, context.Canceled) || got != nil {
		t.Fatal("canceled delivery returned evidence")
	}
}
