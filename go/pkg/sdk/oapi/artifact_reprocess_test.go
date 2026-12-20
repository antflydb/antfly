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

package oapi

import (
	"encoding/json"
	"testing"
)

func TestExactReprocessKeyPresence(t *testing.T) {
	// Even an explicitly empty key must reach server validation. Omitting it
	// would turn a targeted retry into a table-wide pass.
	empty, key := "", "doc:a"
	for _, value := range []*string{nil, &empty, &key} {
		raw, err := json.Marshal(DocumentArtifactTableReprocessRequest{ExactKey: value})
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		got, present := body["exact_key"]
		if present != (value != nil) || value != nil && got != *value {
			t.Fatal(string(raw))
		}
	}
}
