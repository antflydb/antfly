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

func TestExtractionUnitSeedTextPresence(t *testing.T) {
	for _, tc := range []struct {
		seed     ExtractionUnitSeed
		wantText bool
	}{
		{ExtractionUnitSeed{PageNumber: 1}, true},
		{ExtractionUnitSeed{PageNumber: 1, Review: PdfPageFragmentReview{Reviewer: "person", Fragments: []PdfPageReviewFragment{}}}, false},
	} {
		b, err := json.Marshal(tc.seed)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(b, &fields); err != nil {
			t.Fatal(err)
		}
		if _, ok := fields["text"]; ok != tc.wantText {
			t.Fatalf("wrong text presence: %s", b)
		}
		if _, ok := fields["review"]; ok == tc.wantText {
			t.Fatalf("wrong review presence: %s", b)
		}
	}
}
