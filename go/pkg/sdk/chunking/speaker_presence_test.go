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

package chunking

import (
	"encoding/json"
	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
	"testing"
)

func TestSpeakerPresence(t *testing.T) {
	// Speakers are labels: present when established, absent for nobody.
	// Generated types must keep that presence through a round trip.
	for _, input := range []string{
		`{"start_ns":0,"end_ns":1500000000,"speaker":"SPEAKER_00"}`,
		`{"start_ns":0,"end_ns":1500000000,"speaker":"SPEAKER_03","speakers":["SPEAKER_01","SPEAKER_03"]}`,
		`{"start_ns":0,"end_ns":1500000000}`,
	} {
		t.Run(input, func(t *testing.T) {
			var original map[string]json.RawMessage
			if err := json.Unmarshal([]byte(input), &original); err != nil {
				t.Fatal(err)
			}
			for _, value := range []any{&ChunkCoordinates{}, &ChunkTranscriptSpan{}, &oapi.ChunkCoordinates{}, &oapi.ChunkTranscriptSpan{}} {
				if err := json.Unmarshal([]byte(input), value); err != nil {
					t.Fatal(err)
				}
				encoded, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				var roundtrip map[string]json.RawMessage
				if err := json.Unmarshal(encoded, &roundtrip); err != nil {
					t.Fatal(err)
				}
				for _, field := range []string{"speaker", "speakers"} {
					want, present := original[field]
					got, gotPresent := roundtrip[field]
					if present != gotPresent || string(want) != string(got) {
						t.Fatalf("%T changed %s: %s -> %s", value, field, input, encoded)
					}
				}
			}
		})
	}
}
