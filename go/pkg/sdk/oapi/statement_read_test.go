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

func TestStatementReceiptReadAndReadiness(t *testing.T) {
	var receipt BatchResponse
	if err := json.Unmarshal([]byte(`{"status":"committed_pending","revision_token":"opaque-cut"}`), &receipt); err != nil || receipt.RevisionToken != "opaque-cut" {
		t.Fatalf("lost batch revision %q (%v)", receipt.RevisionToken, err)
	}
	request := QueryRequest{Consistency: SearchReadRequirement{Mode: "at_least", MinimumRevisionToken: receipt.RevisionToken}}
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Consistency map[string]any `json:"consistency"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil || len(wire.Consistency) != 2 || wire.Consistency["mode"] != "at_least" || wire.Consistency["minimum_revision_token"] != receipt.RevisionToken {
		t.Fatalf("unexpected read requirement %s (%v)", raw, err)
	}
	var status TableStatus
	if status.StatementReady != nil {
		t.Fatal("legacy readiness must be absent")
	}
	if err := json.Unmarshal([]byte(`{"statement_ready":false}`), &status); err != nil || status.StatementReady == nil || *status.StatementReady {
		t.Fatalf("lost pending readiness (%v)", err)
	}
	var result QueryResult
	if err := json.Unmarshal([]byte(`{"revision_token":"new-cut","shard_reads":[{"group_id":7,"consistency":{"mode":"published","read_revision":3},"freshness":{"target_revision":4,"caught_up":false}}]}`), &result); err != nil {
		t.Fatal(err)
	}
	if result.RevisionToken != "new-cut" || len(result.ShardReads) != 1 || result.ShardReads[0].Consistency.ReadRevision != 3 || result.ShardReads[0].Freshness.TargetRevision != 4 || result.ShardReads[0].Freshness.CaughtUp {
		t.Fatal("lost independent visibility and freshness diagnostics")
	}
}
