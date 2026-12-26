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
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

func TestParseBackupMetadataUnavailableResponses(t *testing.T) {
	tests := []struct {
		name               string
		body               string
		retryAfter         string
		notLeader          string
		assertTypedVariant func(*testing.T, BackupMetadataUnavailable)
	}{
		{
			name: "decoder",
			body: `{"code":"backup_decoder_unavailable","error":"backup decoder unavailable","message":"check voter health"}`,
			assertTypedVariant: func(t *testing.T, value BackupMetadataUnavailable) {
				decoded, err := value.AsBackupDecoderUnavailableError()
				if err != nil || decoded.Code != BackupDecoderUnavailableErrorCodeBackupDecoderUnavailable {
					t.Fatalf("decoder response = %+v, err = %v", decoded, err)
				}
			},
		},
		{
			name:       "capability",
			body:       `{"code":"metadata_capability_unavailable","error":"metadata capability unavailable","message":"upgrade metadata nodes","required_capability":"linearizable_snapshot","retryable":true,"retry_after_ms":5000}`,
			retryAfter: "5",
			assertTypedVariant: func(t *testing.T, value BackupMetadataUnavailable) {
				decoded, err := value.AsMetadataCapabilityUnavailableError()
				if err != nil {
					t.Fatalf("decode capability response: %v", err)
				}
				if decoded.RequiredCapability != MetadataCapabilityUnavailableErrorRequiredCapabilityLinearizableSnapshot {
					t.Fatalf("required capability = %q", decoded.RequiredCapability)
				}
			},
		},
		{
			name:       "leader",
			body:       `{"code":"metadata_leader_unavailable","error":"metadata leader unavailable","message":"metadata leader unavailable","retryable":true,"retry_after_ms":1000}`,
			retryAfter: "1",
			notLeader:  "true",
			assertTypedVariant: func(t *testing.T, value BackupMetadataUnavailable) {
				decoded, err := value.AsMetadataLeaderUnavailableError()
				if err != nil {
					t.Fatalf("decode leader response: %v", err)
				}
				if decoded.Error != MetadataLeaderUnavailableErrorErrorMetadataLeaderUnavailable {
					t.Fatalf("leader error = %q", decoded.Error)
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			newResponse := func() *http.Response {
				header := http.Header{
					"Content-Type": []string{"application/json"},
				}
				if test.retryAfter != "" {
					header.Set("Retry-After", test.retryAfter)
				}
				if test.notLeader != "" {
					header.Set("X-Antfly-Metadata-Not-Leader", test.notLeader)
				}
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     header,
					Body:       io.NopCloser(strings.NewReader(test.body)),
				}
			}

			response, err := ParseBackupResponse(newResponse())
			if err != nil {
				t.Fatalf("parse backup response: %v", err)
			}
			if response.JSON503 == nil || response.Headers503 == nil {
				t.Fatal("typed 503 response was not decoded")
			}
			expectedRetryAfter := 0
			if test.retryAfter != "" {
				expectedRetryAfter, err = strconv.Atoi(test.retryAfter)
				if err != nil {
					t.Fatalf("parse Retry-After fixture: %v", err)
				}
			}
			if response.Headers503.RetryAfter != expectedRetryAfter {
				t.Fatalf("Retry-After = %d", response.Headers503.RetryAfter)
			}
			if response.Headers503.XAntflyMetadataNotLeader != test.notLeader {
				t.Fatalf("metadata leader header = %q", response.Headers503.XAntflyMetadataNotLeader)
			}
			test.assertTypedVariant(t, *response.JSON503)

			tableResponse, err := ParseBackupTableResponse(newResponse())
			if err != nil {
				t.Fatalf("parse table backup response: %v", err)
			}
			if tableResponse.JSON503 == nil || tableResponse.Headers503 == nil {
				t.Fatal("typed table backup 503 response was not decoded")
			}
			if tableResponse.Headers503.RetryAfter != expectedRetryAfter {
				t.Fatalf("table backup Retry-After = %d", tableResponse.Headers503.RetryAfter)
			}
			if tableResponse.Headers503.XAntflyMetadataNotLeader != test.notLeader {
				t.Fatalf("table backup metadata leader header = %q", tableResponse.Headers503.XAntflyMetadataNotLeader)
			}
			test.assertTypedVariant(t, *tableResponse.JSON503)

			scoped, err := ParseBackupNamespaceTableResponse(newResponse())
			if err != nil || scoped.JSON503 == nil || scoped.Headers503 == nil {
				t.Fatalf("namespace backup 503 was not decoded: %v", err)
			}
			if scoped.Headers503.RetryAfter != expectedRetryAfter || scoped.Headers503.XAntflyMetadataNotLeader != test.notLeader {
				t.Fatalf("namespace backup headers = %+v", scoped.Headers503)
			}
			test.assertTypedVariant(t, *scoped.JSON503)
		})
	}
}

func TestParseTableBackupAmbiguousConflict(t *testing.T) {
	newConflict := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusConflict,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body: io.NopCloser(strings.NewReader(
				`{"code":"backup_outcome_ambiguous","error":"backup outcome is ambiguous; inspect the backup id before retrying","message":"backup outcome is ambiguous; inspect the backup id and artifact id before retrying","retryable":false,"backup_id":"snap","artifact_backup_id":"generation-7"}`,
			)),
		}
	}
	scoped, err := ParseBackupNamespaceTableResponse(newConflict())
	if err != nil || scoped.JSON409 == nil {
		t.Fatalf("namespace backup conflict was not decoded: %v", err)
	}
	outcome, err := scoped.JSON409.AsBackupOutcomeAmbiguousConflict()
	if err != nil || outcome.BackupId != "snap" || outcome.ArtifactBackupId != "generation-7" {
		t.Fatalf("namespace backup conflict = %+v, err = %v", outcome, err)
	}
	response, err := ParseBackupTableResponse(newConflict())
	if err != nil {
		t.Fatalf("parse table backup conflict: %v", err)
	}
	if response.JSON409 == nil {
		t.Fatal("typed table backup conflict was not decoded")
	}
	ambiguous, err := response.JSON409.AsBackupOutcomeAmbiguousConflict()
	if err != nil {
		t.Fatalf("decode ambiguous conflict variant: %v", err)
	}
	if ambiguous.Code != BackupOutcomeAmbiguousConflictCodeBackupOutcomeAmbiguous {
		t.Fatalf("conflict code = %q", ambiguous.Code)
	}
	if bool(ambiguous.Retryable) {
		t.Fatal("ambiguous outcome must not advertise an automatic retry")
	}
	if ambiguous.BackupId != "snap" || ambiguous.ArtifactBackupId != "generation-7" {
		t.Fatalf("reconciliation identity = %q/%q", ambiguous.BackupId, ambiguous.ArtifactBackupId)
	}
}

func TestParseClusterBackupAmbiguousTableIdentity(t *testing.T) {
	response, err := ParseBackupResponse(&http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader(
			`{"backup_id":"nightly","status":"ambiguous","tables":[{"name":"docs","status":"ambiguous","error":"backup outcome is ambiguous; inspect the backup id before retrying","code":"backup_outcome_ambiguous","retryable":false,"backup_id":"attempt-t-0","artifact_backup_id":"attempt-a-0"}]}`,
		)),
	})
	if err != nil {
		t.Fatalf("parse cluster backup response: %v", err)
	}
	if response.JSON200 == nil || response.JSON200.Status != ClusterBackupResponseStatusAmbiguous {
		t.Fatal("typed ambiguous cluster backup response was not decoded")
	}
	if len(response.JSON200.Tables) != 1 {
		t.Fatalf("table outcomes = %d", len(response.JSON200.Tables))
	}
	table := response.JSON200.Tables[0]
	if table.Status != TableBackupStatusStatusAmbiguous || table.Code != TableBackupStatusCodeBackupOutcomeAmbiguous {
		t.Fatalf("table outcome = %q/%q", table.Status, table.Code)
	}
	if bool(table.Retryable) || table.BackupId != "attempt-t-0" || table.ArtifactBackupId != "attempt-a-0" {
		t.Fatalf("table reconciliation identity = %q/%q retryable=%t", table.BackupId, table.ArtifactBackupId, table.Retryable)
	}
}
