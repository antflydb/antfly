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

/*
Copyright 2026 The Antfly Contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestBackupDecoderUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"code":"backup_decoder_unavailable","error":"backup decoder unavailable","message":"check voter health"}`))
	}))
	defer server.Close()

	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatal(err)
	}
	err = client.Backup(context.Background(), "docs", "daily", "s3://archive/daily", "archive-writer")
	var failure *APIError
	if !errors.As(err, &failure) || failure.StatusCode != 503 || failure.Code != "backup_decoder_unavailable" || failure.Message != "check voter health" {
		t.Fatalf("Backup error = %#v", err)
	}
}

func TestBackupReturnsTypedAmbiguousOutcome(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"backup_outcome_ambiguous","error":"backup outcome is ambiguous","message":"inspect the retained generation","retryable":false,"backup_id":"daily","artifact_backup_id":"generation-7"}`))
	}))
	defer server.Close()

	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("NewAntflyClientWithOptions: %v", err)
	}
	err = client.Backup(context.Background(), "docs", "daily", "s3://archive/daily", "archive-writer")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "backup_outcome_ambiguous" || apiErr.StatusCode != http.StatusConflict {
		t.Fatalf("expected structured backup conflict, got %#v", apiErr)
	}
	var details map[string]any
	if json.Unmarshal(apiErr.RawBody, &details) != nil || details["artifact_backup_id"] != "generation-7" {
		t.Fatalf("missing retained generation in API error body %s", apiErr.RawBody)
	}
	var ambiguous *BackupOutcomeAmbiguousError
	if !errors.As(err, &ambiguous) {
		t.Fatalf("Backup error = %T %v, want *BackupOutcomeAmbiguousError", err, err)
	}
	if ambiguous.StatusCode != http.StatusConflict ||
		ambiguous.Code != "backup_outcome_ambiguous" ||
		ambiguous.Message != "inspect the retained generation" ||
		ambiguous.Retryable ||
		ambiguous.BackupID != "daily" ||
		ambiguous.ArtifactBackupID != "generation-7" {
		t.Fatalf("ambiguous outcome = %#v", ambiguous)
	}
}

func TestClusterBackupPreservesAmbiguousReconciliationIdentity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"backup_id":"nightly","status":"ambiguous","tables":[{"name":"docs","status":"ambiguous","error":"inspect the retained generation","code":"backup_outcome_ambiguous","retryable":false,"backup_id":"attempt-t-0","artifact_backup_id":"attempt-a-0"}]}`))
	}))
	defer server.Close()

	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("NewAntflyClientWithOptions: %v", err)
	}
	result, err := client.ClusterBackup(context.Background(), "nightly", "s3://archive/nightly", "archive-writer", nil)
	if err != nil {
		t.Fatalf("ClusterBackup: %v", err)
	}
	if result.Status != "ambiguous" || len(result.Tables) != 1 {
		t.Fatalf("cluster outcome = %#v", result)
	}
	table := result.Tables[0]
	if table.Error != "inspect the retained generation" ||
		table.Code != "backup_outcome_ambiguous" ||
		table.Retryable ||
		table.BackupID != "attempt-t-0" ||
		table.ArtifactBackupID != "attempt-a-0" {
		t.Fatalf("table outcome = %#v", table)
	}
}

func TestBackupFormats(t *testing.T) {
	for _, format := range []BackupFormat{"", BackupFormatNative, BackupFormatPortable} {
		t.Run("format="+string(format), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				want := map[string]any{"backup_id": "daily", "location": "s3://archive/daily", "connection": "writer"}
				if format != "" {
					want["format"] = string(format)
				}
				cluster := r.URL.Path == "/db/v1/backup"
				if cluster {
					want["table_names"] = []any{"docs"}
				} else if r.URL.Path != "/db/v1/tables/docs/backup" {
					t.Errorf("unexpected URL: %s", r.URL.Path)
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !reflect.DeepEqual(body, want) {
					t.Errorf("backup request = %#v, err = %v, want %#v", body, err, want)
				}
				w.Header().Set("Content-Type", "application/json")
				if cluster {
					_, _ = w.Write([]byte(`{"backup_id":"daily","status":"completed","tables":[{"name":"docs","status":"completed"}]}`))
				} else {
					w.WriteHeader(http.StatusCreated)
				}
			}))
			defer server.Close()
			client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			var result *ClusterBackupResult
			if format == "" {
				err = client.Backup(ctx, "docs", "daily", "s3://archive/daily", "writer")
				if err != nil {
					t.Fatal(err)
				}
				result, err = client.ClusterBackup(ctx, "daily", "s3://archive/daily", "writer", []string{"docs"})
			} else {
				err = client.BackupWithOptions(ctx, "docs", TableBackupOptions{BackupID: "daily", Location: "s3://archive/daily", Connection: "writer", Format: format})
				if err != nil {
					t.Fatal(err)
				}
				result, err = client.ClusterBackupWithOptions(ctx, ClusterBackupOptions{BackupID: "daily", Location: "s3://archive/daily", Connection: "writer", Format: format, TableNames: []string{"docs"}})
			}
			if err != nil || result.Status != "completed" {
				t.Fatalf("backup result = %#v, err = %v", result, err)
			}
		})
	}
}

func TestBackupRejectsUnknownFormatBeforeSubmission(t *testing.T) {
	var client AntflyClient
	if err := client.BackupWithOptions(context.Background(), "docs", TableBackupOptions{Format: "nativ"}); err == nil {
		t.Fatal("accepted unknown table format")
	}
	if _, err := client.ClusterBackupWithOptions(context.Background(), ClusterBackupOptions{Format: "nativ"}); err == nil {
		t.Fatal("accepted unknown cluster format")
	}
}
