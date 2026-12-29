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
	stdjson "encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestClusterRestoreCarriesConnectionAndExposesDurableJobLifecycle(t *testing.T) {
	const jobID = "9223372036854775807"
	const job = `{"job_id":"` + jobID + `","attempt_id":0,"scope":"cluster","backup_id":"daily","phase":"queued","cancel_requested":false,"published_table_count":0,"completed_table_count":0,"created_at_ms":1,"updated_at_ms":1}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/db/v1/restore":
			if got := r.Header.Get("Idempotency-Key"); got != "restore-daily" {
				t.Errorf("Idempotency-Key = %q, want restore-daily", got)
			}
			var body oapi.ClusterRestoreRequest
			if err := stdjson.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode restore body: %v", err)
			} else if body.Connection != "archive-reader" {
				t.Errorf("connection = %q, want archive-reader", body.Connection)
			}
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodGet && r.URL.Path == "/db/v1/restore/jobs/"+jobID:
		case r.Method == http.MethodDelete && r.URL.Path == "/db/v1/restore/jobs/"+jobID:
		default:
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(job))
	}))
	defer server.Close()

	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("NewAntflyClientWithOptions: %v", err)
	}
	started, err := client.ClusterRestore(context.Background(), ClusterRestoreOptions{
		BackupID:       "daily",
		Location:       "s3://archive/daily",
		Connection:     "archive-reader",
		RestoreMode:    "fail_if_exists",
		IdempotencyKey: "restore-daily",
	})
	if err != nil {
		t.Fatalf("ClusterRestore: %v", err)
	}
	if started.JobId != jobID {
		t.Fatalf("started job ID = %q, want %q", started.JobId, jobID)
	}
	if _, err := client.GetRestoreJob(context.Background(), jobID); err != nil {
		t.Fatalf("GetRestoreJob: %v", err)
	}
	if _, err := client.CancelRestoreJob(context.Background(), jobID); err != nil {
		t.Fatalf("CancelRestoreJob: %v", err)
	}
}

func TestRestoreJobRoundTripsOptionalManifestPins(t *testing.T) {
	pins := map[string]any{
		"manifest_policy_generation": float64(2),
		"manifest_repository_id":     strings.Repeat("a", 64),
		"manifest_mldsa_key_sha256":  strings.Repeat("b", 64),
		"manifest_slhdsa_key_sha256": strings.Repeat("c", 64),
	}
	for _, signed := range []bool{false, true} {
		payload := map[string]any{"job_id": "42", "scope": "table", "phase": "queued"}
		if signed {
			for k, v := range pins {
				payload[k] = v
			}
		}
		response := httptest.NewRecorder()
		if err := stdjson.NewEncoder(response).Encode(payload); err != nil {
			t.Fatal(err)
		}
		job, err := decodeRestoreJob(response.Result())
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := stdjson.Marshal(job)
		if err != nil {
			t.Fatal(err)
		}
		var actual map[string]any
		if err := stdjson.Unmarshal(encoded, &actual); err != nil {
			t.Fatal(err)
		}
		for name := range pins {
			if got, present := actual[name]; present != signed || got != payload[name] {
				t.Errorf("%s = %v, want %v (signed=%t)", name, got, payload[name], signed)
			}
		}
	}
}

func signedRestoreJob(policyID string) map[string]any {
	return map[string]any{
		"job_id": "42", "attempt_id": 0, "scope": "table", "table_name": "public.docs",
		"backup_id": "daily", "phase": "queued", "cancel_requested": false,
		"published_table_count": 0, "completed_table_count": 0, "durability_pending_table_count": 0,
		"created_at_ms": 1, "updated_at_ms": 1,
		"destination_primary_key_policy_id": policyID,
		"native_manifest_sha256":            strings.Repeat("a", 64),
		"manifest_repository_id":            strings.Repeat("b", 64),
		"manifest_policy_generation":        ^uint64(0),
		"manifest_mldsa_key_sha256":         strings.Repeat("c", 64),
		"manifest_slhdsa_key_sha256":        strings.Repeat("d", 64),
	}
}

func TestTableRestoreOmitsEmptyIdempotencyHeader(t *testing.T) {
	const policyID = "1234567890abcdef1234567890abcdef"
	transport := admissionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		if _, present := r.Header[http.CanonicalHeaderKey("Idempotency-Key")]; present {
			t.Errorf("Idempotency-Key must be absent when not configured")
		}
		var body struct {
			DestinationPrimaryKeyPolicyID string `json:"destination_primary_key_policy_id"`
		}
		if err := stdjson.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode restore body: %v", err)
		} else if body.DestinationPrimaryKeyPolicyID != policyID {
			t.Errorf("destination_primary_key_policy_id = %q, want %q", body.DestinationPrimaryKeyPolicyID, policyID)
		}
		w := httptest.NewRecorder()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		if err := stdjson.NewEncoder(w).Encode(signedRestoreJob(policyID)); err != nil {
			return nil, err
		}
		return w.Result(), nil
	})

	client, err := NewAntflyClient("https://restore.invalid", &http.Client{Transport: transport})
	if err != nil {
		t.Fatalf("NewAntflyClientWithOptions: %v", err)
	}
	_, err = client.Restore(context.Background(), "docs", TableRestoreOptions{
		BackupID:                      "daily",
		Location:                      "file:///backups",
		Connection:                    "local-backups",
		DestinationPrimaryKeyPolicyID: policyID,
	})
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
}

func TestNativeRestoreAdmission(t *testing.T) {
	const policy = "1234567890abcdef1234567890abcdef"
	const key = "original"
	const emptyDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	status := http.StatusAccepted
	restore := func(t *testing.T, job map[string]any, requested string) (*RestoreJob, error) {
		t.Helper()
		transport := admissionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			if r.Header.Get("Idempotency-Key") != key {
				t.Error("missing original idempotency key")
			}
			if r.GetBody != nil {
				t.Error("restore transport must not automatically replay the request body")
			}
			w := httptest.NewRecorder()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			if err := stdjson.NewEncoder(w).Encode(job); err != nil {
				return nil, err
			}
			return w.Result(), nil
		})
		client, err := NewAntflyClient("https://restore.invalid", &http.Client{Transport: transport})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		return client.Restore(t.Context(), "docs", TableRestoreOptions{
			BackupID: "daily", Location: "file:///backups", Connection: "archive",
			IdempotencyKey: key, DestinationPrimaryKeyPolicyID: requested,
		})
	}
	job := signedRestoreJob(policy)
	job["idempotency_key"] = key
	for range 2 {
		got, err := restore(t, job, policy)
		if err != nil || got.JobId != "42" || got.ManifestPolicyGeneration != ^uint64(0) {
			t.Fatalf("signed admission or replay failed: %v", err)
		}
	}
	for field, values := range map[string][]any{
		"job_id": {nil, ""}, "scope": {"cluster"}, "backup_id": {"other"},
		"table_name": {nil, ""}, "idempotency_key": {nil, "other"},
		"destination_primary_key_policy_id": {nil, strings.Repeat("e", 32)},
		"manifest_policy_generation":        {nil, 0, -1, true, stdjson.Number("18446744073709551616")},
		"manifest_repository_id":            {nil, strings.Repeat("0", 64), strings.Repeat("A", 64)},
		"native_manifest_sha256":            {nil, emptyDigest, strings.Repeat("0", 64)},
		"manifest_mldsa_key_sha256":         {nil, emptyDigest, strings.Repeat("x", 64)},
		"manifest_slhdsa_key_sha256":        {nil, emptyDigest, strings.Repeat("a", 63)},
	} {
		t.Run(field, func(t *testing.T) {
			for _, value := range values {
				bad := signedRestoreJob(policy)
				bad["idempotency_key"] = key
				if value == nil {
					delete(bad, field)
				} else {
					bad[field] = value
				}
				got, err := restore(t, bad, policy)
				if got != nil || err == nil || !strings.Contains(err.Error(), "uncertain") || !strings.Contains(err.Error(), "original idempotency key") {
					t.Errorf("invalid %s=%v did not report uncertain admission: %v", field, value, err)
				}
			}
		})
	}
	ordinary := map[string]any{"scope": "table", "backup_id": "daily", "job_id": "43"}
	if got, err := restore(t, ordinary, ""); err != nil || got.JobId != "43" {
		t.Fatalf("ordinary restore should not require manifest pins: %v", err)
	}
	status = http.StatusOK
	if got, err := restore(t, job, policy); got != nil || err == nil || !strings.Contains(err.Error(), "uncertain") {
		t.Fatalf("unexpected native restore admission status: %v", err)
	}
}

func TestListRestoreJobsFollowsEmptyFilteredPages(t *testing.T) {
	const job = `{"job_id":"42","attempt_id":1,"scope":"table","table_name":"docs","backup_id":"daily","phase":"running","cancel_requested":false,"published_table_count":0,"completed_table_count":0,"created_at_ms":1,"updated_at_ms":2}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet || r.URL.Path != "/db/v1/restore/jobs" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("phase") != "running" || r.URL.Query().Get("scope") != "table" {
			t.Errorf("unexpected restore filters: %s", r.URL.RawQuery)
		}
		if r.URL.Query().Get("cursor") == "" {
			_, _ = w.Write([]byte(`{"jobs":[],"next_cursor":"100"}`))
			return
		}
		_, _ = w.Write([]byte(`{"jobs":[` + job + `]}`))
	}))
	defer server.Close()

	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("NewAntflyClientWithOptions: %v", err)
	}
	jobs, err := client.ListRestoreJobs(context.Background(), RestoreJobListOptions{Phase: RestoreJobPhaseRunning, Scope: RestoreJobScopeTable})
	if err != nil {
		t.Fatalf("ListRestoreJobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].JobId != "42" {
		t.Fatalf("jobs = %#v, want job 42", jobs)
	}
}

func TestListBackupsPreservesAllResultsAcrossPages(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet || r.URL.Path != "/db/v1/backups" {
			http.NotFound(w, r)
			return
		}
		if got := r.URL.Query().Get("connection"); got != "archive-reader" {
			t.Errorf("connection = %q, want archive-reader", got)
		}
		if r.URL.Query().Get("cursor") == "" {
			_, _ = w.Write([]byte(`{"backups":[{"backup_id":"a","timestamp":"2026-01-01T00:00:00Z","antfly_version":"1","tables":["docs"]}],"next_cursor":"page-2"}`))
			return
		}
		_, _ = w.Write([]byte(`{"backups":[{"backup_id":"b","timestamp":"2026-01-02T00:00:00Z","antfly_version":"1","tables":["docs"]}]}`))
	}))
	defer server.Close()

	client, err := NewAntflyClientWithOptions(server.URL, oapi.WithHTTPClient(server.Client()))
	if err != nil {
		t.Fatalf("NewAntflyClientWithOptions: %v", err)
	}
	backups, err := client.ListBackups(context.Background(), BackupListOptions{
		Location:   "file:///backups",
		Connection: "archive-reader",
	})
	if err != nil {
		t.Fatalf("ListBackups: %v", err)
	}
	if len(backups) != 2 || backups[0].BackupID != "a" || backups[1].BackupID != "b" {
		t.Fatalf("backups = %#v, want a and b", backups)
	}
}

func TestEncryptedRestorePolicyBinding(t *testing.T) {
	const requested = "abcdef1234567890abcdef1234567890"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Policy string `json:"destination_primary_key_policy_id"`
		}
		if err := stdjson.NewDecoder(r.Body).Decode(&request); err != nil || request.Policy != requested {
			t.Errorf("unexpected request for policy %q (%v)", request.Policy, err)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"job_id":"42","destination_primary_key_policy_id":"1234567890abcdef1234567890abcdef"}`))
	}))
	defer server.Close()
	client, err := NewAntflyClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"bad", "00000000000000000000000000000000", "1234567890ABCDEF1234567890ABCDEF", requested} {
		job, err := client.Restore(context.Background(), "docs", TableRestoreOptions{
			BackupID: "day", Location: "file:///archives", Connection: "archive", DestinationPrimaryKeyPolicyID: id,
		})
		if id == requested && (err == nil || !strings.Contains(err.Error(), "policy mismatch")) {
			t.Errorf("expected policy mismatch, got %v", err)
		}
		if err == nil || job != nil {
			t.Errorf("accepted mismatched or invalid policy %q", id)
		}
	}
}
