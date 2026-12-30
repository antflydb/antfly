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
	"maps"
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
		"table_manifest_sha256":             {strings.Repeat("a", 64)},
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

func TestPortableTableRestoreAdmission(t *testing.T) {
	pin := strings.Repeat("0123456789abcdef", 4)
	options := TableRestoreOptions{
		BackupID: "daily", Location: "file:///backups", Connection: "archive",
		IdempotencyKey: "original", TableManifestSHA256: pin,
	}
	admitted := map[string]any{
		"job_id": "42", "scope": "table", "table_name": "public.docs", "backup_id": options.BackupID,
		"phase": "queued", "created_at_ms": 1,
		"idempotency_key": options.IdempotencyKey, "table_manifest_sha256": pin,
	}
	reply := admitted
	calls := 0
	transport := admissionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		calls++
		if r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != options.IdempotencyKey || r.GetBody != nil {
			t.Errorf("expected one non-replayable restore POST with its original key")
		}
		var body map[string]any
		if err := stdjson.NewDecoder(r.Body).Decode(&body); err != nil {
			return nil, err
		}
		if _, native := body["destination_primary_key_policy_id"]; native || body["table_manifest_sha256"] != pin {
			t.Errorf("unexpected portable restore request: %v", body)
		}
		w := httptest.NewRecorder()
		w.WriteHeader(http.StatusAccepted)
		if err := stdjson.NewEncoder(w).Encode(reply); err != nil {
			return nil, err
		}
		return w.Result(), nil
	})
	client, err := NewAntflyClient("https://restore.invalid", &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, invalid := range []string{pin[:63], pin + "0", strings.ToUpper(pin), pin[:63] + "g", pin} {
		bad := options
		bad.TableManifestSHA256 = invalid
		if invalid == pin {
			bad.DestinationPrimaryKeyPolicyID = pin[:32]
		}
		if job, err := client.Restore(t.Context(), "docs", bad); err == nil || job != nil || calls != 0 {
			t.Fatalf("invalid pin or conflicting restore sent: %v", err)
		}
	}
	if job, err := client.Restore(t.Context(), "docs", options); err != nil || job.TableManifestSha256 != pin || calls != 1 {
		t.Fatalf("portable manifest admission failed: %v", err)
	}
	for field, values := range map[string][]any{
		"table_manifest_sha256":             {nil, "", strings.Repeat("d", 64), 1},
		"manifest_policy_generation":        {2},
		"destination_primary_key_policy_id": {pin[:32]}, "native_manifest_sha256": {pin},
		"scope": {"cluster"}, "backup_id": {"other"}, "idempotency_key": {"other"},
	} {
		for _, value := range values {
			reply = maps.Clone(admitted)
			if value == nil {
				delete(reply, field)
			} else {
				reply[field] = value
			}
			before := calls
			job, err := client.Restore(t.Context(), "docs", options)
			if job != nil || err == nil || !strings.Contains(err.Error(), "uncertain") || calls != before+1 {
				t.Errorf("invalid %s=%v must require reconciliation without replay: %v", field, value, err)
			}
		}
	}
}

func TestRestoreProgressRetainsAdmission(t *testing.T) {
	pin := strings.Repeat("a", 64)
	accepted := RestoreJob{
		JobId: "9223372036854775807", BackupId: "daily", Scope: oapi.RestoreJobScopeTable,
		TableManifestSha256: pin, CreatedAtMs: 100, IdempotencyKey: "original", Phase: oapi.RestoreJobPhaseQueued,
	}
	completed := accepted
	completed.AttemptId++
	completed.UpdatedAtMs = 102
	completed.Phase = oapi.RestoreJobPhaseSucceeded
	reply := completed
	transport := admissionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			defer r.Body.Close()
		}
		w := httptest.NewRecorder()
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
		}
		if err := stdjson.NewEncoder(w).Encode(reply); err != nil {
			return nil, err
		}
		return w.Result(), nil
	})
	client, err := NewAntflyClient("https://restore.invalid", &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if job, err := client.GetRestoreProgress(t.Context(), &accepted); err != nil || job.Phase != completed.Phase {
		t.Fatalf("failed to observe a new worker: %v", err)
	}
	if _, err := client.Restore(t.Context(), "docs", TableRestoreOptions{
		BackupID: "daily", Location: "file:///backups", Connection: "archive",
	}); err == nil || !strings.Contains(err.Error(), "uncertain") {
		t.Fatal("an unpinned request accepted a table pin")
	}
	if _, err := client.ClusterRestore(t.Context(), ClusterRestoreOptions{
		BackupID: "daily", Location: "file:///backups", Connection: "archive",
	}); err == nil {
		t.Fatal("a cluster request accepted a table pin")
	}
	for _, change := range []func(*RestoreJob){
		func(j *RestoreJob) { j.JobId = "1" },
		func(j *RestoreJob) { j.CreatedAtMs++ },
		func(j *RestoreJob) { j.BackupId = "other" },
		func(j *RestoreJob) { j.TableName = "other" },
		func(j *RestoreJob) { j.Scope = oapi.RestoreJobScopeCluster },
		func(j *RestoreJob) { j.Phase = "unknown" },
		func(j *RestoreJob) { j.IdempotencyKey = "other" },
		func(j *RestoreJob) { j.TableManifestSha256 = "" },
		func(j *RestoreJob) { j.TableManifestSha256 = strings.Repeat("e", 64) },
		func(j *RestoreJob) { j.TableManifestSha256 = strings.Repeat("A", 64) },
		func(j *RestoreJob) { j.DestinationPrimaryKeyPolicyId = pin[:32] },
		func(j *RestoreJob) { j.NativeManifestSha256 = pin },
	} {
		reply = completed
		change(&reply)
		if job, err := client.GetRestoreProgress(t.Context(), &accepted); err == nil || job != nil {
			t.Fatalf("accepted changed observation: %+v", reply)
		}
		if err := VerifyRestoreProgress(&reply, &completed); err == nil {
			t.Fatalf("accepted changed replay: %+v", reply)
		}
	}
	reply = completed
	reply.NativeManifestSha256 = pin
	if _, err := client.GetRestoreJob(t.Context(), accepted.JobId); err == nil {
		t.Fatal("detached observation accepted a mixed manifest")
	}
	if _, err := client.CancelRestoreJob(t.Context(), accepted.JobId); err == nil {
		t.Fatal("cancellation accepted a mixed manifest")
	}
	for _, invalid := range []string{"", "0", "01", "1/2", "18446744073709551615"} {
		malformed := accepted
		malformed.JobId = invalid
		if VerifyRestoreProgress(&malformed, &malformed) == nil {
			t.Errorf("accepted malformed restore ID %q", invalid)
		}
	}
}

func TestRestoreProgressKeepsNativeVerifierSet(t *testing.T) {
	digest := strings.Repeat("a", 64)
	signed := RestoreJob{
		JobId: "123", Scope: oapi.RestoreJobScopeTable, Phase: oapi.RestoreJobPhaseQueued,
		BackupId: "daily", TableName: "docs", DestinationPrimaryKeyPolicyId: digest[:32],
		ManifestPolicyGeneration: 1, NativeManifestSha256: digest, ManifestRepositoryId: digest,
		ManifestMldsaKeySha256: digest, ManifestSlhdsaKeySha256: digest,
	}
	if err := VerifyRestoreProgress(&signed, &signed); err != nil {
		t.Fatal(err)
	}
	other := strings.Repeat("e", 64)
	for _, change := range []func(*RestoreJob){
		func(j *RestoreJob) { j.NativeManifestSha256 = other },
		func(j *RestoreJob) { j.ManifestRepositoryId = other },
		func(j *RestoreJob) { j.ManifestMldsaKeySha256 = other },
		func(j *RestoreJob) { j.ManifestSlhdsaKeySha256 = other },
		func(j *RestoreJob) { j.ManifestPolicyGeneration++ },
		func(j *RestoreJob) { j.DestinationPrimaryKeyPolicyId = other[:32] },
	} {
		changed := signed
		change(&changed)
		if VerifyRestoreProgress(&signed, &changed) == nil {
			t.Errorf("accepted changed verifier state: %+v", changed)
		}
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
