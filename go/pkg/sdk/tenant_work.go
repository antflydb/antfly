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

package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"time"
)

// TenantJobRequest specifies one durable operation. SQL jobs must declare
// every joined source in ReadTables. Index jobs use Keys. A wasm job also
// takes a core module in Module and transforms up to 16 keys. Replica jobs use
// Source and run until caught up (sync), canceled or handed off (replicate),
// or ownership has transferred (cutover).
type TenantJobRequest struct {
	ID         string            `json:"id"`
	Task       string            `json:"task,omitempty"`
	Statement  string            `json:"statement,omitempty"`
	Parameters []json.RawMessage `json:"parameters,omitempty"`
	ReadTables []string          `json:"read_tables,omitempty"`
	Keys       []string          `json:"keys,omitempty"`
	Module     []byte            `json:"module,omitempty"`
	Source     string            `json:"source,omitempty"`
}

// TenantSQLJob reports a server-managed operation. RowsAffected accumulates
// across committed replica steps, including when later canceled. IDs are
// scoped to the submitting credential, its grant incarnation and the table.
type TenantSQLJob struct {
	Task         string `json:"task"`
	ID           string `json:"id"`
	Status       string `json:"status"`
	RowsAffected int    `json:"rows_affected"`
}

var tenantJobID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

var errInvalidTenantResult = errors.New("invalid tenant maintenance result")

func (c *AntflyClient) tenantWork(ctx context.Context, table, command, column string, input, output any) error {
	if !tenantIdentifier.MatchString(table) {
		return errors.New("invalid tenant table")
	}
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	target, _ := json.Marshal(table)
	resp, err := c.ExecuteSQL(ctx, SQLRequest{Statement: command + " $1 ON $2", Parameters: []json.RawMessage{data, target}})
	if err != nil {
		return err
	}
	var raw string
	if len(resp.Rows) != 1 || len(resp.Rows[0]) != 1 || len(resp.Columns) != 1 || resp.Columns[0].Name != column || json.Unmarshal(resp.Rows[0][0], &raw) != nil || json.Unmarshal([]byte(raw), output) != nil {
		return errInvalidTenantResult
	}
	return nil
}

func (c *AntflyClient) tenantSQLJob(ctx context.Context, table, command string, input TenantJobRequest) (*TenantSQLJob, error) {
	if !tenantJobID.MatchString(input.ID) {
		return nil, errors.New("invalid tenant job id")
	}
	job := TenantSQLJob{RowsAffected: -1, Task: "sql"}
	if err := c.tenantWork(ctx, table, command, "job", input, &job); err != nil {
		return nil, err
	}
	expected := input.Task
	if expected == "" && input.Statement != "" {
		expected = "sql"
	}
	if job.ID != input.ID || job.RowsAffected < 0 || expected != "" && job.Task != expected {
		return nil, errors.New("inconsistent tenant job result")
	}
	switch job.Task {
	case "sql", "index", "wasm":
		limit := 4096
		if job.Task == "index" {
			limit = 128
		} else if job.Task == "wasm" {
			limit = 16
		}
		if job.RowsAffected > limit || job.Status != "completed" && job.RowsAffected != 0 {
			return nil, errors.New("invalid tenant job count")
		}
	case "sync", "replicate", "cutover":
	default:
		return nil, errors.New("unknown tenant job task")
	}
	switch job.Status {
	case "pending", "completed", "failed", "canceled":
		return &job, nil
	default:
		return nil, errors.New("unknown tenant job state")
	}
}

// SubmitTenantJob queues one operation. After an uncertain reply use
// TenantSQLJobStatus with the original ID.
func (c *AntflyClient) SubmitTenantJob(ctx context.Context, table string, input TenantJobRequest) (*TenantSQLJob, error) {
	invalid := errors.New("invalid tenant job arguments")
	if input.Task != "" && input.Task != "sql" && (input.Statement != "" || len(input.Parameters)+len(input.ReadTables) > 0) {
		return nil, invalid
	}
	if input.Task != "wasm" && len(input.Module) > 0 {
		return nil, invalid
	}
	if input.Task != "index" && input.Task != "wasm" && len(input.Keys) > 0 {
		return nil, invalid
	}
	switch input.Task {
	case "", "sql":
		if len(input.Statement) == 0 || len(input.Statement) > 32768 || len(input.ReadTables) > 8 || input.Source != "" {
			return nil, invalid
		}
		seen := map[string]bool{table: true}
		for _, source := range input.ReadTables {
			if !tenantIdentifier.MatchString(source) || seen[source] {
				return nil, invalid
			}
			seen[source] = true
		}
	case "wasm":
		if len(input.Module) < 8 || len(input.Module) > 32768 || string(input.Module[:8]) != "\x00asm\x01\x00\x00\x00" || len(input.Keys) > 16 {
			return nil, invalid
		}
		fallthrough
	case "index":
		if input.Source != "" || validateTenantIndexPage(table, input.Keys) != nil {
			return nil, invalid
		}
	case "sync", "replicate", "cutover":
		if input.Source == table || !tenantIdentifier.MatchString(input.Source) {
			return nil, invalid
		}
	default:
		return nil, invalid
	}
	return c.tenantSQLJob(ctx, table, "SUBMIT TENANT JOB", input)
}

// SubmitTenantSQLJob queues one single-table SQL statement.
func (c *AntflyClient) SubmitTenantSQLJob(ctx context.Context, table, id, statement string, params ...json.RawMessage) (*TenantSQLJob, error) {
	return c.SubmitTenantJob(ctx, table, TenantJobRequest{ID: id, Statement: statement, Parameters: params})
}

// TenantSQLJobStatus also requests a new execution attempt for pending work.
func (c *AntflyClient) TenantSQLJobStatus(ctx context.Context, table, id string) (*TenantSQLJob, error) {
	return c.tenantSQLJob(ctx, table, "TENANT JOB STATUS", TenantJobRequest{ID: id})
}

// CancelTenantSQLJob competes atomically with completion. Inspect the status
// to determine which operation committed.
func (c *AntflyClient) CancelTenantSQLJob(ctx context.Context, table, id string) (*TenantSQLJob, error) {
	return c.tenantSQLJob(ctx, table, "CANCEL TENANT JOB", TenantJobRequest{ID: id})
}

// TenantReplicaProgress reports the source position observed by one step.
// A caught-up copy can lag again immediately until cutover commits.
type TenantReplicaProgress struct {
	Status       string `json:"status"`
	Sequence     uint64 `json:"sequence"`
	Head         uint64 `json:"head"`
	RowsAffected int    `json:"rows_affected"`
}

func (c *AntflyClient) advanceTenantReplica(ctx context.Context, source, target string, cutover bool) (*TenantReplicaProgress, error) {
	if !tenantIdentifier.MatchString(source) || source == target {
		return nil, errors.New("invalid replica source")
	}
	command := "SYNC TENANT REPLICA"
	if cutover {
		command = "CUTOVER TENANT REPLICA"
	}
	result := TenantReplicaProgress{RowsAffected: -1}
	if err := c.tenantWork(ctx, target, command, "replica", map[string]string{"source": source}, &result); err != nil {
		return nil, err
	}
	if result.Sequence > result.Head || result.RowsAffected < 0 || result.RowsAffected > 128 {
		return nil, errors.New("invalid tenant replica position")
	}
	switch result.Status {
	case "copying", "replaying":
	case "retiring", "retired":
		if cutover || result.Sequence != result.Head {
			return nil, errors.New("invalid retirement progress")
		}
	case "cutover", "caught_up":
		if result.Sequence != result.Head {
			return nil, errors.New("incomplete tenant replica position")
		}
	default:
		return nil, errors.New("unknown tenant replica state")
	}
	return &result, nil
}

// SyncTenantReplica advances one externally driven copy or replay step.
// Catalog pairs with managed_workers enabled advance through their ticket.
func (c *AntflyClient) SyncTenantReplica(ctx context.Context, source, target string) (*TenantReplicaProgress, error) {
	return c.advanceTenantReplica(ctx, source, target, false)
}

// RunTenantReplica keeps a configured target current until cutover, context
// cancellation or an error. Restarting resumes from the private checkpoint.
func (c *AntflyClient) RunTenantReplica(ctx context.Context, source, target string, idle time.Duration) error {
	if idle <= 0 {
		return errors.New("invalid tenant replica interval")
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		progress, err := c.SyncTenantReplica(ctx, source, target)
		if err != nil {
			return err
		}
		switch progress.Status {
		case "cutover", "retired":
			return nil
		case "caught_up":
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(idle):
			}
		}
	}
}

// CutoverTenantReplica catches up and atomically transfers tenant writes.
// Reissue after a lost reply to check its state. For an externally driven
// group, stage all members with SyncTenantReplica before requesting cutover.
func (c *AntflyClient) CutoverTenantReplica(ctx context.Context, source, target string) (*TenantReplicaProgress, error) {
	confirming := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		progress, err := c.advanceTenantReplica(ctx, source, target, true)
		if err != nil || progress.Status == "cutover" {
			return progress, err
		}
		// A grouped handoff needs a quiet step after the last page has
		// committed. Never treat catch-up itself as an owner change, or
		// poll an index-only copy forever waiting for a handoff.
		if confirming && progress.Status == "caught_up" {
			return nil, errors.New("tenant replica caught up without confirming cutover")
		}
		confirming = progress.Status == "caught_up"
	}
}
