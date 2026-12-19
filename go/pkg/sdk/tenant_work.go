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

// TenantSQLJob is the status of one server-managed statement. IDs are
// scoped to the submitting credential, its grant incarnation and the table.
type TenantSQLJob struct {
	ID           string `json:"id"`
	Status       string `json:"status"`
	RowsAffected int    `json:"rows_affected"`
}

var tenantJobID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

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
		return errors.New("invalid tenant maintenance result")
	}
	return nil
}

func (c *AntflyClient) tenantSQLJob(ctx context.Context, table, command, id, statement string, params []json.RawMessage) (*TenantSQLJob, error) {
	if !tenantJobID.MatchString(id) {
		return nil, errors.New("invalid tenant job id")
	}
	input := struct {
		ID         string            `json:"id"`
		Statement  string            `json:"statement,omitempty"`
		Parameters []json.RawMessage `json:"parameters,omitempty"`
	}{id, statement, params}
	job := TenantSQLJob{RowsAffected: -1}
	if err := c.tenantWork(ctx, table, command, "job", input, &job); err != nil {
		return nil, err
	}
	if job.ID != id || job.RowsAffected < 0 || job.RowsAffected > 128 || (job.Status != "completed" && job.RowsAffected != 0) {
		return nil, errors.New("inconsistent tenant job result")
	}
	switch job.Status {
	case "pending", "completed", "failed", "canceled":
		return &job, nil
	default:
		return nil, errors.New("unknown tenant job state")
	}
}

// SubmitTenantSQLJob durably queues one single-table statement. After an
// uncertain reply use TenantSQLJobStatus with the original ID.
func (c *AntflyClient) SubmitTenantSQLJob(ctx context.Context, table, id, statement string, params ...json.RawMessage) (*TenantSQLJob, error) {
	if len(statement) == 0 || len(statement) > 32768 {
		return nil, errors.New("invalid tenant job statement")
	}
	return c.tenantSQLJob(ctx, table, "SUBMIT TENANT JOB", id, statement, params)
}

// TenantSQLJobStatus also requests a new execution attempt for pending work.
func (c *AntflyClient) TenantSQLJobStatus(ctx context.Context, table, id string) (*TenantSQLJob, error) {
	return c.tenantSQLJob(ctx, table, "TENANT JOB STATUS", id, "", nil)
}

// CancelTenantSQLJob competes atomically with completion. Inspect the status
// to determine which operation committed.
func (c *AntflyClient) CancelTenantSQLJob(ctx context.Context, table, id string) (*TenantSQLJob, error) {
	return c.tenantSQLJob(ctx, table, "CANCEL TENANT JOB", id, "", nil)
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
	case "cutover", "caught_up":
		if result.Sequence != result.Head || cutover && result.Status != "cutover" {
			return nil, errors.New("incomplete tenant replica position")
		}
	default:
		return nil, errors.New("unknown tenant replica state")
	}
	return &result, nil
}

// SyncTenantReplica advances one bounded copy or replay step.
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
		case "cutover":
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
// This is a permanent handoff. Reissue after a lost reply to check its state.
func (c *AntflyClient) CutoverTenantReplica(ctx context.Context, source, target string) (*TenantReplicaProgress, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		progress, err := c.advanceTenantReplica(ctx, source, target, true)
		if err != nil || progress.Status == "cutover" {
			return progress, err
		}
	}
}
