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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"time"

	jsonv2 "github.com/go-json-experiment/json"
)

// TenantTransform runs in a trusted worker, outside Antfly. Return one
// nonempty JSON object of scalar replacements for each input, in order.
type TenantTransform func(context.Context, []json.RawMessage) ([]json.RawMessage, error)

type TenantTransformResult struct {
	RowsAffected int  `json:"rows_affected"`
	Pending      bool `json:"pending"`
}

// TransformTenantDocuments loads authorized images and publishes patches
// only if the grant, schema, policy, stream and input versions still agree.
// Errors after submission can follow a commit. Check the destination before retrying.
func (c *AntflyClient) TransformTenantDocuments(ctx context.Context, table string, keys []string, run TenantTransform) (*TenantTransformResult, error) {
	return c.transformTenantDocuments(ctx, table, keys, "", run)
}

// TenantTransformRegistry binds operator-selected functions to one client,
// tenant and table. The server checks the grant at prepare and publish time.
// An allowed name does not attest to which code ran on the worker.
type TenantTransformRegistry struct {
	client    *AntflyClient
	partition TenantPartition
	table     string
	functions map[string]TenantTransform
}

func (c *AntflyClient) NewTenantTransformRegistry(tenant, table string, functions map[string]TenantTransform) (*TenantTransformRegistry, error) {
	part, err := NewTenantPartition(tenant)
	if c == nil || err != nil || !tenantIdentifier.MatchString(table) || len(functions) == 0 {
		return nil, errors.New("invalid tenant transform registry")
	}
	for name, run := range functions {
		if !tenantJobID.MatchString(name) || run == nil {
			return nil, errors.New("invalid tenant transform registration")
		}
	}
	return &TenantTransformRegistry{client: c, partition: part, table: table, functions: maps.Clone(functions)}, nil
}

// Run resolves a registered name and converts local document IDs to scoped keys.
func (r *TenantTransformRegistry) Run(ctx context.Context, name string, localIDs []string) (*TenantTransformResult, error) {
	if r == nil || r.functions[name] == nil || len(localIDs) == 0 || len(localIDs) > 16 {
		return nil, errors.New("unknown tenant transform or invalid input")
	}
	keys := make([]string, len(localIDs))
	for i, id := range localIDs {
		key, err := r.partition.Key(id)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	return r.client.transformTenantDocuments(ctx, r.table, keys, name, r.functions[name])
}

func (c *AntflyClient) transformTenantDocuments(ctx context.Context, table string, keys []string, name string, run TenantTransform) (*TenantTransformResult, error) {
	if run == nil || len(keys) > 16 || validateTenantIndexPage(table, keys) != nil {
		return nil, errors.New("invalid tenant transform")
	}
	const command = "TRANSFORM TENANT DOCUMENTS"
	input := struct {
		Transform   string            `json:"transform,omitempty"`
		Keys        []string          `json:"keys"`
		Observation string            `json:"observation,omitempty"`
		Patches     []json.RawMessage `json:"patches,omitempty"`
	}{Keys: slices.Clone(keys), Transform: name}
	var prepared struct {
		Observation string            `json:"observation"`
		Documents   []json.RawMessage `json:"documents"`
	}
	if err := c.tenantWork(ctx, table, command, "transform", input, &prepared); err != nil {
		return nil, err
	}
	if prepared.Observation == "" || len(prepared.Documents) != len(input.Keys) {
		return nil, errTenantDelivery
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	patches, err := run(ctx, prepared.Documents)
	if err != nil {
		return nil, err
	}
	if len(patches) != len(input.Keys) {
		return nil, errors.New("tenant transform returned incorrect patch count")
	}
	input.Observation = prepared.Observation
	input.Patches = patches
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var result TenantTransformResult
	if err := c.tenantWork(ctx, table, command, "transform", input, &result); err != nil {
		return nil, err
	}
	if result.RowsAffected != len(input.Keys) {
		return nil, errTenantDelivery
	}
	return &result, nil
}

type transformOutput struct{ buffer bytes.Buffer }

func (w *transformOutput) Write(b []byte) (int, error) {
	if len(b) > (1<<20)-w.buffer.Len() {
		return 0, errors.New("tenant transform output exceeds 1 MiB")
	}
	return w.buffer.Write(b)
}

// TenantExecutable selects an operator-installed trusted program on the
// worker. Choose a fixed absolute path independently of any tenant input.
// Run the worker in its own OS sandbox. This helper does not isolate the
// program from files, networks or other resources available to its user.
// It passes JSON on stdin and reads JSON patches from stdout.
func TenantExecutable(path string, timeout time.Duration) (TenantTransform, error) {
	if !filepath.IsAbs(path) || timeout <= 0 {
		return nil, errors.New("tenant executable requires an absolute path and timeout")
	}
	return func(ctx context.Context, docs []json.RawMessage) ([]json.RawMessage, error) {
		body, err := json.Marshal(struct {
			Documents []json.RawMessage `json:"documents"`
		}{docs})
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		var stdout transformOutput
		cmd := exec.CommandContext(ctx, path)
		cmd.Env = []string{}
		cmd.Dir = filepath.Dir(path)
		cmd.Stdin = bytes.NewReader(body)
		cmd.Stdout = &stdout
		cmd.WaitDelay = time.Second
		if err := cmd.Run(); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, errors.New("tenant executable failed")
		}
		var result struct {
			Patches []json.RawMessage `json:"patches"`
		}
		if jsonv2.Unmarshal(stdout.buffer.Bytes(), &result, jsonv2.RejectUnknownMembers(true)) != nil || len(result.Patches) != len(docs) {
			return nil, errors.New("invalid tenant executable result")
		}
		return result.Patches, nil
	}, nil
}
