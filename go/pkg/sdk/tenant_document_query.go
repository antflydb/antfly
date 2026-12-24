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
	"fmt"
	"net/http"
	"unicode/utf8"
)

// TenantDocumentQuery targets the isolated document API. Indexed allows
// approximate vector or hybrid candidates. IndexStats requires full tenant
// visibility. AuditRecall compares the returned page with exhaustive top K.
type TenantDocumentQuery struct {
	// FullText runs the configured native text predicate, without ranking.
	FullText    string    `json:"full_text,omitempty"`
	Text        string    `json:"text,omitempty"`
	Vector      []float32 `json:"vector,omitempty"`
	Indexed     bool      `json:"indexed,omitempty"`
	IndexStats  bool      `json:"index_stats,omitempty"`
	AuditRecall bool      `json:"audit_recall,omitempty"`
	Fields      []string  `json:"fields,omitempty"`
	Limit       int       `json:"limit,omitempty"`
	Offset      int       `json:"offset,omitempty"`
	Count       bool      `json:"count,omitempty"`
}

// TenantDocumentIndexStats describes one table and tenant at one stream
// sequence. Maintenance counters cover the current generation. PostingBytes
// counts logical key and term bytes, excluding storage engine overhead.
type TenantDocumentIndexStats struct {
	Plan              string   `json:"plan"`
	Secondary         bool     `json:"secondary,omitempty"`
	Sequence          uint64   `json:"sequence"`
	Generation        uint64   `json:"generation"`
	Complete          bool     `json:"complete"`
	Documents         uint64   `json:"documents"`
	Labels            uint64   `json:"labels"`
	Vectors           uint64   `json:"vectors"`
	Postings          uint64   `json:"postings"`
	PostingBytes      uint64   `json:"posting_bytes"`
	Partitioned       bool     `json:"partitioned"`
	PartitionedLists  uint64   `json:"partitioned_lists"`
	MaintenanceBytes  uint64   `json:"maintenance_bytes"`
	MaintenanceWrites uint64   `json:"maintenance_writes"`
	MaintenanceNS     uint64   `json:"maintenance_ns"`
	IndexReads        uint64   `json:"index_reads"`
	IndexBytesRead    uint64   `json:"index_bytes_read"`
	Candidates        uint64   `json:"candidates"`
	DenseRead         bool     `json:"dense_read"`
	Visible           uint64   `json:"visible"`
	ElapsedNS         uint64   `json:"elapsed_ns"`
	RecallAtK         *float64 `json:"recall_at_k,omitempty"`
}

// TenantDocumentResult contains one table's hits and optional tenant diagnostics.
type TenantDocumentResult struct {
	QueryResult
	IndexStats *TenantDocumentIndexStats `json:"index_stats,omitempty"`
}

// QueryTenantDocuments uses the authenticated tenant on the table route.
// An incomplete index can select an exhaustive scan within the server limits.
func (c *AntflyClient) QueryTenantDocuments(ctx context.Context, table string, q TenantDocumentQuery) (*TenantDocumentResult, error) {
	if !tenantIdentifier.MatchString(table) || !utf8.ValidString(q.Text) || len(q.Text) > 4096 ||
		!utf8.ValidString(q.FullText) || len(q.FullText) > 4096 ||
		q.FullText != "" && (q.Text != "" || len(q.Vector) != 0 || q.Indexed) ||
		len(q.Fields) > 128 || q.Limit < 0 || q.Limit > 1000 || q.Offset < 0 || q.Offset > 4096 ||
		len(q.Vector) > 16384 || (q.Indexed && (q.Text == "" && len(q.Vector) == 0 || len(q.Vector) > 1024)) {
		return nil, errors.New("invalid tenant document query")
	}
	if q.AuditRecall && (!q.IndexStats || !q.Indexed || len(q.Vector) == 0 || q.Offset != 0 || q.Count) {
		return nil, errors.New("recall auditing requires an indexed vector query with statistics and zero offset")
	}
	// Bound the raw field bytes before Marshal allocates escaped JSON.
	const maxQueryBytes = 65536
	remaining := maxQueryBytes
	for _, field := range q.Fields {
		if len(field) > remaining {
			return nil, errors.New("tenant document query too large")
		}
		remaining -= len(field)
		if !utf8.ValidString(field) {
			return nil, errors.New("invalid tenant document field")
		}
	}
	body, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	if len(body) > maxQueryBytes {
		return nil, errors.New("tenant document query too large")
	}
	resp, err := c.client.QueryTableWithBody(ctx, table, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tenant document query failed: %w", readErrorResponse(resp))
	}
	data, overflow, err := readLimitedBody(resp.Body, 32<<20)
	if err != nil {
		return nil, err
	}
	var envelope struct {
		Responses []QueryResult             `json:"responses"`
		Stats     *TenantDocumentIndexStats `json:"index_stats"`
	}
	if overflow {
		return nil, errors.New("tenant document response exceeds 32 MiB")
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("decoding tenant document response: %w", err)
	}
	if len(envelope.Responses) != 1 || envelope.Responses[0].Status != http.StatusOK ||
		envelope.Responses[0].Table != table || q.IndexStats != (envelope.Stats != nil) {
		return nil, errors.New("invalid tenant document response")
	}
	if s := envelope.Stats; s != nil {
		if s.Plan == "" || s.Visible > s.Candidates || s.Generation > s.Sequence ||
			(s.Plan != "scan" && !s.Complete) || (s.RecallAtK != nil) != q.AuditRecall ||
			(s.RecallAtK != nil && (*s.RecallAtK < 0 || *s.RecallAtK > 1)) {
			return nil, errors.New("inconsistent tenant document index statistics")
		}
	}
	return &TenantDocumentResult{QueryResult: envelope.Responses[0], IndexStats: envelope.Stats}, nil
}
