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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

const (
	// DefaultWriteMaxRequestBytes bounds encoded SDK write request bodies.
	// Call write APIs with options and a larger value for intentionally large
	// imports.
	DefaultWriteMaxRequestBytes int64 = 64 << 20
	// DefaultWriteMaxResponseBytes bounds write API response bodies. These
	// endpoints should return small count/error payloads, so large responses are
	// treated as protocol errors.
	DefaultWriteMaxResponseBytes int64 = 1 << 20
)

// WriteOptions controls request and response bounds for write APIs.
// Non-positive values use SDK defaults.
type WriteOptions struct {
	MaxRequestBytes  int64
	MaxResponseBytes int64
}

func normalizeWriteOptions(opts WriteOptions) WriteOptions {
	if opts.MaxRequestBytes <= 0 {
		opts.MaxRequestBytes = DefaultWriteMaxRequestBytes
	}
	if opts.MaxResponseBytes <= 0 {
		opts.MaxResponseBytes = DefaultWriteMaxResponseBytes
	}
	return opts
}

type limitedWriter struct {
	w       io.Writer
	max     int64
	written int64
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.max <= 0 {
		return w.w.Write(p)
	}
	remaining := w.max - w.written
	if remaining <= 0 {
		return 0, fmt.Errorf("encoded request exceeded %d bytes", w.max)
	}
	if int64(len(p)) > remaining {
		n, err := w.w.Write(p[:remaining])
		w.written += int64(n)
		if err != nil {
			return n, err
		}
		return n, fmt.Errorf("encoded request exceeded %d bytes", w.max)
	}
	n, err := w.w.Write(p)
	w.written += int64(n)
	return n, err
}

func boundedJSONBody(v any, maxBytes int64) (*bytes.Buffer, error) {
	var body bytes.Buffer
	w := io.Writer(&body)
	if maxBytes > 0 {
		w = &limitedWriter{w: &body, max: maxBytes}
	}
	if err := json.NewEncoder(w).Encode(v); err != nil {
		return nil, err
	}
	return &body, nil
}

// readSSEEvents reads SSE events from a reader and yields (eventType, data) pairs.
// Events are parsed from "event: <type>" and "data: <content>" lines.
func readSSEEvents(r io.Reader) iter.Seq2[string, string] {
	return func(yield func(string, string) bool) {
		buf := make([]byte, 4096)
		var partial string // buffer for incomplete lines across reads
		var currentEvent string
		for {
			n, err := r.Read(buf)
			if n > 0 {
				chunk := partial + string(buf[:n])
				lines := strings.Split(chunk, "\n")
				// Last element may be incomplete; save for next read
				partial = lines[len(lines)-1]
				for _, line := range lines[:len(lines)-1] {
					if after, ok := strings.CutPrefix(line, "event: "); ok {
						currentEvent = strings.TrimSpace(after)
					} else if after, ok := strings.CutPrefix(line, "data: "); ok {
						if !yield(currentEvent, after) {
							return
						}
					}
				}
			}
			if err != nil {
				return
			}
		}
	}
}

// Query executes queries against a table
func (c *AntflyClient) Query(ctx context.Context, opts ...QueryRequest) (*QueryResponses, error) {
	request := bytes.NewBuffer(nil)
	e := json.NewEncoder(request)
	for _, opt := range opts {
		// Validate options
		hasEmbeddingQuery := opt.SemanticSearch != "" || len(opt.Embeddings) > 0
		if len(opt.Indexes) > 0 && !hasEmbeddingQuery {
			return nil, errors.New("semantic_search or embeddings required when indexes are specified")
		}
		if hasEmbeddingQuery && opt.Offset > 0 {
			return nil, errors.New("offset not available for semantic_search or embeddings")
		}

		// MarshalJSON now handles the conversion to oapi.QueryRequest automatically
		if err := e.Encode(opt); err != nil {
			return nil, fmt.Errorf("marshalling query: %w", err)
		}
	}

	resp, err := c.client.GlobalQueryWithBody(ctx, "application/json", request)
	if err != nil {
		return nil, fmt.Errorf("sending query request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("query failed: %w", readErrorResponse(resp))
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}

	var result QueryResponses
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("parsing result: %w", err)
	}
	if err := validateQueryGraphResponses(opts, &result); err != nil {
		return nil, fmt.Errorf("validating query response: %w", err)
	}

	return &result, nil
}

// Batch performs a batch operation on a table
func (c *AntflyClient) Batch(ctx context.Context, tableName string, request BatchRequest) (*BatchResult, error) {
	return c.BatchWithOptions(ctx, tableName, request, WriteOptions{})
}

// BatchWithOptions performs a batch operation on a table with request and
// response size bounds.
func (c *AntflyClient) BatchWithOptions(ctx context.Context, tableName string, request BatchRequest, opts WriteOptions) (*BatchResult, error) {
	opts = normalizeWriteOptions(opts)
	batchBody, err := boundedJSONBody(request, opts.MaxRequestBytes)
	if err != nil {
		return nil, fmt.Errorf("marshalling batch request: %w", err)
	}

	resp, err := c.client.BatchWriteWithBody(ctx, tableName, "application/json", batchBody)
	if err != nil {
		return nil, fmt.Errorf("batch operation failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("batch failed: %w", readErrorResponse(resp))
	}

	respBody, truncated, err := readLimitedBody(resp.Body, opts.MaxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("batch response exceeded %d bytes", opts.MaxResponseBytes)
	}

	var result BatchResult
	if len(respBody) > 0 {
		if err := json.Unmarshal(respBody, &result); err != nil {
			// If unmarshaling fails, return a basic result
			result = BatchResult{
				Inserted: len(request.Inserts),
				Deleted:  len(request.Deletes),
			}
		}
	} else {
		// No response body, return counts from request
		result = BatchResult{
			Inserted: len(request.Inserts),
			Deleted:  len(request.Deletes),
		}
	}

	if result.Status == "" {
		if resp.StatusCode == http.StatusAccepted {
			result.Status = "committed_pending"
		} else {
			result.Status = "committed"
		}
	}

	return &result, nil
}

// LinearMerge performs a stateless linear merge of sorted records from an external source.
// Records are upserted, and any Antfly records in the key range that are absent from the
// input are deleted. Supports progressive pagination for large datasets.
//
// WARNING: Not safe for concurrent merge operations with overlapping ranges.
// Designed as a sync/import API for single-client use.
func (c *AntflyClient) LinearMerge(ctx context.Context, tableName string, request LinearMergeRequest) (*LinearMergeResult, error) {
	return c.LinearMergeWithOptions(ctx, tableName, request, WriteOptions{})
}

// LinearMergeWithOptions performs a stateless linear merge with request and
// response size bounds.
func (c *AntflyClient) LinearMergeWithOptions(ctx context.Context, tableName string, request LinearMergeRequest, opts WriteOptions) (*LinearMergeResult, error) {
	opts = normalizeWriteOptions(opts)
	body, err := boundedJSONBody(request, opts.MaxRequestBytes)
	if err != nil {
		return nil, fmt.Errorf("marshalling linear merge request: %w", err)
	}

	resp, err := c.client.LinearMergeWithBody(ctx, tableName, "application/json", body)
	if err != nil {
		return nil, fmt.Errorf("linear merge operation failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("linear merge failed: %w", readErrorResponse(resp))
	}

	respBody, truncated, err := readLimitedBody(resp.Body, opts.MaxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("linear merge response exceeded %d bytes", opts.MaxResponseBytes)
	}

	var result LinearMergeResult
	if len(respBody) > 0 {
		if err := json.Unmarshal(respBody, &result); err != nil {
			return nil, fmt.Errorf("parsing linear merge result: %w", err)
		}
	}

	return &result, nil
}

// ExecuteLinearMergeOptions configures ExecuteLinearMerge behavior.
type ExecuteLinearMergeOptions struct {
	// DryRun previews changes without applying them.
	DryRun bool
	// SyncLevel controls how long the server waits for indexes before responding.
	SyncLevel SyncLevel
	// WriteOptions controls per-request and per-response byte limits. Non-positive
	// values use SDK defaults.
	WriteOptions WriteOptions
	// OnBatch is called after each batch completes. If nil, progress is silent.
	OnBatch func(batch int, result *LinearMergeResult)
}

// ExecuteLinearMergeResult holds the accumulated result of all batches.
type ExecuteLinearMergeResult struct {
	Upserted int
	Skipped  int
	Deleted  int
	Batches  int
}

// LinearMergeRecords is a page of document objects keyed by document ID.
// The public linear-merge API intentionally excludes scalar and array values:
// every value must be a JSON object that Antfly can index as a document.
type LinearMergeRecords map[string]map[string]any

// ExecuteLinearMerge performs a full linear merge by iterating over pages of
// records, chaining cursors between pages, and running a final cleanup pass
// to delete orphaned records beyond the last page.
//
// Each page yielded by the iterator is a map of {docID: record}. Pages must
// be yielded in ascending document ID order. The caller controls page size
// and can stream pages from any source (JSON decoder, database cursor, etc.)
// without loading the entire dataset into memory.
func (c *AntflyClient) ExecuteLinearMerge(ctx context.Context, tableName string, pages iter.Seq[LinearMergeRecords], opts ExecuteLinearMergeOptions) (*ExecuteLinearMergeResult, error) {
	result := &ExecuteLinearMergeResult{}
	cursor := ""

	for page := range pages {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if len(page) == 0 {
			continue
		}

		batchResult, err := c.LinearMergeWithOptions(ctx, tableName, LinearMergeRequest{
			Records:      page,
			LastMergedId: cursor,
			DryRun:       opts.DryRun,
			SyncLevel:    opts.SyncLevel,
		}, opts.WriteOptions)
		if err != nil {
			return result, fmt.Errorf("batch %d failed: %w", result.Batches+1, err)
		}

		if batchResult.NextCursor != "" {
			cursor = batchResult.NextCursor
		}

		result.Upserted += batchResult.Upserted
		result.Skipped += batchResult.Skipped
		result.Deleted += batchResult.Deleted
		result.Batches++

		if opts.OnBatch != nil {
			opts.OnBatch(result.Batches, batchResult)
		}
	}

	// Final cleanup: delete orphaned records beyond the last cursor
	if cursor != "" && !opts.DryRun {
		cleanupResult, err := c.LinearMergeWithOptions(ctx, tableName, LinearMergeRequest{
			Records:      LinearMergeRecords{},
			LastMergedId: cursor,
			SyncLevel:    opts.SyncLevel,
		}, opts.WriteOptions)
		if err != nil {
			return result, fmt.Errorf("final cleanup failed: %w", err)
		}
		result.Deleted += cleanupResult.Deleted
	}

	return result, nil
}

// LinearMergePageOptions controls sorted linear-merge page construction.
type LinearMergePageOptions struct {
	// MaxRecords is the maximum records per page. Non-positive values use all
	// records in one page unless MaxRequestBytes forces a split.
	MaxRecords int
	// MaxRequestBytes is the encoded linear-merge request budget per page.
	// Non-positive values disable byte-aware splitting.
	MaxRequestBytes int64
	// DryRun and SyncLevel are included in the request-size estimate so callers
	// can use the same options with ExecuteLinearMerge.
	DryRun    bool
	SyncLevel SyncLevel
}

// SortedLinearMergePages builds sorted linear-merge pages that respect both a
// record-count cap and an encoded request-size cap. It is intended for examples
// and import tools that hold the input set in memory and want to stay below API
// payload limits with margin.
func SortedLinearMergePages(records LinearMergeRecords, opts LinearMergePageOptions) ([]LinearMergeRecords, error) {
	if len(records) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(records))
	longestID := 0
	for id := range records {
		ids = append(ids, id)
		if len(id) > longestID {
			longestID = len(id)
		}
	}
	slices.Sort(ids)

	maxRecords := opts.MaxRecords
	if maxRecords <= 0 {
		maxRecords = len(records)
	}
	pageCapacity := min(maxRecords, len(records))
	cursorEstimate := strings.Repeat("x", longestID)
	pages := make([]LinearMergeRecords, 0, (len(records)+maxRecords-1)/maxRecords)
	page := make(LinearMergeRecords, pageCapacity)
	sizer, err := newLinearMergeRequestSizer(cursorEstimate, opts.DryRun, opts.SyncLevel)
	if err != nil {
		return nil, err
	}
	pageRecordBytes := int64(0)

	for _, id := range ids {
		if len(page) >= maxRecords {
			if err := validateLinearMergePageSize(page, cursorEstimate, opts); err != nil {
				return nil, err
			}
			pages = append(pages, page)
			page = make(LinearMergeRecords, pageCapacity)
			pageRecordBytes = 0
		}

		entrySize, err := linearMergeRecordEntrySize(id, records[id])
		if err != nil {
			return nil, err
		}
		candidateSize := sizer.requestSize(pageRecordBytes, len(page), entrySize)
		if opts.MaxRequestBytes > 0 && len(page) > 0 {
			if candidateSize > opts.MaxRequestBytes {
				if err := validateLinearMergePageSize(page, cursorEstimate, opts); err != nil {
					return nil, err
				}
				pages = append(pages, page)
				page = make(LinearMergeRecords, pageCapacity)
				pageRecordBytes = 0
				candidateSize = sizer.requestSize(0, 0, entrySize)
			}
		}

		if opts.MaxRequestBytes > 0 && candidateSize > opts.MaxRequestBytes {
			size, err := linearMergeRequestSize(LinearMergeRecords{id: records[id]}, cursorEstimate, opts.DryRun, opts.SyncLevel)
			if err != nil {
				return nil, err
			}
			if size > opts.MaxRequestBytes {
				return nil, fmt.Errorf("linear merge record %q encodes to %d bytes, exceeding max request size %d", id, size, opts.MaxRequestBytes)
			}
		}
		page[id] = records[id]
		pageRecordBytes += entrySize
	}

	if len(page) > 0 {
		if err := validateLinearMergePageSize(page, cursorEstimate, opts); err != nil {
			return nil, err
		}
		pages = append(pages, page)
	}
	return pages, nil
}

type linearMergeRequestSizer struct {
	emptyRequestBytes int64
}

func newLinearMergeRequestSizer(lastMergedID string, dryRun bool, syncLevel SyncLevel) (linearMergeRequestSizer, error) {
	size, err := linearMergeRequestSize(LinearMergeRecords{}, lastMergedID, dryRun, syncLevel)
	if err != nil {
		return linearMergeRequestSizer{}, err
	}
	return linearMergeRequestSizer{emptyRequestBytes: size}, nil
}

func (s linearMergeRequestSizer) requestSize(existingRecordBytes int64, existingRecords int, nextRecordBytes int64) int64 {
	recordCount := existingRecords + 1
	commaBytes := int64(0)
	if recordCount > 1 {
		commaBytes = int64(recordCount - 1)
	}
	return s.emptyRequestBytes + existingRecordBytes + nextRecordBytes + commaBytes
}

func linearMergeRecordEntrySize(id string, record map[string]any) (int64, error) {
	key, err := json.Marshal(id)
	if err != nil {
		return 0, err
	}
	value, err := json.Marshal(record)
	if err != nil {
		return 0, err
	}
	return int64(len(key) + 1 + len(value)), nil
}

func validateLinearMergePageSize(page LinearMergeRecords, lastMergedID string, opts LinearMergePageOptions) error {
	if opts.MaxRequestBytes <= 0 {
		return nil
	}
	size, err := linearMergeRequestSize(page, lastMergedID, opts.DryRun, opts.SyncLevel)
	if err != nil {
		return err
	}
	if size > opts.MaxRequestBytes {
		return fmt.Errorf("linear merge page encodes to %d bytes, exceeding max request size %d", size, opts.MaxRequestBytes)
	}
	return nil
}

func linearMergeRequestSize(records LinearMergeRecords, lastMergedID string, dryRun bool, syncLevel SyncLevel) (int64, error) {
	body, err := boundedJSONBody(LinearMergeRequest{
		Records:      records,
		LastMergedId: lastMergedID,
		DryRun:       dryRun,
		SyncLevel:    syncLevel,
	}, 0)
	if err != nil {
		return 0, err
	}
	return int64(body.Len()), nil
}

// WaitForTable waits for a visible shard and any required statement timeline.
// Older tables and Lite omit statement_ready and use the legacy election delay.
func (c *AntflyClient) WaitForTable(ctx context.Context, tableName string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return c.waitForTable(ctx, tableName, "", true)
}

func (c *AntflyClient) waitForTable(ctx context.Context, name, id string, requireShards bool) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	marked := false
	for poll := 1; ; poll++ {
		if requireShards || poll > 1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
		status, err := c.GetTable(ctx, name)
		if done := ctx.Err(); done != nil {
			return done
		}
		if err != nil {
			var api *APIError
			if errors.As(err, &api) {
				switch api.StatusCode {
				case 404, 408, 425, 429, 500, 502, 503, 504:
					continue
				default:
					return err
				}
			}
			// Preserve retries for temporary transport and admission failures.
			continue
		}

		// A pending owner cannot be replaced by an unmarked table or
		// by a later CREATE that happens to use the same name.
		if status.Name != name || (id != "" && status.TableId != id) {
			return fmt.Errorf("table %q changed identity while waiting for readiness", name)
		}
		id = status.TableId
		if status.StatementReady != nil {
			if id == "" {
				return fmt.Errorf("missing physical identity for marked table %q", name)
			}
			marked = true
			if !*status.StatementReady {
				continue
			}
		} else if marked {
			return fmt.Errorf("table %q lost its statement readiness marker", name)
		}
		if !requireShards || (len(status.Shards) > 0 && (marked || poll >= 6)) {
			return nil
		}
	}
}

// SortedPages yields pages of batchSize from an in-memory map, with keys in
// ascending sorted order. This is useful for feeding ExecuteLinearMerge when
// the full dataset fits in memory.
func SortedPages(records LinearMergeRecords, batchSize int) iter.Seq[LinearMergeRecords] {
	return func(yield func(LinearMergeRecords) bool) {
		ids := make([]string, 0, len(records))
		for id := range records {
			ids = append(ids, id)
		}
		slices.Sort(ids)

		page := make(LinearMergeRecords, batchSize)
		for _, id := range ids {
			page[id] = records[id]
			if len(page) >= batchSize {
				if !yield(page) {
					return
				}
				page = make(LinearMergeRecords, batchSize)
			}
		}
		if len(page) > 0 {
			yield(page)
		}
	}
}

// LookupKey looks up a document by its key.
// Use LookupKeyWithFields if you need to specify which fields to return.
func (c *AntflyClient) LookupKey(ctx context.Context, tableName, key string) (map[string]any, error) {
	return c.LookupKeyWithFields(ctx, tableName, key, "")
}

// LookupKeyWithFields looks up a document by its key with optional field projection.
// The fields parameter is a comma-separated list of fields to include in the response.
// If empty, returns the full document. Supports:
// - Simple fields: "title,author"
// - Nested paths: "user.address.city"
// - Wildcards: "_chunks.*"
// - Exclusions: "-_chunks.*._embedding"
// - Special fields: "_embeddings,_summaries,_chunks"
func (c *AntflyClient) LookupKeyWithFields(ctx context.Context, tableName, key, fields string) (map[string]any, error) {
	if fields == "" {
		return c.LookupKeyWithOptions(ctx, tableName, key, LookupKeyParams{})
	}
	return c.LookupKeyWithOptions(ctx, tableName, key, *oapi.DefaultLookupKeyParams(fields))
}

// LookupKeyWithOptions requests a projected document. Decrypt must be true
// to read protected fields on a managed table. An empty Fields string means
// every field authorized for this read. FilterQuery takes raw JSON for an
// exact public-field filter on a managed document. Leave it nil to omit it.
func (c *AntflyClient) LookupKeyWithOptions(ctx context.Context, tableName, key string, opts LookupKeyParams) (map[string]any, error) {
	doc, _, err := c.LookupKeyWithVersionAndOptions(ctx, tableName, key, opts)
	return doc, err
}

// SQLExecutionError preserves SQLSTATE and an optional native reconciliation receipt.
type SQLExecutionError struct {
	StatusCode     int
	Diagnostic     SQLDiagnostic
	CatalogReceipt *SQLCatalogOperationReceipt
}

func (e *SQLExecutionError) Error() string {
	return fmt.Sprintf("SQL execution failed (%s): %s", e.Diagnostic.Code, e.Diagnostic.Message)
}

// ExecuteSQL executes one statement without retrying ambiguous mutations.
// Check MutationOutcome before relying on visibility. A known commit can
// return successfully with committed_pending or committed_repair_required.
// Result cells remain json.RawMessage so arbitrary JSON numbers retain precision.
func (c *AntflyClient) ExecuteSQL(ctx context.Context, request SQLRequest) (*SQLResponse, error) {
	resp, err := c.client.ExecuteSQL(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("executing SQL: %w", err)
	}
	return parseSQLResponse(resp)
}

// PrepareSQL creates an owner-bound durable resource independent of transactions.
func (c *AntflyClient) PrepareSQL(ctx context.Context, request SQLPrepareRequest) (*SQLPreparedResponse, error) {
	resp, err := c.client.PrepareSQL(ctx, request)
	if err != nil {
		return nil, err
	}
	body, err := readSQLResourceResponse(resp)
	if err != nil {
		return nil, err
	}
	var result SQLPreparedResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, err
	}
	if len(result.PreparedId) != 32 || result.Columns == nil || result.ParameterTypes == nil {
		return nil, fmt.Errorf("invalid prepared SQL response")
	}
	return &result, nil
}

// ExecutePreparedSQL executes once using the resource's stored namespace.
func (c *AntflyClient) ExecutePreparedSQL(ctx context.Context, preparedID string, request SQLPreparedExecutionRequest) (*SQLResponse, error) {
	resp, err := c.client.ExecutePreparedSQL(ctx, preparedID, request)
	if err != nil {
		return nil, err
	}
	return parseSQLResponse(resp)
}

// ClosePreparedSQL releases a resource without canceling admitted executions.
// Connection-bound resources require their connection ID; durable resources do not.
func (c *AntflyClient) ClosePreparedSQL(ctx context.Context, preparedID string, connectionID ...string) error {
	if len(connectionID) > 1 {
		return fmt.Errorf("close prepared SQL accepts at most one connection ID")
	}
	var params *oapi.ClosePreparedSQLParams
	if len(connectionID) == 1 {
		if connectionID[0] == "" {
			return fmt.Errorf("close prepared SQL connection ID cannot be empty")
		}
		params = &oapi.ClosePreparedSQLParams{XAntflySQLConnectionId: connectionID[0]}
	}
	resp, err := c.client.ClosePreparedSQL(ctx, preparedID, params)
	if err != nil {
		return err
	}
	_, err = readSQLResourceResponse(resp)
	return err
}

// GetSQLCatalogOperation observes a retained operation; it never replays DDL.
func (c *AntflyClient) GetSQLCatalogOperation(ctx context.Context, recoveryToken string) (*SQLCatalogOperationReceipt, error) {
	if len(recoveryToken) == 0 || len(recoveryToken) > 8192 {
		return nil, fmt.Errorf("SQL recovery token must contain 1..8192 bytes")
	}
	resp, err := c.client.GetSQLCatalogOperation(ctx, SQLCatalogRecoveryRequest{RecoveryToken: recoveryToken})
	if err != nil {
		return nil, err
	}
	body, err := readSQLResourceResponse(resp)
	if err != nil {
		return nil, err
	}
	var result SQLCatalogOperationReceipt
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("decoding SQL catalog receipt: %w", err)
	}
	if !validSQLCatalogReceipt(result) || result.RecoveryToken != recoveryToken {
		return nil, fmt.Errorf("invalid SQL catalog receipt")
	}
	return &result, nil
}

func validSQLCatalogReceipt(receipt SQLCatalogOperationReceipt) bool {
	if receipt.Kind != "sequence" || receipt.Name == "" || receipt.Database == "" || receipt.Namespace == "" || len(receipt.RecoveryToken) == 0 || len(receipt.RecoveryToken) > 8192 {
		return false
	}
	for _, value := range []string{receipt.ObjectId, receipt.Generation, receipt.CatalogRevision} {
		if value != "" {
			parsed, err := strconv.ParseUint(value, 10, 64)
			if err != nil || strconv.FormatUint(parsed, 10) != value {
				return false
			}
		}
	}
	switch receipt.Operation {
	case "create", "alter", "rename", "drop":
	default:
		return false
	}
	switch receipt.State {
	case "committed", "rejected", "unknown":
		return true
	default:
		return false
	}
}

func readSQLResourceResponse(resp *http.Response) ([]byte, error) {
	return readSQLBody(resp, false)
}

// ErrTenantOperationUnavailable identifies the tenant endpoint's HTTP 503.
// The outcome of a write may be unknown. Check durable progress before
// continuing a restore. Do not replay arbitrary SQL on this signal.
var ErrTenantOperationUnavailable = errors.New("tenant operation unavailable")

// ErrTenantMutationOutcomeUnknown means the coordinator could not confirm
// a tenant mutation. Resolve its durable outcome before issuing more writes.
var ErrTenantMutationOutcomeUnknown = errors.New("tenant mutation outcome unknown")

type sqlHTTPError struct {
	status  int
	message string
}

func (e *sqlHTTPError) Error() string { return e.message }

func readSQLBody(resp *http.Response, acceptPending bool) ([]byte, error) {
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		pending := acceptPending && resp.StatusCode == http.StatusAccepted
		limit := int64(maxErrorResponseBytes)
		if pending {
			limit = 16 << 20
		}
		body, truncated, err := readLimitedBody(resp.Body, limit)
		if err != nil {
			return nil, fmt.Errorf("reading SQL diagnostic: %w", err)
		}
		var diagnostic SQLDiagnostic
		// Inspect only the outcome here. A pending response can contain a
		// large result set, which parseSQLResponse decodes once on success.
		var outcome struct {
			Mutation oapi.SQLMutationOutcome     `json:"mutation_outcome"`
			Receipt  *SQLCatalogOperationReceipt `json:"catalog_receipt"`
		}
		decoded := !truncated && json.Unmarshal(body, &outcome) == nil
		hasReceipt := decoded && outcome.Receipt != nil && validSQLCatalogReceipt(*outcome.Receipt)
		if pending && decoded && (outcome.Mutation == oapi.SQLMutationOutcomeCommittedPending || outcome.Mutation == oapi.SQLMutationOutcomeCommittedRepairRequired) {
			if outcome.Receipt == nil || hasReceipt && outcome.Receipt.State == "committed" {
				return body, nil
			}
			if !hasReceipt {
				return nil, errors.New("invalid catalog receipt for pending SQL mutation")
			}
		}
		if int64(len(body)) > maxErrorResponseBytes {
			return nil, fmt.Errorf("executing SQL: HTTP %d with oversized diagnostic", resp.StatusCode)
		}
		if hasReceipt {
			receipt := *outcome.Receipt
			diagnostic = receipt.Diagnostic
			if len(diagnostic.Code) != 5 || diagnostic.Message == "" {
				diagnostic = SQLDiagnostic{Code: "40003", Message: "SQL catalog outcome is unknown; observe the recovery token without replaying DDL", Retryable: false}
			}
			diagnostic.Retryable = false
			return nil, &SQLExecutionError{StatusCode: resp.StatusCode, Diagnostic: diagnostic, CatalogReceipt: &receipt}
		}
		if !truncated && json.Unmarshal(body, &diagnostic) == nil && len(diagnostic.Code) == 5 && diagnostic.Message != "" {
			return nil, &SQLExecutionError{StatusCode: resp.StatusCode, Diagnostic: diagnostic}
		}
		if resp.StatusCode == http.StatusServiceUnavailable && !truncated && bytes.Equal(bytes.TrimSpace(body), []byte(`{"error":"migration fence unavailable"}`)) {
			return nil, fmt.Errorf("executing SQL: HTTP %d: %w", resp.StatusCode, errMigrationFenceUnavailable)
		}
		if resp.StatusCode == http.StatusServiceUnavailable && !truncated && bytes.Equal(bytes.TrimSpace(body), []byte(`{"error":"tenant mutation outcome unknown"}`)) {
			return nil, fmt.Errorf("executing SQL: HTTP %d: %w", resp.StatusCode, ErrTenantMutationOutcomeUnknown)
		}
		if resp.StatusCode == http.StatusServiceUnavailable && !truncated && bytes.Equal(bytes.TrimSpace(body), []byte(`{"error":"tenant operation unavailable"}`)) {
			return nil, fmt.Errorf("executing SQL: HTTP %d: %w", resp.StatusCode, ErrTenantOperationUnavailable)
		}
		return nil, &sqlHTTPError{resp.StatusCode, fmt.Sprintf("executing SQL: HTTP %d: %s", resp.StatusCode, body)}
	}
	body, truncated, err := readLimitedBody(resp.Body, 16<<20)
	if err != nil {
		return nil, fmt.Errorf("reading SQL response: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("SQL response exceeds 16 MiB")
	}
	return body, nil
}

func parseSQLResponse(resp *http.Response) (*SQLResponse, error) {
	body, err := readSQLBody(resp, true)
	if err != nil {
		return nil, err
	}
	var result SQLResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("decoding SQL response: %w", err)
	}
	if result.Columns == nil || result.Rows == nil {
		return nil, fmt.Errorf("SQL response is missing columns or rows")
	}
	if len(result.Rows) > 4096 {
		return nil, fmt.Errorf("SQL response exceeds 4096 rows")
	}
	for _, row := range result.Rows {
		if len(row) != len(result.Columns) {
			return nil, fmt.Errorf("SQL row width differs from column metadata")
		}
	}
	return &result, nil
}

// QueryRelationalRows reads one bounded primary-key-ordered page. Integer row
// values decode as json.Number, preserving int64 precision. Resume using the
// final row's Id as From; pagination opens a new snapshot on each request.
func (c *AntflyClient) QueryRelationalRows(ctx context.Context, tableName string, request RelationalRowQueryRequest) ([]RelationalRow, error) {
	resp, err := c.client.QueryRelationalRows(ctx, tableName, request)
	if err != nil {
		return nil, fmt.Errorf("querying relational rows: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("querying relational rows: %w", readErrorResponse(resp))
	}
	body, truncated, err := readLimitedBody(resp.Body, 16<<20)
	if err != nil {
		return nil, fmt.Errorf("reading relational rows: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("relational row response exceeds 16 MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	rows := make([]RelationalRow, 0)
	for {
		var row RelationalRow
		if err := decoder.Decode(&row); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("decoding relational row: %w", err)
		}
		if len(rows) == 4096 {
			return nil, fmt.Errorf("relational row response exceeds 4096 rows")
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// MutateRelationalRows atomically replaces/deletes rows with exact row-version
// and schema-epoch preconditions. It never retries an ambiguous commit.
func (c *AntflyClient) MutateRelationalRows(ctx context.Context, tableName string, request RelationalRowMutationRequest) (*BatchResult, error) {
	return c.mutateRelationalRows(ctx, tableName, request, false)
}

// RepairRelationalConstraints repairs failed activation rows without bypassing
// new-value integrity checks. It requires administrator permission.
func (c *AntflyClient) RepairRelationalConstraints(ctx context.Context, tableName string, request RelationalRowMutationRequest) (*BatchResult, error) {
	return c.mutateRelationalRows(ctx, tableName, request, true)
}

func (c *AntflyClient) mutateRelationalRows(ctx context.Context, tableName string, request RelationalRowMutationRequest, repair bool) (*BatchResult, error) {
	body, err := boundedJSONBody(request, DefaultWriteMaxRequestBytes)
	if err != nil {
		return nil, fmt.Errorf("encoding relational mutations: %w", err)
	}
	var resp *http.Response
	if repair {
		resp, err = c.client.RepairRelationalConstraintsWithBody(ctx, tableName, "application/json", body)
	} else {
		resp, err = c.client.MutateRelationalRowsWithBody(ctx, tableName, "application/json", body)
	}
	if err != nil {
		return nil, fmt.Errorf("mutating relational rows: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mutating relational rows: %w", readErrorResponse(resp))
	}
	response, truncated, err := readLimitedBody(resp.Body, DefaultWriteMaxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("reading relational mutation outcome: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("relational mutation outcome exceeded response limit")
	}
	var result BatchResult
	if err := json.Unmarshal(response, &result); err != nil {
		return nil, fmt.Errorf("decoding relational mutation outcome: %w", err)
	}
	if result.Status == "" {
		if resp.StatusCode == http.StatusAccepted {
			result.Status = "committed_pending"
		} else {
			result.Status = "committed"
		}
	}
	return &result, nil
}

// RetryRelationalConstraints idempotently restarts failed owner validation.
// Acceptance is not completion; inspect the constraint status endpoint afterward.
func (c *AntflyClient) RetryRelationalConstraints(ctx context.Context, tableName string, request RelationalConstraintRetryRequest) (*RelationalConstraintRetryResponse, error) {
	return c.relationalConstraintLifecycle(ctx, tableName, request, false)
}

// RetireRelationalConstraints starts a durable constraint drain. With Drop,
// the table remains intact until explicitly deleted after ready_to_drop.
func (c *AntflyClient) RetireRelationalConstraints(ctx context.Context, tableName string, request RelationalConstraintRetirementRequest) (*RelationalConstraintRetryResponse, error) {
	return c.relationalConstraintLifecycle(ctx, tableName, request, true)
}

func (c *AntflyClient) relationalConstraintLifecycle(ctx context.Context, tableName string, request any, retire bool) (*RelationalConstraintRetryResponse, error) {
	body, err := boundedJSONBody(request, DefaultWriteMaxRequestBytes)
	if err != nil {
		return nil, fmt.Errorf("encoding constraint retry: %w", err)
	}
	var resp *http.Response
	if retire {
		resp, err = c.client.RetireRelationalConstraintsWithBody(ctx, tableName, "application/json", body)
	} else {
		resp, err = c.client.RetryRelationalConstraintsWithBody(ctx, tableName, "application/json", body)
	}
	if err != nil {
		return nil, fmt.Errorf("retrying constraints: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		return nil, fmt.Errorf("retrying constraints: %w", readErrorResponse(resp))
	}
	encoded, truncated, err := readLimitedBody(resp.Body, DefaultWriteMaxResponseBytes)
	if err != nil || truncated {
		return nil, fmt.Errorf("reading constraint retry response (truncated=%t): %v", truncated, err)
	}
	var result RelationalConstraintRetryResponse
	if err := json.Unmarshal(encoded, &result); err != nil {
		return nil, fmt.Errorf("decoding constraint retry: %w", err)
	}
	if result.Status != "accepted" {
		return nil, fmt.Errorf("unexpected constraint retry status %q", result.Status)
	}
	return &result, nil
}

// ScanKeys scans keys in a table within an optional key range.
// Returns keys and optionally document data based on the request parameters.
func (c *AntflyClient) ScanKeys(ctx context.Context, tableName string, request ScanKeysRequest) ([]map[string]any, error) {
	resp, err := c.client.ScanKeys(ctx, tableName, oapi.ScanKeysRequest(request))
	if err != nil {
		return nil, fmt.Errorf("scanning keys: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("scanning keys: %w", readErrorResponse(resp))
	}

	// Parse the response as array of documents
	var documents []map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&documents); err != nil {
		return nil, fmt.Errorf("parsing response: %w", err)
	}

	return documents, nil
}

// RetrievalAgentOptions configures streaming callbacks for the retrieval agent.
// Callbacks are invoked as SSE events arrive during a streaming request.
type RetrievalAgentOptions struct {
	OnStepStarted    func(step *SSEStepStarted) error
	OnStepProgress   func(data map[string]any) error
	OnStepCompleted  func(step *AgentStep) error
	OnClassification func(classification *ClassificationTransformationResult) error
	OnReasoning      func(chunk string) error
	OnGeneration     func(chunk string) error
	OnFollowup       func(question string) error
	OnHit            func(hit *Hit) error
	OnToolMode       func(mode string, toolsCount int) error
	OnEval           func(data map[string]any) error
	OnError          func(err *RetrievalAgentError) error
}

// QueryBuilder generates a structured Antfly query from a natural language intent.
func (c *AntflyClient) QueryBuilder(ctx context.Context, req QueryBuilderRequest) (*QueryBuilderResult, error) {
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshalling query builder request: %w", err)
	}

	resp, err := c.client.QueryBuilderAgentWithBody(ctx, "application/json", bytes.NewBuffer(reqBody))
	if err != nil {
		return nil, fmt.Errorf("sending query builder request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("query builder request failed: %w", readErrorResponse(resp))
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}

	var result QueryBuilderResult
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("parsing query builder result: %w", err)
	}
	return &result, nil
}

// RetrievalAgentError represents an error from the retrieval agent
type RetrievalAgentError struct {
	Error string `json:"error"`
}

// RetrievalAgent performs agentic document retrieval with strategy selection and query refinement.
// Supports streaming responses with callbacks for step lifecycle, hits, and generation progress.
func (c *AntflyClient) RetrievalAgent(ctx context.Context, req RetrievalAgentRequest, opts ...RetrievalAgentOptions) (*RetrievalAgentResult, error) {
	// Merge options
	var opt RetrievalAgentOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	// Marshal request
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshalling retrieval agent request: %w", err)
	}

	// Set Accept header based on streaming mode
	acceptHeader := func(_ context.Context, httpReq *http.Request) error {
		if req.Stream {
			httpReq.Header.Set("Accept", "text/event-stream")
		} else {
			httpReq.Header.Set("Accept", "application/json")
		}
		return nil
	}

	resp, err := c.client.RetrievalAgentWithBody(ctx, "application/json", bytes.NewBuffer(reqBody), acceptHeader)
	if err != nil {
		return nil, fmt.Errorf("sending retrieval agent request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("retrieval agent request failed: %w", readErrorResponse(resp))
	}

	// If streaming is disabled, read JSON response directly
	if !req.Stream {
		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("reading response body: %w", err)
		}
		var result RetrievalAgentResult
		if err := json.Unmarshal(respBody, &result); err != nil {
			return nil, fmt.Errorf("parsing retrieval agent result: %w", err)
		}
		return &result, nil
	}

	// Build result from streaming events
	result := &RetrievalAgentResult{}

	for eventType, data := range readSSEEvents(resp.Body) {
		switch oapi.SSEEvent(eventType) {
		case oapi.SSEEventStepStarted:
			if opt.OnStepStarted != nil {
				var d SSEStepStarted
				if json.Unmarshal([]byte(data), &d) == nil {
					if err := opt.OnStepStarted(&d); err != nil {
						return nil, fmt.Errorf("step_started callback: %w", err)
					}
				}
			}
		case oapi.SSEEventStepProgress:
			if opt.OnStepProgress != nil {
				var d map[string]any
				if json.Unmarshal([]byte(data), &d) == nil {
					if err := opt.OnStepProgress(d); err != nil {
						return nil, fmt.Errorf("step_progress callback: %w", err)
					}
				}
			}
		case oapi.SSEEventStepCompleted:
			if opt.OnStepCompleted != nil {
				var step AgentStep
				if json.Unmarshal([]byte(data), &step) == nil {
					if err := opt.OnStepCompleted(&step); err != nil {
						return nil, fmt.Errorf("step_completed callback: %w", err)
					}
				}
			}
		case oapi.SSEEventClassification:
			if opt.OnClassification != nil {
				var d ClassificationTransformationResult
				if json.Unmarshal([]byte(data), &d) == nil {
					if err := opt.OnClassification(&d); err != nil {
						return nil, fmt.Errorf("classification callback: %w", err)
					}
				}
			}
		case oapi.SSEEventReasoning:
			if opt.OnReasoning != nil {
				var chunk string
				if json.Unmarshal([]byte(data), &chunk) == nil {
					if err := opt.OnReasoning(chunk); err != nil {
						return nil, fmt.Errorf("reasoning callback: %w", err)
					}
				}
			}
		case oapi.SSEEventGeneration:
			if opt.OnGeneration != nil {
				var chunk string
				if json.Unmarshal([]byte(data), &chunk) == nil {
					if err := opt.OnGeneration(chunk); err != nil {
						return nil, fmt.Errorf("generation callback: %w", err)
					}
				}
			}
		case oapi.SSEEventFollowup:
			if opt.OnFollowup != nil {
				var question string
				if json.Unmarshal([]byte(data), &question) == nil {
					if err := opt.OnFollowup(question); err != nil {
						return nil, fmt.Errorf("followup callback: %w", err)
					}
				}
			}
		case oapi.SSEEventHit:
			if opt.OnHit != nil {
				var hitData Hit
				if json.Unmarshal([]byte(data), &hitData) == nil {
					if err := opt.OnHit(&hitData); err != nil {
						return nil, fmt.Errorf("hit callback: %w", err)
					}
				}
			}
		case oapi.SSEEventToolMode:
			if opt.OnToolMode != nil {
				var d struct {
					Mode       string `json:"mode"`
					ToolsCount int    `json:"tools_count"`
				}
				if json.Unmarshal([]byte(data), &d) == nil {
					if err := opt.OnToolMode(d.Mode, d.ToolsCount); err != nil {
						return nil, fmt.Errorf("tool_mode callback: %w", err)
					}
				}
			}
		case oapi.SSEEventEval:
			if opt.OnEval != nil {
				var d map[string]any
				if json.Unmarshal([]byte(data), &d) == nil {
					if err := opt.OnEval(d); err != nil {
						return nil, fmt.Errorf("eval callback: %w", err)
					}
				}
			}
		case oapi.SSEEventDone:
			_ = json.Unmarshal([]byte(data), result)
		case oapi.SSEEventError:
			var agentErr RetrievalAgentError
			if json.Unmarshal([]byte(data), &agentErr) != nil {
				agentErr = RetrievalAgentError{Error: data}
			}
			if opt.OnError != nil {
				if callbackErr := opt.OnError(&agentErr); callbackErr != nil {
					return nil, callbackErr
				}
			}
			return nil, fmt.Errorf("retrieval agent: %s", agentErr.Error)
		}
	}

	return result, nil
}

// ResearchSubQuestionStarted reports that a researcher is about to run for a
// planned sub-question.
type ResearchSubQuestionStarted struct {
	SubQuestionID string `json:"sub_question_id"`
	Question      string `json:"question"`
	Round         int    `json:"round"`
}

// ResearchSectionProgress reports a report section as the writer produces it.
type ResearchSectionProgress struct {
	Index   int    `json:"index"`
	Heading string `json:"heading"`
}

// ResearchAgentError represents an error from the research agent.
type ResearchAgentError struct {
	Error  string `json:"error"`
	Reason string `json:"reason,omitempty"`
}

// ResearchAgentOptions configures streaming callbacks for the research agent.
// Callbacks are invoked as SSE events arrive during a streaming request. The
// retrieval-agent event names are reused; each `step_progress` phase (plan,
// sub_question_started, finding, reflection, section, verification) is
// dispatched to its own typed callback.
type ResearchAgentOptions struct {
	OnStepStarted        func(step *SSEStepStarted) error
	OnStepCompleted      func(step *AgentStep) error
	OnPlan               func(plan *ResearchPlan) error
	OnSubQuestionStarted func(sq *ResearchSubQuestionStarted) error
	OnFinding            func(finding *ResearchFinding) error
	OnReflection         func(reflection *ResearchReflection) error
	OnSection            func(section *ResearchSectionProgress) error
	OnVerification       func(verification *ResearchVerification) error
	OnGeneration         func(chunk string) error
	OnError              func(err *ResearchAgentError) error
}

// ResearchAgent runs the bounded multi-phase research agent: plan, then
// parallel retrieval researchers, reflection, report writing, and citation
// verification. Supports streaming responses with callbacks for step
// lifecycle, phase progress, and generation text. Send back the result's
// ResearchState in a follow-up request to resume or extend a run; for runs
// longer than one request, use StartResearchJob/RunResearchJob instead.
func (c *AntflyClient) ResearchAgent(ctx context.Context, req ResearchAgentRequest, opts ...ResearchAgentOptions) (*ResearchAgentResult, error) {
	// Merge options
	var opt ResearchAgentOptions
	if len(opts) > 0 {
		opt = opts[0]
	}

	// Marshal request
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshalling research agent request: %w", err)
	}

	// Set Accept header based on streaming mode
	acceptHeader := func(_ context.Context, httpReq *http.Request) error {
		if req.Stream {
			httpReq.Header.Set("Accept", "text/event-stream")
		} else {
			httpReq.Header.Set("Accept", "application/json")
		}
		return nil
	}

	resp, err := c.client.ResearchAgentWithBody(ctx, "application/json", bytes.NewBuffer(reqBody), acceptHeader)
	if err != nil {
		return nil, fmt.Errorf("sending research agent request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("research agent request failed: %w", readErrorResponse(resp))
	}

	// If streaming is disabled, read JSON response directly
	if !req.Stream {
		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("reading response body: %w", err)
		}
		var result ResearchAgentResult
		if err := json.Unmarshal(respBody, &result); err != nil {
			return nil, fmt.Errorf("parsing research agent result: %w", err)
		}
		return &result, nil
	}

	// Build result from streaming events. Only a well-formed done event
	// completes the call: a stream that ends early (connection reset,
	// truncation) or carries a malformed done is an error, never an empty
	// result.
	result := &ResearchAgentResult{}
	sawDone := false

	for eventType, data := range readSSEEvents(resp.Body) {
		switch oapi.SSEEvent(eventType) {
		case oapi.SSEEventStepStarted:
			if opt.OnStepStarted != nil {
				var d SSEStepStarted
				if json.Unmarshal([]byte(data), &d) == nil {
					if err := opt.OnStepStarted(&d); err != nil {
						return nil, fmt.Errorf("step_started callback: %w", err)
					}
				}
			}
		case oapi.SSEEventStepProgress:
			var head struct {
				Phase string `json:"phase"`
			}
			if json.Unmarshal([]byte(data), &head) != nil {
				continue
			}
			switch head.Phase {
			case "plan":
				if opt.OnPlan != nil {
					var d ResearchPlan
					if json.Unmarshal([]byte(data), &d) == nil {
						if err := opt.OnPlan(&d); err != nil {
							return nil, fmt.Errorf("plan callback: %w", err)
						}
					}
				}
			case "sub_question_started":
				if opt.OnSubQuestionStarted != nil {
					var d ResearchSubQuestionStarted
					if json.Unmarshal([]byte(data), &d) == nil {
						if err := opt.OnSubQuestionStarted(&d); err != nil {
							return nil, fmt.Errorf("sub_question_started callback: %w", err)
						}
					}
				}
			case "finding":
				if opt.OnFinding != nil {
					var d ResearchFinding
					if json.Unmarshal([]byte(data), &d) == nil {
						if err := opt.OnFinding(&d); err != nil {
							return nil, fmt.Errorf("finding callback: %w", err)
						}
					}
				}
			case "reflection":
				if opt.OnReflection != nil {
					var d ResearchReflection
					if json.Unmarshal([]byte(data), &d) == nil {
						if err := opt.OnReflection(&d); err != nil {
							return nil, fmt.Errorf("reflection callback: %w", err)
						}
					}
				}
			case "section":
				if opt.OnSection != nil {
					var d ResearchSectionProgress
					if json.Unmarshal([]byte(data), &d) == nil {
						if err := opt.OnSection(&d); err != nil {
							return nil, fmt.Errorf("section callback: %w", err)
						}
					}
				}
			case "verification":
				if opt.OnVerification != nil {
					var d ResearchVerification
					if json.Unmarshal([]byte(data), &d) == nil {
						if err := opt.OnVerification(&d); err != nil {
							return nil, fmt.Errorf("verification callback: %w", err)
						}
					}
				}
			}
		case oapi.SSEEventStepCompleted:
			if opt.OnStepCompleted != nil {
				var step AgentStep
				if json.Unmarshal([]byte(data), &step) == nil {
					if err := opt.OnStepCompleted(&step); err != nil {
						return nil, fmt.Errorf("step_completed callback: %w", err)
					}
				}
			}
		case oapi.SSEEventGeneration:
			if opt.OnGeneration != nil {
				var chunk string
				if json.Unmarshal([]byte(data), &chunk) == nil {
					if err := opt.OnGeneration(chunk); err != nil {
						return nil, fmt.Errorf("generation callback: %w", err)
					}
				}
			}
		case oapi.SSEEventDone:
			if err := json.Unmarshal([]byte(data), result); err != nil {
				return nil, fmt.Errorf("parsing research agent done event: %w", err)
			}
			if result.Status == "" {
				return nil, errors.New("research agent done event has no status")
			}
			sawDone = true
		case oapi.SSEEventError:
			var agentErr ResearchAgentError
			if json.Unmarshal([]byte(data), &agentErr) != nil {
				agentErr = ResearchAgentError{Error: data}
			}
			if opt.OnError != nil {
				if callbackErr := opt.OnError(&agentErr); callbackErr != nil {
					return nil, callbackErr
				}
			}
			return nil, fmt.Errorf("research agent: %s", agentErr.Error)
		}
	}

	if !sawDone {
		return nil, errors.New("research agent stream ended without a done event")
	}
	return result, nil
}

// ErrResearchJobAdvanceConflict indicates a concurrent advance of the same
// durable research job is already in flight. Callers should wait and re-GET
// the job with GetResearchJob rather than treating this as a hard failure.
var ErrResearchJobAdvanceConflict = errors.New("research job advance already in progress")

// StartResearchJob persists a research request as a durable job that
// advances one bounded phase at a time. Use AdvanceResearchJob or
// RunResearchJob to make progress.
func (c *AntflyClient) StartResearchJob(ctx context.Context, req ResearchJobStartRequest) (*ResearchJob, error) {
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshalling research job start request: %w", err)
	}

	resp, err := c.client.StartResearchJobWithBody(ctx, "application/json", bytes.NewBuffer(reqBody))
	if err != nil {
		return nil, fmt.Errorf("starting research job: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("starting research job failed: %w", readErrorResponse(resp))
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	var job ResearchJob
	if err := json.Unmarshal(respBody, &job); err != nil {
		return nil, fmt.Errorf("parsing research job: %w", err)
	}
	return &job, nil
}

// GetResearchJob returns a durable research job's current state and latest
// checkpointed result.
func (c *AntflyClient) GetResearchJob(ctx context.Context, jobID string) (*ResearchJob, error) {
	resp, err := c.client.GetResearchJob(ctx, jobID)
	if err != nil {
		return nil, fmt.Errorf("getting research job: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("getting research job failed: %w", readErrorResponse(resp))
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	var job ResearchJob
	if err := json.Unmarshal(respBody, &job); err != nil {
		return nil, fmt.Errorf("parsing research job: %w", err)
	}
	return &job, nil
}

// AdvanceResearchJob runs up to req.MaxPhases bounded research phases and
// persists the checkpoint after each one. A 409 response, returned when a
// concurrent advance of the same job is already in flight, is reported as
// ErrResearchJobAdvanceConflict; callers should wait and re-GET the job
// rather than retrying immediately. RunResearchJob handles this loop
// automatically.
func (c *AntflyClient) AdvanceResearchJob(ctx context.Context, jobID string, req ResearchJobAdvanceRequest) (*ResearchJob, error) {
	reqBody, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshalling research job advance request: %w", err)
	}

	resp, err := c.client.AdvanceResearchJobWithBody(ctx, jobID, "application/json", bytes.NewBuffer(reqBody))
	if err != nil {
		return nil, fmt.Errorf("advancing research job: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusConflict {
		return nil, fmt.Errorf("%w: %w", ErrResearchJobAdvanceConflict, readErrorResponse(resp))
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("advancing research job failed: %w", readErrorResponse(resp))
	}

	// Both 202 (advanced) and 200 (already terminal) carry a ResearchJob body.
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	var job ResearchJob
	if err := json.Unmarshal(respBody, &job); err != nil {
		return nil, fmt.Errorf("parsing research job: %w", err)
	}
	return &job, nil
}

// CancelResearchJob requests cancellation of a durable research job. Already
// terminal jobs are returned unchanged.
func (c *AntflyClient) CancelResearchJob(ctx context.Context, jobID string) (*ResearchJob, error) {
	resp, err := c.client.CancelResearchJob(ctx, jobID)
	if err != nil {
		return nil, fmt.Errorf("cancelling research job: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("cancelling research job failed: %w", readErrorResponse(resp))
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	var job ResearchJob
	if err := json.Unmarshal(respBody, &job); err != nil {
		return nil, fmt.Errorf("parsing research job: %w", err)
	}
	return &job, nil
}

// isResearchJobTerminal reports whether a durable research job has reached a
// terminal lifecycle state.
func isResearchJobTerminal(state ResearchJobState) bool {
	switch state {
	case oapi.ResearchJobStateSucceeded, oapi.ResearchJobStateFailed, oapi.ResearchJobStateCancelled:
		return true
	default:
		return false
	}
}

// RunResearchJobOptions configures RunResearchJob's advance/poll loop.
type RunResearchJobOptions struct {
	// MaxPhasesPerAdvance bounds phases run per AdvanceResearchJob call.
	// Defaults to 1.
	MaxPhasesPerAdvance int
	// PollInterval is how long to wait before re-GETting the job after a 409
	// (a concurrent advance is already in flight). Defaults to 500ms.
	PollInterval time.Duration
	// OnUpdate, when set, is invoked with the job's latest state after every
	// advance or poll, including the terminal one.
	OnUpdate func(job *ResearchJob) error
}

// RunResearchJob starts a durable research job and repeatedly advances it
// until it reaches a terminal state (succeeded, failed, or cancelled). A 409
// from a concurrent advance is treated as "wait and re-GET" rather than an
// error, per AdvanceResearchJob's documented contract. The returned job's
// Result carries the final ResearchAgentResult once state is "succeeded".
func (c *AntflyClient) RunResearchJob(ctx context.Context, req ResearchAgentRequest, opts ...RunResearchJobOptions) (*ResearchJob, error) {
	var opt RunResearchJobOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	maxPhases := opt.MaxPhasesPerAdvance
	if maxPhases <= 0 {
		maxPhases = 1
	}
	pollInterval := opt.PollInterval
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}

	job, err := c.StartResearchJob(ctx, ResearchJobStartRequest{Request: req})
	if err != nil {
		return nil, fmt.Errorf("starting research job: %w", err)
	}
	if opt.OnUpdate != nil {
		if err := opt.OnUpdate(job); err != nil {
			return nil, err
		}
	}

	for !isResearchJobTerminal(job.State) {
		if err := ctx.Err(); err != nil {
			return job, err
		}

		advanced, err := c.AdvanceResearchJob(ctx, job.JobId, ResearchJobAdvanceRequest{MaxPhases: maxPhases})
		if err != nil {
			if errors.Is(err, ErrResearchJobAdvanceConflict) {
				select {
				case <-ctx.Done():
					return job, ctx.Err()
				case <-time.After(pollInterval):
				}
				refreshed, getErr := c.GetResearchJob(ctx, job.JobId)
				if getErr != nil {
					return nil, fmt.Errorf("re-fetching research job after conflict: %w", getErr)
				}
				job = refreshed
				if opt.OnUpdate != nil {
					if err := opt.OnUpdate(job); err != nil {
						return nil, err
					}
				}
				continue
			}
			return nil, fmt.Errorf("advancing research job: %w", err)
		}
		job = advanced
		if opt.OnUpdate != nil {
			if err := opt.OnUpdate(job); err != nil {
				return nil, err
			}
		}
	}

	return job, nil
}

// MultiBatch performs a cross-table batch operation atomically. Transaction
// conflicts return a result with Status "aborted" and a populated Conflict;
// they are outcomes, not transport errors.
func (c *AntflyClient) MultiBatch(ctx context.Context, request MultiBatchRequest) (*MultiBatchResult, error) {
	return c.MultiBatchWithOptions(ctx, request, WriteOptions{})
}

// MultiBatchWithOptions performs a cross-table batch operation atomically with
// request and response size bounds. Transaction conflicts return a result with
// Status "aborted" and a populated Conflict; they are outcomes, not transport
// errors.
func (c *AntflyClient) MultiBatchWithOptions(ctx context.Context, request MultiBatchRequest, opts WriteOptions) (*MultiBatchResult, error) {
	opts = normalizeWriteOptions(opts)
	batchBody, err := boundedJSONBody(request, opts.MaxRequestBytes)
	if err != nil {
		return nil, fmt.Errorf("marshalling multi-batch request: %w", err)
	}

	resp, err := c.client.MultiBatchWriteWithBody(ctx, "application/json", batchBody)
	if err != nil {
		return nil, fmt.Errorf("multi-batch operation failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusConflict {
		return nil, fmt.Errorf("multi-batch failed: %w", statelessTransactionError(resp, readErrorResponse(resp)))
	}

	respBody, truncated, err := readLimitedBody(resp.Body, opts.MaxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("multi-batch response exceeded %d bytes", opts.MaxResponseBytes)
	}

	var result MultiBatchResult
	if len(respBody) > 0 {
		if err := json.Unmarshal(respBody, &result); err != nil {
			return nil, fmt.Errorf("parsing multi-batch result: %w", err)
		}
	}
	if resp.StatusCode == http.StatusConflict {
		if result.Status != "aborted" {
			return nil, fmt.Errorf("parsing multi-batch conflict: unexpected status %q", result.Status)
		}
		return &result, nil
	}
	if result.Status == "" {
		if resp.StatusCode == http.StatusAccepted {
			result.Status = "committed_pending"
		} else {
			result.Status = "committed"
		}
	}

	return &result, nil
}

// LookupKeyWithVersion looks up a document by key and returns its version token.
// The version can be used with Transaction.Read for OCC transactions.
func (c *AntflyClient) LookupKeyWithVersion(ctx context.Context, tableName, key string) (map[string]any, uint64, error) {
	return c.LookupKeyWithVersionAndOptions(ctx, tableName, key, LookupKeyParams{})
}

// LookupKeyWithVersionAndOptions returns the projected document and the
// version of the same read. Decryption requires an explicit Decrypt opt-in.
func (c *AntflyClient) LookupKeyWithVersionAndOptions(ctx context.Context, tableName, key string, opts LookupKeyParams) (map[string]any, uint64, error) {
	var params *oapi.LookupKeyParams
	if opts != (LookupKeyParams{}) {
		params = &opts
	}
	return readLookupResponse(c.client.LookupKey(ctx, tableName, key, params, lookupQueryEditor(opts.Fields, opts.FilterQuery)))
}

// LookupNamespaceTableDocument applies the same lookup options in an explicit
// database and namespace, including the optional raw JSON FilterQuery.
func (c *AntflyClient) LookupNamespaceTableDocument(ctx context.Context, database, namespace, table, key string, opts LookupNamespaceTableDocumentParams) (map[string]any, error) {
	doc, _, err := c.LookupNamespaceTableDocumentWithVersion(ctx, database, namespace, table, key, opts)
	return doc, err
}

// LookupNamespaceTableDocumentWithVersion returns the document and its version
// from one scoped read.
func (c *AntflyClient) LookupNamespaceTableDocumentWithVersion(ctx context.Context, database, namespace, table, key string, opts LookupNamespaceTableDocumentParams) (map[string]any, uint64, error) {
	if database == "" || namespace == "" {
		return nil, 0, errors.New("document lookup requires both database and namespace")
	}
	var params *oapi.LookupNamespaceTableDocumentParams
	if opts != (LookupNamespaceTableDocumentParams{}) {
		params = &opts
	}
	return readLookupResponse(c.client.LookupNamespaceTableDocument(ctx, database, namespace, table, key, params, lookupQueryEditor(opts.Fields, opts.FilterQuery)))
}

func lookupQueryEditor(fields string, filter *string) oapi.RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		q := req.URL.Query()
		if fields != "" && (len(q["fields"]) != 1 || q.Get("fields") != fields) {
			return errors.New("lookup field projection changed during request encoding")
		}
		// Never turn a present but invalid filter into an unfiltered read.
		if filter == nil && q.Has("filter_query") {
			return errors.New("unexpected lookup filter during request encoding")
		}
		if filter != nil && (*filter == "" || len(q["filter_query"]) != 1 || q.Get("filter_query") != *filter) {
			return errors.New("lookup filter changed during request encoding")
		}
		// The generated client serializes optional zero-value strings.
		// Explicitly empty fields are invalid on managed reads.
		changed := false
		for _, name := range []string{"fields", "artifact_view", "consistency"} {
			if len(q[name]) == 1 && q.Get(name) == "" {
				q.Del(name)
				changed = true
			}
		}
		if changed {
			req.URL.RawQuery = q.Encode()
		}
		return nil
	}
}

func readLookupResponse(resp *http.Response, err error) (map[string]any, uint64, error) {
	if err != nil {
		return nil, 0, fmt.Errorf("looking up key: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return nil, 0, fmt.Errorf("looking up key: %w", readErrorResponse(resp))
	}

	var version uint64
	if v := resp.Header.Get("X-Antfly-Version"); v != "" {
		version, _ = strconv.ParseUint(v, 10, 64)
	}

	var document map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&document); err != nil {
		return nil, 0, fmt.Errorf("parsing response: %w", err)
	}

	return document, version, nil
}

// Transaction represents a stateless OCC transaction.
// Use NewTransaction to create one, Read to capture versions, and Commit to execute.
type Transaction struct {
	client  *AntflyClient
	readSet []oapi.TransactionReadItem
}

// NewTransaction creates a new OCC transaction builder.
func (c *AntflyClient) NewTransaction() *Transaction {
	return &Transaction{client: c}
}

// Read reads a document and captures its version for conflict detection at commit time.
func (tx *Transaction) Read(ctx context.Context, table, key string) (map[string]any, error) {
	doc, version, err := tx.client.LookupKeyWithVersion(ctx, table, key)
	if err != nil {
		return nil, err
	}

	tx.readSet = append(tx.readSet, oapi.TransactionReadItem{
		Table:   table,
		Key:     key,
		Version: strconv.FormatUint(version, 10),
	})

	return doc, nil
}

// Commit submits the transaction's read set and writes to the server for atomic commit.
// Returns a TransactionCommitResult with status "committed" or "aborted".
// An error is returned only for transport/server failures, not for version conflicts.
func (tx *Transaction) Commit(ctx context.Context, writes map[string]BatchRequest) (*TransactionCommitResult, error) {
	return tx.CommitWithOptions(ctx, writes, WriteOptions{})
}

// CommitWithOptions submits the transaction's read set and writes with request
// and response size bounds.
func (tx *Transaction) CommitWithOptions(ctx context.Context, writes map[string]BatchRequest, opts WriteOptions) (*TransactionCommitResult, error) {
	opts = normalizeWriteOptions(opts)

	// Convert SDK BatchRequest to oapi types
	oapiTables := make(map[string]oapi.BatchRequest, len(writes))
	for tableName, br := range writes {
		// Convert map[string]any to map[string]map[string]interface{} for oapi compat
		var oapiInserts map[string]map[string]any
		if len(br.Inserts) > 0 {
			oapiInserts = make(map[string]map[string]any, len(br.Inserts))
			for k, v := range br.Inserts {
				switch doc := v.(type) {
				case map[string]any:
					oapiInserts[k] = doc
				default:
					// Marshal and re-unmarshal for struct types
					b, err := json.Marshal(v)
					if err != nil {
						return nil, fmt.Errorf("marshalling insert for key %s: %w", k, err)
					}
					var m map[string]any
					if err := json.Unmarshal(b, &m); err != nil {
						return nil, fmt.Errorf("converting insert for key %s: %w", k, err)
					}
					oapiInserts[k] = m
				}
			}
		}
		oapiTables[tableName] = oapi.BatchRequest{
			Inserts:    oapiInserts,
			Deletes:    br.Deletes,
			Transforms: br.Transforms,
			SyncLevel:  br.SyncLevel,
		}
	}

	reqBody := oapi.TransactionCommitRequest{
		ReadSet: tx.readSet,
		Tables:  oapiTables,
	}
	reqBodyReader, err := boundedJSONBody(reqBody, opts.MaxRequestBytes)
	if err != nil {
		return nil, fmt.Errorf("marshalling commit transaction request: %w", err)
	}

	resp, err := tx.client.client.CommitTransactionWithBody(ctx, "application/json", reqBodyReader)
	if err != nil {
		return nil, fmt.Errorf("commit transaction failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, truncated, err := readLimitedBody(resp.Body, opts.MaxResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	if truncated {
		return nil, fmt.Errorf("commit transaction response exceeded %d bytes", opts.MaxResponseBytes)
	}

	// 200 is fully visible, 202 is durably committed with post-commit work
	// pending, and 409 is conflict/aborted. All carry the same response shape.
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusConflict {
		var result TransactionCommitResult
		if err := json.Unmarshal(respBody, &result); err != nil {
			return nil, fmt.Errorf("parsing commit result: %w", err)
		}
		return &result, nil
	}

	return nil, statelessTransactionError(resp, fmt.Errorf("commit transaction failed (%d): %s", resp.StatusCode, string(respBody)))
}
