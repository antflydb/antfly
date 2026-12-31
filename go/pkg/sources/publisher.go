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

package sources

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Publisher writes the ordinary Antfly table API. It installs no new database
// routes and never treats a local catalog as server-side authorization.
// ResponseBudgetError identifies a bounded response without conflating it with
// provider outages or malformed successful responses. Callers may split reads.
type ResponseBudgetError struct{ LimitBytes int64 }

func (e *ResponseBudgetError) Error() string {
	return fmt.Sprintf("Antfly response exceeds budget (%d bytes)", e.LimitBytes)
}
func (*ResponseBudgetError) AntflyResponseBudgetExceeded() bool { return true }

const maxPublisherResponseBytes = 8 << 20

type responseLimitKey struct{}

type Publisher struct {
	Endpoint, Token string
	Client          *http.Client
}

func ValidateEndpoint(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("invalid Antfly endpoint")
	}
	if u.Scheme == "https" {
		return nil
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme == "http" && (u.Hostname() == "localhost" || ip != nil && ip.IsLoopback()) {
		return nil
	}
	return fmt.Errorf("Antfly endpoint requires HTTPS or loopback HTTP")
}
func (p *Publisher) call(ctx context.Context, method, path string, body any) ([]byte, error) {
	if method == http.MethodGet {
		return p.callRead(ctx, method, path, body)
	}
	return p.callContentType(ctx, method, path, body, "application/json")
}
func (p *Publisher) callContentType(ctx context.Context, method, path string, body any, contentType string) ([]byte, error) {
	if err := ValidateEndpoint(p.Endpoint); err != nil {
		return nil, err
	}
	if strings.ContainsAny(p.Token, "\r\n") {
		return nil, fmt.Errorf("invalid data-plane credential")
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(p.Endpoint, "/")+path, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", contentType)
	scope, _ := ctx.Value(searchScopeKey{}).(*searchScope)
	if scope != nil {
		scope.headers(request.Header)
	}
	if p.Token != "" {
		request.Header.Set("Authorization", "Bearer "+p.Token)
	}
	client := http.Client{Timeout: 60 * time.Second}
	if p.Client != nil {
		client = *p.Client
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	operation := tableOperation(path)
	response, err := sendPublication(&client, request, operation)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	// Only a complete response can supply results or prove index readiness.
	query := method == http.MethodPost && operation == "query"
	searchRead := query || method == http.MethodGet && strings.HasPrefix(operation, "indexes/")
	if response.StatusCode < 200 || response.StatusCode >= 300 || (searchRead && response.StatusCode != http.StatusOK) {
		failure := &PublishHTTPError{Status: response.StatusCode}
		if searchRead && transientReadStatus(failure.Status) {
			failure.RetryAt = httpRetryDeadline(response.Header.Values("Retry-After"), time.Now())
			// A negative retry decision takes precedence over a generic
			// proxy cooldown. Do not retain the error body or its message.
			var fields struct {
				Retryable *bool `json:"retryable"`
			}
			const limit = 64 << 10
			raw, readErr := io.ReadAll(io.LimitReader(response.Body, limit+1))
			if readErr == nil && len(raw) <= limit && json.Unmarshal(raw, &fields) == nil && fields.Retryable != nil && !*fields.Retryable {
				failure.RetryAt = time.Time{}
				return nil, &permanentQueryError{failure}
			}
		} else {
			failure.RetryAt = providerRetryAt(response.Header.Get("Retry-After"), time.Now())
		}
		if response.StatusCode == http.StatusUnprocessableEntity && query {
			var payload struct {
				Error string `json:"error"`
				Code  string `json:"code"`
			}
			const maxErrorBytes = 64 << 10
			raw, err := io.ReadAll(io.LimitReader(response.Body, maxErrorBytes+1))
			if err == nil && len(raw) <= maxErrorBytes && json.Unmarshal(raw, &payload) == nil {
				if payload.Error == "" {
					payload.Error = payload.Code
				}
				// Preserve only public operation codes. Upstream messages, field
				// names and sort diagnostics can contain private query data.
				switch payload.Error {
				case "query_candidate_budget_exceeded":
					return nil, &candidateBudgetError{fmt.Errorf("%w (query_candidate_budget_exceeded)", failure)}
				case "unsupported_query_request":
					return nil, fmt.Errorf("%w (unsupported_query_request)", failure)
				}
			}
		}
		return nil, failure
	}
	limit := maxPublisherResponseBytes
	if requested, ok := ctx.Value(responseLimitKey{}).(int); ok && requested > 0 && requested < limit {
		limit = requested
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, &ResponseBudgetError{LimitBytes: int64(limit)}
	}
	if scope != nil {
		if err := scope.observe(response.Header); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// User-facing hints and provider scheduling are limited to one day.
func httpRetryAt(values []string, now time.Time) time.Time {
	at := httpRetryDeadline(values, now)
	if at.Sub(now) > 24*time.Hour {
		return time.Time{}
	}
	return at
}

// Admission needs the full embargo. Discarding a large delay here would
// allow a compatibility read to replay immediately.
func httpRetryDeadline(values []string, now time.Time) time.Time {
	if len(values) != 1 {
		return time.Time{}
	}
	value := strings.Trim(values[0], " \t")
	if value == "" {
		return time.Time{}
	}
	if value[0] >= '0' && value[0] <= '9' {
		for i := range len(value) {
			if value[i] < '0' || value[i] > '9' {
				return time.Time{}
			}
		}
		// ParseUint saturates on overflow. Avoid wrapping the duration.
		seconds, _ := strconv.ParseUint(value, 10, 64)
		if seconds == 0 {
			return time.Time{}
		}
		const maxSeconds = uint64(math.MaxInt64 / time.Second)
		return now.Add(time.Duration(min(seconds, maxSeconds)) * time.Second)
	}
	return httpRetryDate(value, now)
}

// Parse only HTTP wire formats. http.ParseTime also accepts fractional
// seconds and local time zones in obsolete dates.
func httpRetryDate(value string, now time.Time) time.Time {
	var buf [len("Wednesday, 02-Jan-06 15:04:05 GMT")]byte
	if len(value) > len(buf) {
		return time.Time{}
	}
	const rfc850 = "Monday, 02-Jan-06 15:04:05 GMT"
	layout := rfc850
	switch strings.IndexByte(value, ',') {
	case 3:
		layout = http.TimeFormat
	case -1:
		layout = time.ANSIC
		if len(value) == len(time.ANSIC) && value[8] == '0' {
			layout = "Mon Jan 02 15:04:05 2006"
		}
	}
	at, err := time.Parse(layout, value)
	if err != nil {
		return time.Time{}
	}
	if layout == rfc850 {
		// HTTP resolves two-digit years against a sliding 50-year window.
		latest := now.UTC().AddDate(50, 0, 0)
		year := latest.Year() - (latest.Year()-at.Year()%100)%100
		at = at.AddDate(year-at.Year(), 0, 0)
		if at.After(latest) {
			return time.Time{}
		}
	}
	if !at.After(now) || string(at.AppendFormat(buf[:0], layout)) != value {
		return time.Time{}
	}
	return at
}

type permanentQueryError struct{ *PublishHTTPError }

func (*permanentQueryError) AntflyRetryability() (bool, bool) { return false, true }

func (e *permanentQueryError) Unwrap() error { return e.PublishHTTPError }

type candidateBudgetError struct{ error }

func (e *candidateBudgetError) Unwrap() error                     { return e.error }
func (*candidateBudgetError) AntflyCandidateBudgetExceeded() bool { return true }

// A new shard may still be electing its first owner. Only the public batch
// precommit response proves the server admitted no mutation. Never replay a
// transport failure, a generic 503, or an unknown transaction decision.
func sendPublication(client *http.Client, request *http.Request, operation string) (*http.Response, error) {
	if operation != "batch" || request.Method != http.MethodPost || request.GetBody == nil {
		return client.Do(request)
	}
	ctx := request.Context()
	for attempt := 0; ; attempt++ {
		response, err := client.Do(request)
		if err != nil || response.StatusCode != http.StatusServiceUnavailable || attempt >= 2 {
			return response, err
		}
		const limit = 4096
		data, readErr := io.ReadAll(io.LimitReader(response.Body, limit+1))
		response.Body.Close()
		failure := &PublishHTTPError{Status: response.StatusCode, RetryAt: providerRetryAt(response.Header.Get("Retry-After"), time.Now())}
		retryAfter, rejected := precommitReadRejection(data)
		if readErr != nil || len(data) > limit || !rejected {
			return nil, failure
		}
		delay := max(100*time.Millisecond<<attempt, time.Until(failure.RetryAt), retryAfter)
		if deadline, ok := ctx.Deadline(); delay > 5*time.Second || ok && delay >= time.Until(deadline) {
			return nil, failure
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		next := request.Clone(ctx)
		next.Body, err = request.GetBody()
		if err != nil {
			return nil, err
		}
		request = next
	}
}

// Accept only the flat, unambiguous response emitted by the batch route.
// In particular, a status or transaction ID may indicate an admitted write.
func precommitReadRejection(data []byte) (time.Duration, bool) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return 0, false
	}
	fields := make(map[string]bool, 4)
	var delay time.Duration
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		if err != nil || !ok || fields[key] {
			return 0, false
		}
		fields[key] = true
		value, err := d.Token()
		if err != nil {
			return 0, false
		}
		switch key {
		case "code":
			if value != "transaction_precommit_read_unavailable" {
				return 0, false
			}
		case "retryable":
			if value != true {
				return 0, false
			}
		case "message":
			if _, ok := value.(string); !ok {
				return 0, false
			}
		case "retry_after_ms":
			n, ok := value.(json.Number)
			if !ok {
				return 0, false
			}
			ms, err := n.Int64()
			if err != nil || ms < 0 || ms > 5000 {
				return 0, false
			}
			delay = time.Duration(ms) * time.Millisecond
		default:
			return 0, false
		}
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') {
		return 0, false
	}
	_, err := d.Token()
	return delay, err == io.EOF && fields["code"] && fields["retryable"]
}

type PublishHTTPError struct {
	Status  int
	RetryAt time.Time
}

func (e *PublishHTTPError) Error() string {
	return fmt.Sprintf("Antfly publication returned HTTP %d", e.Status)
}
func tablePath(table string) string { return "/tables/" + url.PathEscape(table) }

// Match the operation below the escaped table name. A table or index
// named "query" must never select the read policy for a write.
func tableOperation(path string) string {
	rest, ok := strings.CutPrefix(path, "/tables/")
	if !ok {
		return ""
	}
	table, op, _ := strings.Cut(rest, "/")
	if table == "" {
		return ""
	}
	return op
}

func (p *Publisher) EnsureTable(ctx context.Context, table string) error {
	return p.EnsureProcessingTable(ctx, table, nil)
}

// EnsureProcessingTable installs the declared field mappings when creating a table.
// Existing tables are checked before processing indexes can be reconciled.
func (p *Publisher) EnsureProcessingTable(ctx context.Context, table string, plan *ProcessingDeclaration) error {
	return p.EnsureProfileTable(ctx, table, []Source{{Table: table, Processing: plan}})
}

// EnsureProfileTable collects all known owners' field requirements before the
// first source creates a shared table. Existing tables require explicit migration.
func (p *Publisher) EnsureProfileTable(ctx context.Context, table string, sources []Source) error {
	_, err := p.call(ctx, "GET", tablePath(table), nil)
	if err == nil {
		return nil
	}
	if status, ok := err.(*PublishHTTPError); !ok || status.Status != 404 {
		return err
	}
	config, err := SourceTableConfigForSources(table, sources)
	if err != nil {
		return err
	}
	_, err = p.call(ctx, "POST", tablePath(table), config)
	if status, ok := err.(*PublishHTTPError); ok && status.Status == http.StatusConflict {
		// A concurrent creator may have won. Reconciliation checks its schema.
		_, err = p.call(ctx, "GET", tablePath(table), nil)
	}
	return err
}

// SourceTableConfigForSources combines known field requirements for a shared destination.
func SourceTableConfigForSources(table string, sources []Source) (map[string]any, error) {
	var fields []string
	for _, source := range sources {
		if source.Table != table || source.Processing == nil {
			continue
		}
		if err := ValidateProcessing(source.Processing); err != nil {
			return nil, err
		}
		fields = append(fields, source.Processing.SubstringFields...)
	}
	config := SourceTableConfig()
	if len(fields) > 0 {
		slices.Sort(fields)
		fields = slices.Compact(fields)
		schema, err := planSubstringSchema(config["schema"].(map[string]any), fields)
		if err != nil {
			return nil, err
		}
		if schema.Schema != nil {
			config["schema"] = schema.Schema
		}
	}
	return config, nil
}

// ErrBatchCommittedPending means the write committed but the requested
// visibility barrier has not completed. Verify visibility without resubmitting.
var ErrBatchCommittedPending = errors.New("Antfly batch committed with visibility pending")

func (p *Publisher) Batch(ctx context.Context, table string, inserts map[string]any, deletes []string) error {
	// Catalog publication and retirement use live queries on Lite. An index
	// barrier makes their subsequent presence/absence checks authoritative.
	body, err := p.call(ctx, "POST", tablePath(table)+"/batch", map[string]any{"inserts": inserts, "deletes": deletes, "sync_level": "full_index"})
	if err != nil {
		return err
	}
	var result struct {
		Errors map[string]any    `json:"errors"`
		Failed []json.RawMessage `json:"failed"`
		Status string            `json:"status"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("invalid batch acknowledgement: %w", err)
	}
	if len(result.Errors) == 0 && len(result.Failed) == 0 && result.Status == "committed_pending" {
		return ErrBatchCommittedPending
	}
	if len(result.Errors) > 0 || len(result.Failed) > 0 || result.Status != "" && result.Status != "committed" {
		return fmt.Errorf("Antfly batch contains record failures")
	}
	return nil
}
func (p *Publisher) Ready(ctx context.Context, table, id string, doc Document) error {
	return WaitForDocuments(ctx, p.Query, table, map[string]Document{id: doc})
}

// ReadyAbsent prevents publishing a complete catalog while retired rows are
// still visible to a fresh query snapshot.
func (p *Publisher) ReadyAbsent(ctx context.Context, table string, ids []string) error {
	return WaitForAbsent(ctx, p.Query, table, ids)
}

// WaitForAbsent verifies retirement through ordinary table queries. Callers must
// commit deletions at full_index before accepting an empty live result on Lite.
func WaitForAbsent(ctx context.Context, query func(context.Context, string, []byte) ([]byte, error), table string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) > 1000 {
		return fmt.Errorf("canonical absence batch exceeds 1000 records")
	}

	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		body, _ := json.Marshal(map[string]any{"query": documentIDsQuery(ids), "fields": []string{"_id"}, "limit": 1, "order_by": []any{map[string]any{"field": "_id", "desc": false}}})
		data, err := query(wait, table, body)
		if err != nil {
			return err
		}
		var result struct {
			Responses []struct {
				Status int             `json:"status"`
				Error  json.RawMessage `json:"error"`
				queryFreshness
				Hits struct {
					Hits []json.RawMessage `json:"hits"`
				} `json:"hits"`
			} `json:"responses"`
		}
		if err := json.Unmarshal(data, &result); err != nil {
			return err
		}
		if len(result.Responses) != 1 || result.Responses[0].Status != 200 || !result.Responses[0].readable() || len(result.Responses[0].Error) > 0 && string(result.Responses[0].Error) != "null" {
			return fmt.Errorf("Antfly did not provide successful deletion snapshot readiness")
		}
		if len(result.Responses[0].Hits.Hits) == 0 {
			return nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-wait.Done():
			timer.Stop()
			return fmt.Errorf("retired sources remain query-visible: %w", wait.Err())
		case <-timer.C:
		}
	}
}

func (p *Publisher) Merge(ctx context.Context, table string, body []byte) ([]byte, error) {
	return p.callContentType(ctx, "POST", tablePath(table)+"/merge", json.RawMessage(body), ScopedMergeContentType)
}
