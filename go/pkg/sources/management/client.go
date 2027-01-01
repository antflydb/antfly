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

package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// Client targets an explicit source-management mount, not a database listener.
// Credential installation remains a hosting-runtime operation.
type Client struct {
	base          string
	token         func(context.Context) (string, error)
	http          *http.Client
	inferenceHTTP *http.Client
}

func NewClient(base, token string) (*Client, error) {
	opts := Options{}
	if token != "" && !strings.ContainsAny(token, "\r\n") {
		opts.Token = func(context.Context) (string, error) { return token, nil }
	}
	return NewClientWithOptions(base, opts)
}
func (c *Client) call(ctx context.Context, method, path, key string, input, output any, headers ...http.Header) error {
	token, err := c.token(ctx)
	if err != nil {
		return fmt.Errorf("source-management token: %w", err)
	}
	if token == "" || strings.ContainsAny(token, "\r\n") {
		return fmt.Errorf("invalid source-management token")
	}
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	requestCtx := ctx
	var cancel context.CancelFunc
	switch output.(type) {
	case *RankedCatalog, *RankedResponse:
		requestCtx, cancel = context.WithCancel(ctx)
		defer cancel()
	}
	r, err := http.NewRequestWithContext(requestCtx, method, c.base+path, body)
	if err != nil {
		return err
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	for _, header := range headers {
		for name, values := range header {
			for _, value := range values {
				r.Header.Add(name, value)
			}
		}
	}
	client := c.http
	if q, ok := input.(RankedRequest); ok && q.Task != "" && c.inferenceHTTP != nil {
		client = c.inferenceHTTP
	}
	response, err := client.Do(r)
	if err != nil {
		return transportFailure(ctx, err)
	}
	defer response.Body.Close()
	if cancel != nil && response.StatusCode != http.StatusOK {
		// A 2xx envelope other than 200 is not a complete catalog or search.
		if response.StatusCode >= 200 && response.StatusCode < 300 {
			return Failure(http.StatusBadGateway, "incomplete_response")
		}
		return rankedHTTPFailure(ctx, requestCtx, cancel, response)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, MaxResponseBytes+1))
	if err != nil {
		return transportFailure(ctx, err)
	}
	if len(raw) > MaxResponseBytes {
		return fmt.Errorf("source-management response exceeds limit")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var failure Error
		_ = json.Unmarshal(raw, &failure)
		if failure.Code == "" {
			failure.Code = "request_failed"
		}
		return Failure(response.StatusCode, failure.Code)
	}
	// Ranked envelopes contain concrete types. Unmarshal validates the
	// entire bounded body without copying it into a second decoder buffer.
	switch dst := output.(type) {
	case *RankedResponse:
		return decodeRankedResponse(raw, input.(RankedRequest), dst)
	case *RankedCatalog:
		return json.Unmarshal(raw, dst)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(output); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("invalid management response")
	}
	return nil
}

// Body reads are part of the request, including the client's timeout. Preserve
// only context causes, never URLs, credentials or transport error messages.
func transportFailure(ctx context.Context, err error) error {
	var timeout net.Error
	return &TransportError{
		Timeout: errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout(),
		cause:   ctx.Err(),
	}
}
func (c *Client) Capabilities(ctx context.Context) (out Capabilities, err error) {
	err = c.call(ctx, "GET", "/capabilities", "", nil, &out)
	return
}
func (c *Client) RankedCatalog(ctx context.Context, limit int, cursor string) (out RankedCatalog, err error) {
	q := url.Values{"limit": {fmt.Sprint(limit)}, "cursor": {cursor}}
	err = c.call(ctx, "GET", "/search/catalog?"+q.Encode(), "", nil, &out)
	if err != nil {
		return RankedCatalog{}, err
	}
	if out.Revision == "" || out.Data == nil {
		return RankedCatalog{}, Failure(http.StatusBadGateway, "incomplete_response")
	}
	for _, row := range out.Data {
		if row.Id == "" || row.Name == "" || row.Mode == "" || row.Status == "" || row.Provider == "" {
			return RankedCatalog{}, Failure(http.StatusBadGateway, "incomplete_response")
		}
	}
	return
}
func (c *Client) RankedSearch(ctx context.Context, input RankedRequest) (out RankedResponse, err error) {
	err = c.call(ctx, "POST", "/search", "", input, &out)
	if err != nil {
		return RankedResponse{}, err
	}
	return
}
func (c *Client) ListSources(ctx context.Context, limit int, cursor string) (out SourcePage, err error) {
	q := url.Values{"limit": {fmt.Sprint(limit)}, "cursor": {cursor}}
	err = c.call(ctx, "GET", "/sources?"+q.Encode(), "", nil, &out)
	return
}
func (c *Client) GetSource(ctx context.Context, id string) (out Source, err error) {
	err = c.call(ctx, "GET", "/sources/"+url.PathEscape(id), "", nil, &out)
	return
}

// PutSourceIfAbsent creates a declaration only if its source ID is absent.
func (c *Client) PutSourceIfAbsent(ctx context.Context, source Source) (Source, error) {
	return c.putSource(ctx, source, http.Header{"If-None-Match": {"*"}})
}
func (c *Client) PutSource(ctx context.Context, source Source) (Source, error) {
	return c.putSource(ctx, source, nil)
}

// GetSourceDeclaration requests configuration without native readiness probes.
// Older servers may ignore the optional view and return full observations.
func (c *Client) GetSourceDeclaration(ctx context.Context, id string) (out Source, err error) {
	err = c.call(ctx, "GET", "/sources/"+url.PathEscape(id)+"?view=declaration", "", nil, &out)
	return
}

// PutSourceIfMatch requires a matching declaration revision for a PUT.
func (c *Client) PutSourceIfMatch(ctx context.Context, source Source, revision string) (Source, error) {
	if revision == "" {
		return Source{}, Failure(400, "invalid_precondition")
	}
	return c.putSource(ctx, source, http.Header{"If-Match": {`"` + revision + `"`}})
}

func (c *Client) putSource(ctx context.Context, source Source, headers http.Header) (out Source, err error) {
	source.Revision = ""
	source.ReconciliationStatus = nil
	source.KnowledgeStatus = nil
	source.SearchStatus = nil // GET observations are never submitted as desired state.
	err = c.call(ctx, "PUT", "/sources/"+url.PathEscape(source.Id), "", source, &out, headers)
	return
}
func (c *Client) RemoveSource(ctx context.Context, id string, purge bool) (out Mutation, err error) {
	err = c.call(ctx, "DELETE", "/sources/"+url.PathEscape(id)+"?purge="+fmt.Sprint(purge), "", nil, &out)
	return
}
func (c *Client) ListRuns(ctx context.Context, id string, limit int, cursor string) (out RunPage, err error) {
	q := url.Values{"limit": {fmt.Sprint(limit)}, "cursor": {cursor}}
	err = c.call(ctx, "GET", "/sources/"+url.PathEscape(id)+"/runs?"+q.Encode(), "", nil, &out)
	return
}
func (c *Client) GetRun(ctx context.Context, source, id string) (out Run, err error) {
	err = c.call(ctx, "GET", "/sources/"+url.PathEscape(source)+"/runs/"+url.PathEscape(id), "", nil, &out)
	return
}
func (c *Client) StartRun(ctx context.Context, id, key string, input RunInput) (out Run, err error) {
	if !validID(key) {
		return out, Failure(400, "invalid_idempotency_key")
	}
	err = c.call(ctx, "POST", "/sources/"+url.PathEscape(id)+"/runs", key, input, &out)
	return
}
func (c *Client) CancelRun(ctx context.Context, source, id string) (out Run, err error) {
	err = c.call(ctx, "POST", "/sources/"+url.PathEscape(source)+"/runs/"+url.PathEscape(id)+"/cancel", "", struct{}{}, &out)
	return
}

func (c *Client) PreviewProcessing(ctx context.Context, id string, input ProcessingPreset) (out ProcessingPreview, err error) {
	err = c.call(ctx, "POST", "/sources/"+url.PathEscape(id)+"/processing-preview", "", input, &out)
	return
}
func (c *Client) ProcessingJob(ctx context.Context, id string, input ProcessingJobRequest) (out map[string]any, err error) {
	err = c.call(ctx, "POST", "/sources/"+url.PathEscape(id)+"/processing-jobs", "", input, &out)
	return
}

// QueryKnowledge executes a bounded source graph query on an explicitly enabled runtime.
func (c *Client) QueryKnowledge(ctx context.Context, id string, input KnowledgeRequest) (json.RawMessage, error) {
	var out json.RawMessage
	if !validID(id) {
		return nil, Failure(400, "invalid_source_id")
	}
	err := c.call(ctx, http.MethodPost, "/sources/"+id+"/knowledge-query", "", input, &out)
	return out, err
}

func (c *Client) ManageInference(ctx context.Context, change *InferenceChange) (out InferenceSettings, err error) {
	if change == nil {
		err = c.call(ctx, "GET", "/inference", "", nil, &out)
	} else {
		err = c.call(ctx, "POST", "/inference", "", change, &out)
	}
	return
}
