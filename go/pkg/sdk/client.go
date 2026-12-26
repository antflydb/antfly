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

//go:generate python3 ../../../scripts/generate_go_sdk.py --config=cfg.yaml ../../../openapi.yaml
//go:generate python3 ../../../scripts/license_headers.py --group apache oapi/client.gen.go

package sdk

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

const maxErrorResponseBytes int64 = 1 << 20

// Config configures the consolidated Antfly SDK.
type Config struct {
	// BaseURL is the Antfly server URL without a product prefix, for example
	// http://localhost:8080.
	BaseURL string
	// InferenceBaseURL optionally points inference operations at a different server.
	// When empty, inference uses BaseURL.
	InferenceBaseURL string
	// HTTPClient is shared by Antfly and inference clients when provided.
	HTTPClient *http.Client
	// RequestAdmission configures shared database/inference HTTP admission.
	// Nil leaves local request admission disabled.
	RequestAdmission *RequestAdmissionConfig
	// RequestEditors are applied to both Antfly and inference requests. Use
	// WithBasicAuth, WithApiKey, or WithToken for authentication.
	RequestEditors []oapi.RequestEditorFn
}

// Client is the consolidated SDK entrypoint. Antfly operations are exposed via
// Antfly and ML operations via Inference.
type Client struct {
	antfly    *AntflyClient
	inference *InferenceClient
}

// NewClient creates a consolidated SDK client. The generated client uses the
// public contract rooted at /db/v1, /auth/v1, and /ai/v1.
func NewClient(config Config) (*Client, error) {
	var next oapi.HttpRequestDoer
	if config.HTTPClient != nil {
		next = config.HTTPClient
	}
	var shared *BoundedHTTPClient
	if config.RequestAdmission != nil {
		var err error
		shared, err = NewBoundedHTTPClient(next, config.RequestAdmission)
		if err != nil {
			return nil, err
		}
		next = shared
	}
	baseURL := strings.TrimRight(config.BaseURL, "/")
	antflyOptions := make([]oapi.ClientOption, 0, len(config.RequestEditors)+1)
	inferenceOptions := make([]oapi.ClientOption, 0, len(config.RequestEditors)+1)
	if next != nil {
		antflyOptions = append(antflyOptions, oapi.WithHTTPClient(next))
		inferenceOptions = append(inferenceOptions, oapi.WithHTTPClient(next))
	}
	for _, editor := range config.RequestEditors {
		if editor == nil {
			continue
		}
		antflyOptions = append(antflyOptions, oapi.WithRequestEditorFn(editor))
		inferenceOptions = append(inferenceOptions, oapi.WithRequestEditorFn(editor))
	}

	antfly, err := NewAntflyClientWithOptions(baseURL, antflyOptions...)
	if err != nil {
		if shared != nil {
			_ = shared.Close()
		}
		return nil, fmt.Errorf("creating antfly client: %w", err)
	}

	inferenceBaseURL := strings.TrimRight(config.InferenceBaseURL, "/")
	if inferenceBaseURL == "" {
		inferenceBaseURL = baseURL
	}
	inference, err := NewInferenceClientWithOptions(inferenceBaseURL, inferenceOptions...)
	if err != nil {
		if shared != nil {
			_ = shared.Close()
		}
		return nil, fmt.Errorf("creating inference client: %w", err)
	}

	return &Client{antfly: antfly, inference: inference}, nil
}

// Close stops admission for both product surfaces and releases owned idle
// connections. Caller-supplied HTTP clients remain owned by the caller.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	_ = c.antfly.Close()
	return c.inference.Close()
}

// Antfly returns the Antfly product API surface.
func (c *Client) Antfly() *AntflyClient {
	return c.antfly
}

// Memory returns the typed native memory API, sharing this client's auth and transport.
// Mutations take generated parameter structs with an explicit IdempotencyKey.
func (c *Client) Memory() *oapi.ClientWithResponses {
	return &oapi.ClientWithResponses{ClientInterface: c.antfly.client}
}

// Inference returns the Antfly inference API surface.
func (c *Client) Inference() *InferenceClient {
	return c.inference
}

// AntflyClient is a client for interacting with the Antfly API
type AntflyClient struct {
	client    *oapi.Client
	admission *BoundedHTTPClient
}

// NewAntflyClient creates a new Antfly client with an HTTP client.
func NewAntflyClient(baseURL string, httpClient *http.Client) (*AntflyClient, error) {
	var opts []oapi.ClientOption
	if httpClient != nil {
		opts = append(opts, oapi.WithHTTPClient(httpClient))
	}
	return NewAntflyClientWithOptions(baseURL, opts...)
}

// NewAntflyClientWithToken creates a new Antfly client that sends a bearer token
// on every request. This is convenient for Antfly Cloud API tokens.
func NewAntflyClientWithToken(baseURL string, httpClient *http.Client, token string) (*AntflyClient, error) {
	opts := []oapi.ClientOption{oapi.WithHTTPClient(httpClient)}
	if strings.TrimSpace(token) != "" {
		opts = append(opts, oapi.WithRequestEditorFn(WithToken(strings.TrimSpace(token))))
	}
	return NewAntflyClientWithOptions(baseURL, opts...)
}

// NewAntflyClientWithOptions creates a new Antfly client with variadic options.
// For authentication, wrap WithBasicAuth, WithApiKey, or WithToken with
// oapi.WithRequestEditorFn; these helpers return request editors, not client options.
func NewAntflyClientWithOptions(baseURL string, opts ...oapi.ClientOption) (*AntflyClient, error) {
	var admission *BoundedHTTPClient
	opts = append(append([]oapi.ClientOption(nil), opts...), withRequestAdmission(&admission))
	client, err := oapi.NewClient(NormalizeBaseURL(baseURL), opts...)
	if err != nil {
		return nil, err
	}
	return &AntflyClient{
		client:    client,
		admission: admission,
	}, nil
}

// Close stops this admission owner and releases its owned idle connections.
// Clients explicitly sharing a BoundedHTTPClient share its closing lifetime.
func (c *AntflyClient) Close() error {
	if c == nil || c.admission == nil {
		return nil
	}
	return c.admission.Close()
}

// WithBasicAuth returns a RequestEditorFn that adds HTTP Basic Authentication.
func WithBasicAuth(username, password string) oapi.RequestEditorFn {
	encoded := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return func(_ context.Context, req *http.Request) error {
		req.Header.Set("Authorization", "Basic "+encoded)
		return nil
	}
}

// WithApiKey returns a RequestEditorFn that adds API Key authentication.
// The credential is sent as: Authorization: ApiKey base64(keyID:keySecret)
func WithApiKey(keyID, keySecret string) oapi.RequestEditorFn {
	encoded := base64.StdEncoding.EncodeToString([]byte(keyID + ":" + keySecret))
	return func(_ context.Context, req *http.Request) error {
		req.Header.Set("Authorization", "ApiKey "+encoded)
		return nil
	}
}

// WithTokenSource obtains a current bearer token on each request. The source
// owns caching, refresh and synchronization across concurrent calls.
func WithTokenSource(source func(context.Context) (string, error)) oapi.RequestEditorFn {
	return func(ctx context.Context, req *http.Request) error {
		if source == nil {
			return fmt.Errorf("missing token source")
		}
		token, err := source(ctx)
		if err != nil {
			return err
		}
		if token == "" || strings.ContainsAny(token, " \r\n\t") {
			return fmt.Errorf("invalid bearer token")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	}
}

// WithToken returns a RequestEditorFn that adds token authentication.
func WithToken(token string) oapi.RequestEditorFn {
	return func(_ context.Context, req *http.Request) error {
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	}
}

// APIError represents a structured error response from the Antfly API.
// Callers can use errors.As to extract it:
//
//	var apiErr *client.APIError
//	if errors.As(err, &apiErr) {
//	    fmt.Println(apiErr.StatusCode, apiErr.Message)
//	}
type APIError struct {
	// StatusCode is the HTTP status code returned by the server.
	StatusCode int
	// Code is the stable machine-readable error discriminator, when present.
	Code string
	// Message is the human-readable error message from the server.
	Message string
	// RawBody retains the bounded structured response for forward-compatible
	// inspection when no more specific convenience error is available.
	RawBody json.RawMessage
}

// TransactionNotProposedError reports a stateless transaction or multi-table
// batch that failed read-only preflight. The server proved this request did
// not propose the mutation, so the caller can retry the same request.
// RetryAfterSeconds is zero when the server supplied no positive delay.
type TransactionNotProposedError struct {
	StatusCode        int
	RetryAfterSeconds int
	cause             error
}

func (e *TransactionNotProposedError) Error() string {
	if e.cause == nil {
		return "transaction not proposed"
	}
	return e.cause.Error()
}

func (e *TransactionNotProposedError) Unwrap() error {
	return e.cause
}

func statelessTransactionError(resp *http.Response, cause error) error {
	if resp.StatusCode != http.StatusServiceUnavailable && resp.StatusCode != http.StatusGatewayTimeout {
		return cause
	}
	proof := resp.Header.Values("X-Antfly-Txn-Pre-Decision-Outcome")
	if len(proof) != 1 || proof[0] != "not-proposed-v1" {
		return cause
	}
	return &TransactionNotProposedError{
		StatusCode:        resp.StatusCode,
		RetryAfterSeconds: queryRetryAfterSeconds(resp.Header),
		cause:             cause,
	}
}

// GraphQueryError preserves one graph-specific 422 response as its selected
// generated OpenAPI model. Callers can switch on Detail.Kind and inspect the
// corresponding non-nil generated value without reparsing wire JSON.
type GraphQueryError struct {
	StatusCode int
	Code       string
	Message    string
	Retryable  bool
	Detail     oapi.DecodedGraphQueryError
}

func (e *GraphQueryError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// IndexMutationTemporarilyUnavailableError reports a retryable index creation
// or restore admission failure. RetryAfterSeconds is zero when the server did
// not provide a valid positive Retry-After value.
type IndexMutationTemporarilyUnavailableError struct {
	StatusCode        int
	Code              string
	Message           string
	Retryable         bool
	RetryAfterSeconds int
}

func (e *IndexMutationTemporarilyUnavailableError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

func (e *APIError) Error() string {
	return e.Message
}

// HierarchyCursorStaleError reports that a hierarchy traversal cursor belongs
// to an older source-artifact revision. Retrying the same cursor cannot
// succeed; callers should restart the traversal without SearchAfter.
type HierarchyCursorStaleError struct {
	StatusCode     int
	Code           string
	Message        string
	Action         string
	RestartWithout string
	Retryable      bool
}

func (e *HierarchyCursorStaleError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// TopologyChangedError reports that Antfly exhausted its bounded internal
// topology retry. Retrying the complete query against fresh topology may
// succeed; callers must not retry only a graph sub-operation.
type TopologyChangedError struct {
	StatusCode int
	Code       string
	Message    string
	Action     string
	Retryable  bool
}

func (e *TopologyChangedError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// QueryTemporarilyUnavailableError reports a retryable query dependency or
// read-availability failure. RetryAfterSeconds is zero when the server did not
// provide a valid positive Retry-After value.
type QueryTemporarilyUnavailableError struct {
	StatusCode        int
	Code              string
	Message           string
	Retryable         bool
	RetryAfterSeconds int
}

func (e *QueryTemporarilyUnavailableError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// StorageResourceExhaustedError reports a retryable storage admission failure.
// RetryAfterMS is the server's precise delay; RetryAfterSeconds is retained
// from the HTTP header for schedulers that operate in whole seconds.
type StorageResourceExhaustedError struct {
	StatusCode        int
	Code              string
	Message           string
	Retryable         bool
	RetryAfterMS      int
	RetryAfterSeconds int
}

func (e *StorageResourceExhaustedError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// BackupOutcomeAmbiguousError reports that a table backup may have committed
// after the client lost the terminal response. Retrying blindly is unsafe;
// callers should inspect BackupID and ArtifactBackupID first.
type BackupOutcomeAmbiguousError struct {
	StatusCode       int
	Code             string
	Message          string
	Retryable        bool
	BackupID         string
	ArtifactBackupID string
	RawBody          json.RawMessage
}

// Unwrap exposes the same bounded HTTP failure to generic API error handlers.
func (e *BackupOutcomeAmbiguousError) Unwrap() error {
	return &APIError{StatusCode: e.StatusCode, Code: e.Code, Message: e.Message, RawBody: e.RawBody}
}

func (e *BackupOutcomeAmbiguousError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

type structuredAPIErrorResponse struct {
	Status           int    `json:"status"`
	Error            string `json:"error"`
	Code             string `json:"code"`
	Message          string `json:"message"`
	Action           string `json:"action"`
	RestartWithout   string `json:"restart_without"`
	Retryable        *bool  `json:"retryable"`
	RetryAfterMS     int    `json:"retry_after_ms"`
	BackupID         string `json:"backup_id"`
	ArtifactBackupID string `json:"artifact_backup_id"`
}

func queryRetryAfterSeconds(header http.Header) int {
	seconds, err := strconv.Atoi(header.Get("Retry-After"))
	if err != nil || seconds <= 0 {
		return 0
	}
	return seconds
}

func isQueryTemporarilyUnavailableCode(code string) bool {
	switch code {
	case "doc_identity_unavailable",
		"read_requires_primary",
		"standby_read_unavailable",
		"distributed_query_unavailable",
		"storage_read_temporarily_unavailable",
		"index_rebuilding",
		"query_embedding_temporarily_unavailable":
		return true
	default:
		return false
	}
}

func isIndexMutationTemporarilyUnavailableCode(code string) bool {
	switch code {
	case "index_capability_upgrade_pending", "index_probe_unavailable":
		return true
	default:
		return false
	}
}

func readLimitedBody(r io.Reader, maxBytes int64) ([]byte, bool, error) {
	if maxBytes <= 0 {
		body, err := io.ReadAll(r)
		return body, false, err
	}

	body, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(body)) <= maxBytes {
		return body, false, nil
	}
	return body[:maxBytes], true, nil
}

func readErrorResponse(resp *http.Response) error {
	respBody, truncated, err := readLimitedBody(resp.Body, maxErrorResponseBytes)
	if err != nil {
		return fmt.Errorf("reading http response: %w", err)
	}

	// Preserve actionable query failures as typed errors so convenience-client
	// callers do not need to parse wire JSON or switch to the generated client.
	var errResp structuredAPIErrorResponse
	parsedStructuredError := json.Unmarshal(respBody, &errResp) == nil
	if parsedStructuredError {
		if resp.StatusCode == http.StatusConflict &&
			errResp.Code == "backup_outcome_ambiguous" &&
			errResp.Retryable != nil && !*errResp.Retryable &&
			errResp.BackupID != "" {
			return &BackupOutcomeAmbiguousError{
				StatusCode:       resp.StatusCode,
				Code:             errResp.Code,
				Message:          errResp.Message,
				Retryable:        false,
				BackupID:         errResp.BackupID,
				ArtifactBackupID: errResp.ArtifactBackupID,
				RawBody:          respBody,
			}
		}
		if resp.StatusCode == http.StatusTooManyRequests &&
			errResp.Code == "storage_resource_exhausted" &&
			errResp.Retryable != nil && *errResp.Retryable {
			retryAfterSeconds := queryRetryAfterSeconds(resp.Header)
			retryAfterMS := errResp.RetryAfterMS
			if retryAfterMS <= 0 && retryAfterSeconds > 0 {
				retryAfterMS = retryAfterSeconds * 1000
			}
			return &StorageResourceExhaustedError{
				StatusCode:        resp.StatusCode,
				Code:              errResp.Code,
				Message:           errResp.Message,
				Retryable:         true,
				RetryAfterMS:      retryAfterMS,
				RetryAfterSeconds: retryAfterSeconds,
			}
		}
		if resp.StatusCode == http.StatusConflict &&
			errResp.Status == http.StatusConflict &&
			errResp.Error == "hierarchy_cursor_stale" &&
			errResp.Action == "restart_hierarchy_traversal" &&
			errResp.RestartWithout == "search_after" &&
			errResp.Retryable != nil && !*errResp.Retryable {
			return &HierarchyCursorStaleError{
				StatusCode:     resp.StatusCode,
				Code:           errResp.Error,
				Message:        errResp.Message,
				Action:         errResp.Action,
				RestartWithout: errResp.RestartWithout,
				Retryable:      false,
			}
		}
		if resp.StatusCode == http.StatusConflict &&
			errResp.Status == http.StatusConflict &&
			errResp.Error == "topology_changed" &&
			errResp.Action == "retry_query" &&
			errResp.Retryable != nil && *errResp.Retryable {
			return &TopologyChangedError{
				StatusCode: resp.StatusCode,
				Code:       errResp.Error,
				Message:    errResp.Message,
				Action:     errResp.Action,
				Retryable:  true,
			}
		}
		if resp.StatusCode == http.StatusServiceUnavailable &&
			errResp.Retryable != nil && *errResp.Retryable &&
			isQueryTemporarilyUnavailableCode(errResp.Code) {
			return &QueryTemporarilyUnavailableError{
				StatusCode:        resp.StatusCode,
				Code:              errResp.Code,
				Message:           errResp.Message,
				Retryable:         true,
				RetryAfterSeconds: queryRetryAfterSeconds(resp.Header),
			}
		}
		if resp.StatusCode == http.StatusServiceUnavailable &&
			errResp.Retryable != nil && *errResp.Retryable &&
			isIndexMutationTemporarilyUnavailableCode(errResp.Error) {
			return &IndexMutationTemporarilyUnavailableError{
				StatusCode:        resp.StatusCode,
				Code:              errResp.Error,
				Message:           errResp.Message,
				Retryable:         true,
				RetryAfterSeconds: queryRetryAfterSeconds(resp.Header),
			}
		}
		if resp.StatusCode == http.StatusUnprocessableEntity && errResp.Error != "" {
			var union oapi.QueryUnprocessableError
			if err := json.Unmarshal(respBody, &union); err == nil {
				if detail, err := union.DecodeStrictGraphError(); err == nil {
					return &GraphQueryError{
						StatusCode: resp.StatusCode,
						Code:       errResp.Error,
						Message:    errResp.Message,
						Retryable:  errResp.Retryable != nil && *errResp.Retryable,
						Detail:     detail,
					}
				}
			}
		}
	}
	stableCode := errResp.Error
	if resp.StatusCode == http.StatusServiceUnavailable && errResp.Code == "backup_decoder_unavailable" {
		// The backup wire contract uses error for the human-readable label.
		stableCode = errResp.Code
	}
	if stableCode == "" {
		// Stateful Antfly historically used code for some error families. Keep
		// that transport compatibility at the SDK boundary while exposing one
		// canonical APIError.Code to callers.
		stableCode = errResp.Code
	}
	if parsedStructuredError && stableCode != "" {
		message := errResp.Message
		if message == "" {
			message = stableCode
		}
		return &APIError{
			StatusCode: resp.StatusCode,
			Code:       stableCode,
			Message:    message,
			RawBody:    respBody,
		}
	}

	// Fallback for non-JSON responses
	message := string(respBody)
	if truncated {
		message = fmt.Sprintf("%s (response body exceeded %d bytes)", message, maxErrorResponseBytes)
	}
	return &APIError{
		StatusCode: resp.StatusCode,
		Message:    message,
	}
}
