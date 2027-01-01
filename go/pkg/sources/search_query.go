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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sources/management"
)

// SearchRequest intentionally has no arbitrary native query/template override.
// Source filters narrow selection; authenticated native/gateway policy remains
// the security boundary. Exact grep retains its separate exhaustive scanner.
type SearchVerification struct {
	AllowScan    bool `json:"allow_scan"`
	MaxDocuments int  `json:"max_documents"`
	MaxBytes     int  `json:"max_bytes"`
}
type SearchRequest struct {
	// RequirePublished is selected by the calling application. It cannot
	// be enabled or disabled by an input vector file.
	RequirePublished bool                `json:"-"`
	Verification     *SearchVerification `json:"verification,omitempty"`
	RequireSnapshot  bool                `json:"require_snapshot,omitempty"`
	Stream           string              `json:"stream"`
	Mode             string              `json:"mode"`
	Text             string              `json:"text,omitempty"`
	Vector           []float32           `json:"vector,omitempty"`
	VectorSpace      *VectorSpace        `json:"vector_space,omitempty"`
	Limit            int                 `json:"limit,omitempty"`
	Matches          int                 `json:"matches,omitempty"`
}

func selectRankedStream(binding Binding, request SearchRequest) (*SearchStream, error) {
	var selected *SearchStream
	for i := range binding.Streams {
		stream := &binding.Streams[i]
		if request.Stream != "" {
			if stream.Name == request.Stream {
				selected = stream
				break
			}
			continue
		}
		if stream.Retrieval == nil {
			continue
		}
		isDefault := request.Mode == "semantic" && stream.Retrieval.Semantic != nil && stream.Retrieval.Semantic.Default || request.Mode == "full_text" && stream.Retrieval.FullText != nil && stream.Retrieval.FullText.Default
		if isDefault {
			if selected != nil {
				return nil, fmt.Errorf("select a stream explicitly when several defaults are enabled")
			}
			selected = stream
		}
	}
	if selected == nil || selected.Retrieval == nil {
		return nil, fmt.Errorf("unknown or unavailable stream")
	}
	return selected, nil
}

func BuildSearchQuery(binding Binding, request SearchRequest) ([]byte, error) {
	stream, err := validatedRankedStream(binding, request)
	if err != nil {
		return nil, err
	}
	return buildSearchQuery(binding, request, *stream, request.RequirePublished)
}

func validatedRankedStream(binding Binding, request SearchRequest) (*SearchStream, error) {
	if err := ValidateSearchBindings(binding.SearchVersion, binding.Streams, binding.Artifacts); err != nil {
		return nil, err
	}
	if binding.SearchVersion != SearchVersion {
		return nil, fmt.Errorf("ranked stream retrieval requires search_version=2")
	}
	stream, err := selectRankedStream(binding, request)
	if err != nil {
		return nil, err
	}
	if request.RequirePublished {
		if request.RequireSnapshot {
			return nil, fmt.Errorf("published reads are incompatible with require_snapshot")
		}
		if request.Mode == "semantic" && (stream.Retrieval.Semantic == nil || !stream.Retrieval.Semantic.External) {
			return nil, fmt.Errorf("published semantic reads require an external vector stream")
		}
	}
	return stream, nil
}

func buildSearchQuery(binding Binding, request SearchRequest, stream SearchStream, published bool) ([]byte, error) {
	if request.Limit == 0 {
		request.Limit = 10
	}
	if request.Matches == 0 {
		request.Matches = 3
	}
	if request.Limit < 1 || request.Limit > 100 || request.Matches < 1 || request.Matches > 10 || request.Limit*request.Matches > 1000 {
		return nil, fmt.Errorf("search response exceeds group/member budget")
	}
	if !utf8.ValidString(request.Text) {
		return nil, fmt.Errorf("query text is not valid UTF-8")
	}
	if len(request.Text) > 65536 {
		return nil, fmt.Errorf("query text exceeds budget")
	}
	fields := []string{"source", "permissions", "metadata", "content.mime_type"}
	if binding.Fields != nil {
		fields = []string{binding.Fields.URI, binding.Fields.Path, binding.Fields.Revision, binding.Fields.Metadata}
	}
	memberField := stream.Field
	if request.Mode == "semantic" && stream.Retrieval.Semantic != nil {
		memberField = stream.Retrieval.Semantic.MemberField
	}
	memberFields := []string{}
	for _, field := range []string{memberField, stream.LocationField} {
		if field != "" {
			memberFields = append(memberFields, field)
		}
	}
	// Media evidence is a parent projection, never an unscoped provider URL.
	if stream.ResourceField != "" {
		fields = append(fields, stream.ResourceField)
	}
	scope, err := canonicalSearchFilter(binding.Filter)
	if err != nil {
		return nil, err
	}
	body := map[string]any{"filter_query": scope, "limit": request.Limit, "fields": fields, "hierarchy": map[string]any{"group_by": map[string]any{"level": "source", "matches": map[string]any{"limit": request.Matches, "fields": memberFields}}}}
	if stream.ResourceField != "" {
		body["filter_query"] = map[string]any{"bool": map[string]any{"filter": []any{scope, map[string]any{"exists": map[string]any{"path": bindingPointer(stream.ResourceField + ".uri")}}}}}
	}

	if v := request.Verification; v != nil {
		if v.MaxDocuments < 1 || v.MaxDocuments > 1000000 || v.MaxBytes < 1 || v.MaxBytes > 256<<20 {
			return nil, fmt.Errorf("invalid verification budget")
		}
		body["execution"] = map[string]any{"value_verification": v}
	}
	switch request.Mode {
	case "full_text":
		if stream.Retrieval.FullText == nil || request.Text == "" || len(request.Vector) > 0 {
			return nil, fmt.Errorf("full-text stream requires query text")
		}
		body["full_text_index"] = stream.Retrieval.FullText.Index
		body["full_text_search"] = map[string]any{"query": request.Text}
	case "semantic":
		semantic := stream.Retrieval.Semantic
		if semantic != nil && semantic.External {
			delete(body, "hierarchy")
			// Native external vectors retain their legacy omission semantics.
			// Canonical acquisition replaces metadata without writer receipts;
			// require the exact selected recipe receipt so an older retained vector is
			// never exposed after a provider revision replaces its parent.
			receipt := map[string]any{"term": map[string]any{
				"path":  "/metadata/embedding_spaces/" + strings.ReplaceAll(strings.ReplaceAll(semantic.Index, "~", "~0"), "/", "~1"),
				"value": VectorSpaceIdentity(semantic.VectorSpace),
			}}
			body["filter_query"] = map[string]any{"bool": map[string]any{"filter": []any{body["filter_query"], receipt}}}
		}
		if semantic == nil {
			return nil, fmt.Errorf("stream has no semantic retrieval")
		}
		body["indexes"] = []string{semantic.Index}
		accepted := map[string]bool{}
		for _, v := range semantic.QueryInputs {
			accepted[string(v)] = true
		}
		if len(request.Vector) > 0 {
			if request.Text != "" || !accepted["vector"] || request.VectorSpace == nil || !CompatibleVectorSpace(semantic.VectorSpace, *request.VectorSpace) || len(request.Vector) != semantic.VectorSpace.Dimension {
				return nil, fmt.Errorf("incompatible query vector")
			}
			for _, v := range request.Vector {
				if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
					return nil, fmt.Errorf("non-finite query vector")
				}
			}
			body["embeddings"] = map[string]any{semantic.Index: request.Vector}
		} else {
			if request.Text == "" || !accepted["text"] {
				return nil, fmt.Errorf("unsupported semantic query input")
			}
			body["semantic_search"] = request.Text
		}
	default:
		return nil, fmt.Errorf("ranked retrieval supports full_text or semantic; exact search requires the exhaustive scanner")
	}
	if published {
		body["consistency"] = map[string]string{"mode": "published"}
	}
	return json.Marshal(body)
}

// Search uses the normal native query API. It validates native bindings and
// convergence immediately before querying; clients still inspect the returned
// native consistency/policy context and must not treat this as a snapshot lease.
func (p *Publisher) Search(ctx context.Context, binding Binding, request SearchRequest) ([]byte, error) {
	return SearchIndexed(ctx, p, binding, request)
}

var errSearchIndexIncomplete = errors.New("native search index is incomplete")
var errSearchGenerationChanged = errors.New("native search generation changed during retrieval")

func transientSearchObservation(err error) bool {
	var conflict interface{ AntflySearchGenerationConflict() bool }
	return errors.Is(err, errSearchIndexIncomplete) || errors.Is(err, errSearchGenerationChanged) ||
		(errors.As(err, &conflict) && conflict.AntflySearchGenerationConflict())
}

// PublishedTextClient wraps a transport for a runtime explicitly advertising
// query-scoped full-text reads. An older runtime may silently ignore new
// request fields, so every response still has to prove its read revision.
type PublishedTextClient struct{ IndexedSearchClient }

func (PublishedTextClient) PublishedTextReads() bool { return true }

func publishedStream(p IndexedSearchClient, request SearchRequest) bool {
	if request.RequirePublished {
		return true
	}
	capable, ok := p.(interface{ PublishedTextReads() bool })
	return ok && capable.PublishedTextReads() && !request.RequireSnapshot && request.Mode == "full_text"
}

// SearchIndexed shares the native generation and publication checks with hosted clients.
func SearchIndexed(ctx context.Context, p IndexedSearchClient, binding Binding, request SearchRequest) ([]byte, error) {
	read, err := readIndexed(ctx, p, binding, request)
	return read.raw, err
}

// Keep the selected stream and actual read mode with the response. Ranked
// projection and failure diagnostics must use the same choice as execution.
type indexedRead struct {
	stream    *SearchStream
	published bool
	raw       []byte
}

func readIndexed(ctx context.Context, p IndexedSearchClient, binding Binding, request SearchRequest) (indexedRead, error) {
	if err := ctx.Err(); err != nil {
		return indexedRead{}, err
	}
	selected, err := validatedRankedStream(binding, request)
	if err != nil {
		return indexedRead{}, err
	}
	read := indexedRead{stream: selected, published: publishedStream(p, request)}
	read.raw, err = searchIndexedOnce(ctx, p, binding, request, selected, read.published)
	if err == nil || read.published || !transientSearchObservation(err) {
		return read, err
	}
	// A concurrent write can invalidate the observation or race the query.
	// Retry a single full read under the same deadline, never a partial result.
	timer := time.NewTimer(75 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return read, ctx.Err()
	case <-timer.C:
		read.raw, err = searchIndexedOnce(ctx, p, binding, request, selected, false)
		return read, err
	}
}

func searchIndexedOnce(ctx context.Context, p IndexedSearchClient, binding Binding, request SearchRequest, selected *SearchStream, published bool) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx = scopedSearchContext(ctx, binding, published)
	if binding.Status != "searchable" || binding.ValidUntil == nil || time.Now().Unix() >= *binding.ValidUntil {
		return nil, fmt.Errorf("source acquisition/access is not searchable")
	}
	raw, err := buildSearchQuery(binding, request, *selected, published)
	if err != nil {
		return nil, err
	}
	indexName := ""
	semantic := request.Mode == "semantic"
	if semantic {
		indexName = selected.Retrieval.Semantic.Index
	} else {
		indexName = selected.Retrieval.FullText.Index
	}
	var response []byte
	var consistency string
	if published {
		// Native evidence travels with the hits. Never consult a second
		// generation or retry a query when the evidence is missing.
		response, err = p.Query(ctx, binding.Table, raw)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if binding.ValidUntil == nil || time.Now().Unix() >= *binding.ValidUntil {
			return nil, fmt.Errorf("source access expired during retrieval")
		}
		if _, err := SearchConsistency(response); err != nil {
			return nil, err
		}
		consistency = "published"
	} else {
		response, consistency, err = queryObservedIndex(ctx, p, binding, selected, indexName, semantic, raw)
		if err != nil {
			return nil, err
		}
	}
	if request.RequireSnapshot && consistency != "retained_snapshot" {
		return nil, fmt.Errorf("operation requires a retained snapshot; native runtime returned %s", consistency)
	}
	// Keep native hits opaque. Decoding arbitrary evidence into interface values
	// both rounds JSON numbers and allocates a second object tree for the result.
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(response, &envelope); err != nil {
		return nil, err
	}
	result := envelope
	if raw, ok := envelope["responses"]; ok {
		var responses []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &responses); err != nil {
			return nil, err
		}
		if len(responses) != 1 {
			return nil, fmt.Errorf("unexpected search response count")
		}
		result = responses[0]
	}
	hits := bytes.TrimSpace(result["hits"])
	if len(hits) == 0 || hits[0] != '{' {
		return nil, fmt.Errorf("native search hits unavailable")
	}
	// Unretained relevance results cannot prove authoritative absence.
	meta := map[string]any{"source_id": binding.ID, "stream": selected.Name, "index": indexName, "mode": request.Mode, "purpose": selected.Purpose, "generated": selected.Generated, "consistency": consistency}
	if published {
		if err := publishedMetadata(result, *selected, indexName, semantic, meta); err != nil {
			return nil, err
		}
	}
	metadata, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	envelope["source_search"] = metadata
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, err
	}
	return deliverSearchResponse(ctx, binding, encoded)
}

// queryObservedIndex preserves the compatibility checks for older servers,
// semantic streams and explicit snapshot requests.
func queryObservedIndex(ctx context.Context, p IndexedSearchClient, binding Binding, selected *SearchStream, indexName string, semantic bool, raw []byte) ([]byte, string, error) {
	type observation struct {
		fence, config [32]byte
		incarnation   string
	}
	observe := func() (observation, error) {
		response, err := p.InspectSearchIndex(ctx, binding.Table, indexName)
		if err != nil {
			return observation{}, err
		}
		index, err := decodeSearchIndex(response)
		if err != nil {
			return observation{}, err
		}
		if err = checkNativeStream(*selected, index, semantic); err != nil {
			return observation{}, err
		}
		if !index.Status.Readiness.Complete || !index.Status.Readiness.Queryable {
			return observation{}, errSearchIndexIncomplete
		}
		encoded, err := json.Marshal(index.Config)
		return observation{sha256.Sum256(index.Status.fence), sha256.Sum256(encoded), index.Status.incarnation}, err
	}
	before, err := observe()
	if err != nil {
		return nil, "", err
	}
	response, err := p.Query(ctx, binding.Table, raw)
	if err != nil {
		return nil, "", err
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	// A failed operation has no results to fence. Preserve its status even
	// if another index inspection would itself fail or time out.
	consistency, err := SearchConsistency(response)
	if err != nil {
		return nil, "", err
	}
	after, err := observe()
	if err != nil {
		return nil, "", err
	}
	if time.Now().Unix() >= *binding.ValidUntil {
		return nil, "", fmt.Errorf("source access expired during retrieval")
	}
	// A retained full-text result pins the query read even if ingestion
	// advanced while we were reading. Both observations must still be ready
	// and identify the same physical index. Never infer stability from a row filter.
	if before != after && (semantic || consistency != "retained_snapshot" || before.incarnation == "" || before.incarnation != after.incarnation || before.config != after.config) {
		return nil, "", errSearchGenerationChanged
	}
	return response, consistency, nil
}

// Large hits can take significant time to encode after the last I/O.
// A valid native read does not extend the caller's access or deadline.
func deliverSearchResponse(ctx context.Context, binding Binding, encoded []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if binding.ValidUntil == nil || time.Now().Unix() >= *binding.ValidUntil {
		return nil, fmt.Errorf("source access expired during retrieval")
	}
	return encoded, nil
}

// Store numbers losslessly. Rounding a malformed dimension to the
// requested integer would incorrectly accept an incompatible projection.
type publishedConfig map[string]any

func (c *publishedConfig) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return dec.Decode((*map[string]any)(c))
}

type publishedObservation struct {
	GroupID uint64 `json:"group_id"`
	Proof   struct {
		Mode   string          `json:"mode"`
		Index  string          `json:"index"`
		Config publishedConfig `json:"config"`
		Read   *uint64         `json:"read_revision"`
	} `json:"consistency"`
	Freshness struct {
		Target   *uint64 `json:"target_revision"`
		CaughtUp *bool   `json:"caught_up"`
	} `json:"freshness"`
}

func (o publishedObservation) validRevisions() bool {
	p, f := o.Proof, o.Freshness
	return p.Read != nil && f.Target != nil && f.CaughtUp != nil && *p.Read <= *f.Target && *f.CaughtUp == (*p.Read == *f.Target)
}

func (o publishedObservation) validate(stream SearchStream, index string, semantic bool) error {
	p := o.Proof
	if p.Mode != "published" || p.Index != index || !o.validRevisions() {
		return fmt.Errorf("missing or incompatible published read evidence")
	}
	if semantic {
		// Public receipts must carry an explicit, integral dimension and
		// distance metric. Legacy index readback can apply defaults.
		dimension, ok := p.Config["dimension"].(json.Number)
		dim, err := dimension.Int64()
		sparse, hasSparse := p.Config["sparse"]
		binding := stream.Retrieval.Semantic
		if !ok || err != nil || (hasSparse && sparse != false) || binding == nil || !binding.External || dim != int64(binding.VectorSpace.Dimension) || p.Config["distance_metric"] != string(binding.VectorSpace.Metric) {
			return fmt.Errorf("missing or incompatible published vector projection")
		}
	}
	return checkNativeStream(stream, nativeSearchIndex{Config: p.Config}, semantic)
}

// A distributed read has independent counters. Never turn these into a
// scalar revision or let one valid group attest to another group's stream.
func publishedMetadata(result map[string]json.RawMessage, stream SearchStream, index string, semantic bool, meta map[string]any) error {
	// The revision can be valid even when execution returned partial hits.
	var status int
	if json.Unmarshal(result["status"], &status) != nil || status != 200 {
		return fmt.Errorf("incomplete published read evidence")
	}
	raw, distributed := result["shard_reads"]
	if !distributed {
		var o publishedObservation
		if json.Unmarshal(result["consistency"], &o.Proof) != nil || json.Unmarshal(result["freshness"], &o.Freshness) != nil {
			return fmt.Errorf("invalid published read evidence")
		}
		if err := o.validate(stream, index, semantic); err != nil {
			return err
		}
		meta["freshness"] = management.ReadFreshness{ReadRevision: *o.Proof.Read, TargetRevision: *o.Freshness.Target, CaughtUp: *o.Freshness.CaughtUp}
		return nil
	}
	var observations []publishedObservation
	if result["consistency"] != nil || result["freshness"] != nil || json.Unmarshal(raw, &observations) != nil || len(observations) == 0 {
		return fmt.Errorf("invalid distributed published read evidence")
	}
	seen := make(map[uint64]bool, len(observations))
	shards := make([]management.ShardFreshness, 0, len(observations))
	for _, o := range observations {
		if o.GroupID == 0 || seen[o.GroupID] {
			return fmt.Errorf("invalid published group identity")
		}
		seen[o.GroupID] = true
		if err := o.validate(stream, index, semantic); err != nil {
			return err
		}
		if !reflect.DeepEqual(o.Proof.Config, observations[0].Proof.Config) {
			return fmt.Errorf("inconsistent published projections")
		}
		shards = append(shards, management.ShardFreshness{GroupId: o.GroupID, ReadRevision: *o.Proof.Read, TargetRevision: *o.Freshness.Target, CaughtUp: *o.Freshness.CaughtUp})
	}
	meta["shard_freshness"] = shards
	return nil
}

// A successful HTTP request can carry a failed operation. Keep only its
// numeric status so diagnostics never include the upstream error payload.
type nativeQueryFailure int

func (nativeQueryFailure) Error() string { return "native query failed" }
func (e nativeQueryFailure) HTTPStatus() int {
	if e >= 400 && e <= 599 {
		return int(e)
	}
	return 0
}

// SearchConsistency reports what the response actually observed, not a blanket
// capability inferred from an endpoint or successful write acknowledgement.
func SearchConsistency(raw []byte) (string, error) {
	var response struct {
		Responses []struct {
			Error          json.RawMessage `json:"error"`
			Status         int             `json:"status"`
			RemoteSnapshot string          `json:"remote_snapshot"`
			LiveRead       bool            `json:"live_read"`
		} `json:"responses"`
		Status         int             `json:"status"`
		RemoteSnapshot string          `json:"remote_snapshot"`
		LiveRead       bool            `json:"live_read"`
		Error          json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return "unknown", err
	}
	if (response.Status != 0 && response.Status != 200) || len(response.Error) > 0 && string(response.Error) != "null" {
		return "unknown", nativeQueryFailure(response.Status)
	}
	if len(response.Responses) > 0 {
		if len(response.Responses) != 1 {
			return "unknown", fmt.Errorf("unexpected search response count")
		}
		r := response.Responses[0]
		if (r.Status != 0 && r.Status != 200) || len(r.Error) > 0 && string(r.Error) != "null" {
			return "unknown", nativeQueryFailure(r.Status)
		}
		response.RemoteSnapshot = r.RemoteSnapshot
		response.LiveRead = r.LiveRead
	}
	if response.RemoteSnapshot != "" {
		return "retained_snapshot", nil
	}
	if response.LiveRead {
		return "live_read", nil
	}
	// Unordered relevance queries do not promise a retained generation.
	// Absence of a token is never upgraded into snapshot or live-read proof.
	return "unretained", nil
}
