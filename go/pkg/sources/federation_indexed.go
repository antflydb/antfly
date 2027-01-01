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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sources/management"
)

func (b localManagement) Federation() management.RankedService {
	return Federation{Models: b.sourceModels, Scope: "standalone-admin", Resolve: b.rankedTargets}
}

// Require evidence on every native response. Include the policy in
// discovery so changing it invalidates outstanding catalog revisions.
func (p Profile) indexedTarget(rec CatalogRecord, client IndexedSearchClient, fence string) SearchTarget {
	if p.RequirePublishedText {
		client = PublishedTextClient{IndexedSearchClient: client}
		fence += ":published-text"
	}
	return IndexedTarget(rec, client, fence)
}

func (b localManagement) rankedTargets(ctx context.Context) ([]SearchTarget, error) {
	s := b.s
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, management.Failure(503, "source_service_closed")
	}
	p := cloneProfile(s.profile)
	s.mu.Unlock()
	var targets []SearchTarget
	if s.liveTargets != nil {
		live, err := s.liveTargets(ctx)
		if err != nil {
			return nil, err
		}
		for _, t := range live {
			if t.Source.Mode != "live" {
				return nil, fmt.Errorf("expected live provider")
			}
		}
		targets = append(targets, live...)
	}
	if len(p.Sources) == 0 {
		return targets, nil
	}
	publisher := &Publisher{Endpoint: p.Endpoint}
	if p.DataPlaneTokenEnv != "" {
		publisher.Token = os.Getenv(p.DataPlaneTokenEnv)
		if publisher.Token == "" {
			return nil, fmt.Errorf("missing data credential")
		}
	}
	ids := make([]string, len(p.Sources))
	for i, v := range p.Sources {
		ids[i] = v.ID
	}
	records, err := (CatalogStore{Client: publisher, Table: p.CatalogTable}).Read(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, v := range p.Sources {
		conn := p.Connections[v.Connection]
		rec := records[v.ID]
		identity, err := sourceAcquisitionIdentity(v, conn)
		var receipt completedPublication
		t := SearchTarget{Source: management.RankedSource{Id: v.ID, Name: v.Alias, Mode: "indexed", Provider: conn.Provider, Status: "unavailable"}, Fence: sourceRevision(v)}
		if t.Source.Name == "" {
			t.Source.Name = v.ID
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == nil && identity != "" && rec.Source.ID == v.ID && rec.Source.Table == v.Table && rec.Provider == conn.Provider &&
			loadJSON(filepath.Join(s.runnerPath(), v.ID+".publication.json"), &receipt, 1<<20) == nil && receipt.Endpoint == p.Endpoint && receipt.SourceID == v.ID && receipt.Table == v.Table && receipt.Identity == identity && receipt.Revision == rec.PublishedRevision {
			t = p.indexedTarget(rec, publisher, t.Fence+":"+identity)
			if s.hybridView != nil {
				live, key, e := s.hybridView(ctx, t.Source)
				if e != nil {
					return nil, e
				}
				if key != nil {
					t, e = HybridTarget(t, live, key)
					if e != nil {
						return nil, e
					}
				}
			}
		}
		targets = append(targets, t)
	}
	return targets, nil
}

type indexedProvider struct {
	viewer  ViewerAuthorizer
	methods []string
	client  IndexedSearchClient
	binding Binding
}

// IndexedTarget uses the host's authorized binding, including any per-reader
// filter. Caller-supplied tables and predicates are never accepted over the wire.
func IndexedTarget(rec CatalogRecord, client IndexedSearchClient, fence string) SearchTarget {
	return ViewerIndexedTarget(rec, client, fence, nil)
}

// ViewerIndexedTarget is the only indexed target that can expose a provider
// publication. Ordinary targets fail closed even when the caller is an admin.
func ViewerIndexedTarget(rec CatalogRecord, client IndexedSearchClient, fence string, viewer ViewerAuthorizer) SearchTarget {
	b := rec.Source
	s := management.RankedSource{Id: b.ID, Name: b.Alias, Mode: "indexed", Provider: rec.Provider, Status: b.Status, LastSync: int(b.LastSync)}
	if s.Name == "" {
		s.Name = b.ID
	}
	if b.ValidUntil == nil || *b.ValidUntil <= time.Now().Unix() || rec.PublishedRevision == "" {
		s.Status = "stale"
	}
	if rec.Permissions.Mode != "" && (rec.Permissions.Mode != "provider" || rec.Permissions.Public || len(rec.Permissions.Readers) != 0 || viewer == nil) {
		s.Status = "unavailable"
		return SearchTarget{Source: s, Fence: fence}
	}
	s.Methods = rankedTextMethods(b)
	return SearchTarget{Source: s, Fence: fence + ":" + rec.PublishedRevision, Provider: indexedProvider{viewer, s.Methods, client, b}}
}

// Discovery and every policy recheck inspect the entire catalog. Validate
// each binding once without building or encoding speculative native queries.
func rankedTextMethods(b Binding) []string {
	if b.SearchVersion != SearchVersion || ValidateSearchBindings(b.SearchVersion, b.Streams, b.Artifacts) != nil {
		return nil
	}
	var methods []string
	for _, method := range []string{"full_text", "semantic"} {
		stream, err := selectRankedStream(b, SearchRequest{Mode: method})
		if err != nil {
			continue
		}
		if method == "semantic" && !slices.Contains(stream.Retrieval.Semantic.QueryInputs, "text") {
			continue
		}
		methods = append(methods, method)
	}
	if len(methods) > 0 {
		if _, err := canonicalSearchFilter(b.Filter); err != nil {
			return nil
		}
	}
	return methods
}

// Only emit fixed categories for failed indexed operations. Never attach
// source identities, queries, upstream messages, or proof material.
func indexedWarning(ctx context.Context, phase string, err error, failure *SearchFailure) {
	id, ok := management.RankedRequestID(ctx)
	if !ok {
		return
	}
	reason := "unavailable"
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded):
		reason = "timeout"
	case ctx.Err() != nil || errors.Is(err, context.Canceled):
		reason = "canceled"
	case failure.Code == "timeout":
		reason = "timeout"
	case failure.Code == "access_changed":
		reason = "access_changed"
	case errors.Is(err, errSearchIndexIncomplete):
		reason = "index_incomplete"
	case transientSearchObservation(err):
		reason = "index_changed"
	case failure.Code == "throttled":
		reason = "throttled"
	case failure.RetryAfter > 0:
		reason = "cooldown"
	}
	slog.WarnContext(ctx, "indexed source search failed", "request_id", id, "phase", phase, "reason", reason)
}

// A viewer failure and a native read failure carry the same retry policy.
// Preserve cancellation even when a provider wraps a transport status.
func indexedFailure(ctx context.Context, phase string, err error) *SearchFailure {
	failure := &SearchFailure{Code: "unavailable"}
	var reported *SearchFailure
	switch {
	case ctx.Err() != nil, errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		failure.Code = "timeout"
	case errors.As(err, &reported):
		switch reported.Code {
		case "throttled", "unavailable", "timeout", "needs_consent", "unsupported":
			failure.Code = reported.Code
			failure.RetryAfter = rankedRetryAfter(reported)
		}
	default:
		status := indexedStatus(err)
		if status == http.StatusTooManyRequests {
			failure.Code = "throttled"
		}
		failure.RetryAfter = indexedCooldown(err, status, time.Now())
	}
	indexedWarning(ctx, phase, err, failure)
	return failure
}

// Some providers report quota exhaustion as a 403 with a typed reason.
func indexedStatus(err error) int {
	if IsRateLimited(err) {
		return http.StatusTooManyRequests
	}
	var remote interface{ HTTPStatus() int }
	var local *PublishHTTPError
	var google *GoogleHTTPError
	var provider *ProviderHTTPError
	switch {
	case errors.As(err, &remote):
		return remote.HTTPStatus()
	case errors.As(err, &local):
		return local.Status
	case errors.As(err, &google):
		return google.Status
	case errors.As(err, &provider):
		return provider.Status
	}
	return 0
}

// Without a transport status require a positive retry decision. Neither
// authorization errors nor arbitrary headers can turn into a delay.
func indexedCooldown(err error, status int, now time.Time) int {
	var decision interface{ AntflyRetryability() (bool, bool) }
	var retry, known bool
	if errors.As(err, &decision) {
		retry, known = decision.AntflyRetryability()
		if known && !retry {
			return 0
		}
	}
	switch status {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
	case 0:
		if !known || !retry {
			return 0
		}
	default:
		return 0
	}
	var until time.Time
	var remote interface{ AntflyRetryAfter() time.Time }
	var local *PublishHTTPError
	switch {
	case errors.As(err, &remote):
		until = remote.AntflyRetryAfter()
	case errors.As(err, &local):
		until = local.RetryAt
	}
	delay := until.Sub(now)
	if delay <= 0 || delay > 24*time.Hour {
		return 0
	}
	return int((delay + time.Second - 1) / time.Second)
}

func (p indexedProvider) Search(ctx context.Context, q RankedQuery) (RankedPage, error) {
	r := SearchRequest{Mode: q.Method, Text: q.Text, Limit: q.Limit, Matches: 1, RequireSnapshot: q.RequireSnapshot}
	if r.Mode == "" && len(p.methods) > 0 {
		r.Mode = p.methods[0]
	}
	if !slices.Contains(p.methods, r.Mode) {
		return RankedPage{}, &SearchFailure{Code: "unsupported"}
	}
	read, err := readIndexed(ctx, p.client, p.binding, r)
	if err != nil {
		phase := "compatibility_read"
		if read.stream == nil {
			phase = "stream_selection"
		} else if read.published {
			phase = "published_read"
		}
		return RankedPage{}, indexedFailure(ctx, phase, err)
	}
	field := read.stream.Field
	if r.Mode == "semantic" {
		field = read.stream.Retrieval.Semantic.MemberField
	}
	page, err := viewerPage(ctx, read.raw, r, p.binding.Fields, field, p.viewer)
	if err != nil {
		// The viewer check records its own phase.
		if _, reported := err.(*SearchFailure); !reported {
			return RankedPage{}, indexedFailure(ctx, "ranked_response", err)
		}
	}
	return page, err
}

// Native projections may return a field either as a literal dotted key or
// as a nested object. Read only declared fields, never arbitrary metadata.
func projectedString(raw json.RawMessage, path string) string {
	for depth := 0; depth < 64 && path != ""; depth++ {
		var object map[string]json.RawMessage
		if json.Unmarshal(raw, &object) != nil {
			return ""
		}
		if value, ok := object[path]; ok {
			var s string
			if json.Unmarshal(value, &s) == nil {
				return s
			}
			return ""
		}
		head, tail, ok := strings.Cut(path, ".")
		if !ok {
			return ""
		}
		raw, path = object[head], tail
	}
	return ""
}

func indexedPage(raw []byte, r SearchRequest, fields *DocumentFields, memberField string) (RankedPage, error) {
	return viewerPage(context.Background(), raw, r, fields, memberField, nil)
}

// A proof keeps only the provider identities and revisions admitted for
// this page. Recheck before release and after each blocking model call.
type viewerProof struct {
	check ViewerAuthorizer
	items []ViewerItem
}

// An authority lookup can fail before the first item or during a later
// recheck. Apply the same rules to both and never release a partial page.
func checkViewers(ctx context.Context, phase string, check ViewerAuthorizer, items []ViewerItem) ([]bool, *SearchFailure) {
	if ctx.Err() != nil {
		return nil, indexedFailure(ctx, phase, ctx.Err())
	}
	allowed, err := check(ctx, items)
	if err == nil && ctx.Err() == nil && len(allowed) == len(items) {
		return allowed, nil
	}
	return nil, indexedFailure(ctx, phase, err)
}

func (p RankedPage) verifyViewers(ctx context.Context) *SearchFailure {
	for _, proof := range p.proofs {
		allowed, failure := checkViewers(ctx, "viewer_recheck", proof.check, proof.items)
		if failure != nil {
			return failure
		}
		if slices.Contains(allowed, false) {
			failure := &SearchFailure{Code: "access_changed"}
			indexedWarning(ctx, "viewer_recheck", nil, failure)
			return failure
		}
	}
	return nil
}

func viewerPage(ctx context.Context, raw []byte, r SearchRequest, fields *DocumentFields, memberField string, viewer ViewerAuthorizer) (RankedPage, error) {
	if fields == nil {
		fields = CanonicalDocumentFields()
	}
	type hit struct {
		Hierarchy struct {
			Matches []struct {
				Source json.RawMessage `json:"_source"`
			} `json:"matches"`
		} `json:"hierarchy"`
		ID     string          `json:"_id"`
		Source json.RawMessage `json:"_source"`
	}
	type response struct {
		Hits struct {
			Hits  []hit
			Total struct {
				Value    uint64
				Relation string
			}
		}
	}
	var env struct {
		response
		Responses []response
		Info      struct {
			Consistency    string
			Freshness      *management.ReadFreshness
			ShardFreshness []management.ShardFreshness `json:"shard_freshness"`
		} `json:"source_search"`
	}
	if len(raw) > 8<<20 || json.Unmarshal(raw, &env) != nil || len(env.Responses) > 1 {
		return RankedPage{}, fmt.Errorf("invalid ranked response")
	}
	if len(env.Responses) == 1 {
		env.response = env.Responses[0]
	}
	if env.Hits.Hits == nil || len(env.Hits.Hits) > r.Limit {
		return RankedPage{}, fmt.Errorf("invalid ranked hits")
	}
	page := RankedPage{Method: r.Mode, Consistency: env.Info.Consistency, Freshness: env.Info.Freshness, ShardFreshness: env.Info.ShardFreshness, Truncated: env.Hits.Total.Value > uint64(len(env.Hits.Hits)) || env.Hits.Total.Relation == "gte"}
	var allowed []bool
	if viewer != nil {
		items := make([]ViewerItem, len(env.Hits.Hits))
		for i, h := range env.Hits.Hits {
			get := func(key string) string { return projectedString(h.Source, fields.Metadata+"."+key) }
			if get("resource") != "drive" {
				continue
			}
			drive := get("drive_id")
			if get("provider") == ProviderGoogleWorkspace {
				drive = get("shared_drive_id")
			}
			items[i] = ViewerItem{Provider: get("provider"), FileID: get("file_id"), DriveID: drive, Revision: projectedString(h.Source, fields.Revision), ContentRevision: get("content_revision"), ETag: get("viewer_etag")}
		}
		var failure *SearchFailure
		allowed, failure = checkViewers(ctx, "viewer_check", viewer, items)
		if failure != nil {
			return RankedPage{}, failure
		}
		var admitted []ViewerItem
		for i, ok := range allowed {
			if ok {
				admitted = append(admitted, items[i])
			}
		}
		if len(admitted) > 0 {
			page.proofs = []viewerProof{{check: viewer, items: admitted}}
		}
		// Native totals include denied items. Never forward them.
		page.Truncated = false
	}
	for i, h := range env.Hits.Hits {
		if viewer != nil && !allowed[i] {
			continue
		}
		title := projectedString(h.Source, fields.Path)
		if viewer != nil && title != "" {
			title = filepath.Base(title)
		}
		if title == "" {
			title = h.ID
		}
		var snippet string
		if matches := h.Hierarchy.Matches; len(matches) > 0 {
			snippet = projectedString(matches[0].Source, memberField)
			if snippet == "" {
				snippet = projectedString(matches[0].Source, "text")
			}
			if snippet == "" {
				snippet = projectedString(matches[0].Source, "$")
			}
		}
		page.Hits = append(page.Hits, management.RankedHit{ItemId: h.ID, ActivityAt: activityTime(h.Source, fields.Metadata), Title: shorten(title, 512), Uri: projectedString(h.Source, fields.URI), Snippet: shorten(snippet, 2048)})
	}
	return page, nil
}
func shorten(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	i := limit
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return strings.Clone(s[:i])
}

// Only project documented provider times. No other metadata is returned.
func activityTime(raw json.RawMessage, metadata string) string {
	if metadata == "" {
		return ""
	}
	get := func(k string) string { return projectedString(raw, metadata+"."+k) }
	var stamp string
	switch get("resource") {
	case "gmail":
		ms, err := strconv.ParseInt(get("internal_date"), 10, 64)
		if err != nil || ms <= 0 || ms > 253402300799999 {
			return ""
		}
		return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
	case "calendar":
		stamp = get("start.dateTime")
		if stamp == "" {
			if d, err := time.Parse(time.DateOnly, get("start.date")); err == nil {
				return d.Format(time.DateOnly)
			}
		}
	case "drive":
		stamp = get("modified_at")
	default:
		return ""
	}
	if t, err := time.Parse(time.RFC3339, stamp); err == nil {
		return t.UTC().Format(time.RFC3339Nano)
	}
	return ""
}
