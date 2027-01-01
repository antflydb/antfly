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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sources/management"
)

// Federation is request-scoped. Resolve must read current authority, including
// after the last provider returns. Scope binds catalog cursors to the principal.
type Federation struct {
	// RequiredSource binds a host's delegated request to a successful provider
	// check. Never forward other evidence to inference if that grant failed.
	RequiredSource string
	Inference      *SourceInference
	Models         func(context.Context, management.RankedRequest) (*SourceInference, error)
	Scope          string
	Resolve        func(context.Context) ([]SearchTarget, error)
}

// SearchTarget binds a provider to one already-authorized source. Fence covers
// account, policy and publication identity, excluding routine lease extensions.
type SearchTarget struct {
	Source   management.RankedSource
	Fence    string
	Provider RankedProvider
}

// A provider is constructed by the host. It receives neither the other selected
// sources nor their content. It must honor cancellation and bound wire reads.
type RankedProvider interface {
	Search(context.Context, RankedQuery) (RankedPage, error)
}
type RankedQuery struct {
	Text, Method    string
	Filters         map[string]string
	Limit           int
	RequireSnapshot bool
}

// Citation byte limits apply to the final identifier and URI supplied by
// each provider. Providers can diagnose violations before fusion.
const (
	MaxRankedItemIDBytes = 1024
	MaxRankedURIBytes    = 2048
)

type RankedPage struct {
	// Request-local proofs for results whose provider ACLs can change
	// independently of the catalog. Never serialize or cache them.
	proofs              []viewerProof
	ShardFreshness      []management.ShardFreshness
	Freshness           *management.ReadFreshness
	Hits                []management.RankedHit
	Method, Consistency string
	Truncated           bool
}
type SearchFailure struct {
	Code       string
	RetryAfter int
}

func (e *SearchFailure) Error() string { return e.Code }

// A delay outside the protocol bound cannot safely be shortened.
func rankedRetryAfter(e *SearchFailure) int {
	if (e.Code == "throttled" || e.Code == "unavailable") && e.RetryAfter > 0 && e.RetryAfter <= 86400 {
		return e.RetryAfter
	}
	return 0
}

const (
	maxTargets = 16
	maxWindow  = 20
)

func (f Federation) resolve(ctx context.Context) ([]SearchTarget, string, error) {
	if f.Scope == "" || f.Resolve == nil {
		return nil, "", management.Failure(503, "search_unavailable")
	}
	targets, err := f.Resolve(ctx)
	if err != nil {
		return nil, "", err
	}
	if len(targets) > MaxProfileSources {
		return nil, "", management.Failure(413, "catalog_too_large")
	}
	targets = slices.Clone(targets)
	sort.Slice(targets, func(i, j int) bool { return targets[i].Source.Id < targets[j].Source.Id })
	h := sha256.New()
	enc := json.NewEncoder(h)
	_ = enc.Encode(f.Scope)
	for i, t := range targets {
		s := t.Source
		if len(s.SyncState) > 64 || s.UnavailableFiles < 0 || len(s.Methods) > 16 || len(s.Filters) > 32 || len(s.Status) > 64 || s.Id == "" || len(s.Id) > 128 || s.Name == "" || len(s.Name) > 512 || len(s.Provider) > 128 || t.Fence == "" || (s.Mode != "indexed" && s.Mode != "live" && s.Mode != "hybrid") || (i > 0 && s.Id == targets[i-1].Source.Id) {
			return nil, "", management.Failure(503, "invalid_catalog")
		}
		for _, keys := range [][]string{s.Methods, s.Filters} {
			for _, v := range keys {
				if len(v) > 64 {
					return nil, "", management.Failure(503, "invalid_catalog")
				}
			}
		}
		// Refresh progress cannot invalidate a still-authorized publication.
		// The target fence continues to cover policy and publication changes.
		s.SyncState = ""
		s.UnavailableFiles = 0
		_ = enc.Encode(s)
		_ = enc.Encode(t.Fence)
	}
	return targets, hex.EncodeToString(h.Sum(nil)), nil
}

func (f Federation) RankedCatalog(ctx context.Context, limit int, cursor string) (out management.RankedCatalog, err error) {
	if limit < 1 || limit > 100 {
		return out, management.Failure(400, "invalid_limit")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ts, rev, err := f.resolve(ctx)
	if err != nil {
		return out, err
	}
	start := 0
	if cursor != "" {
		old, n, ok := strings.Cut(cursor, ".")
		start, err = strconv.Atoi(n)
		if !ok || err != nil || start <= 0 || start >= len(ts) || old != rev {
			return out, management.Failure(409, "catalog_changed")
		}
	}
	end := min(start+limit, len(ts))
	out.Revision = rev
	out.Data = make([]management.RankedSource, 0, end-start)
	for _, t := range ts[start:end] {
		out.Data = append(out.Data, t.Source)
	}
	if end < len(ts) {
		out.NextCursor = rev + "." + strconv.Itoa(end)
	}
	return out, nil
}

func (f Federation) RankedSearch(ctx context.Context, r management.RankedRequest) (out management.RankedResponse, err error) {
	if !validTask(r) {
		return out, management.Failure(400, "invalid_task")
	}
	if r.Limit == 0 {
		r.Limit = 10
	}
	if r.Limit < 1 || r.Limit > maxWindow || len(r.Sources) < 1 || len(r.Sources) > maxTargets || strings.TrimSpace(r.Text) == "" || len(r.Text) > 4096 || len(r.Filters) > 8 || r.Revision == "" {
		return out, management.Failure(400, "invalid_search")
	}
	for k, v := range r.Filters {
		if k == "" || len(v) > 256 || v == "" {
			return out, management.Failure(400, "invalid_filter")
		}
	}
	budget := 20 * time.Second
	if r.Task != "" {
		budget = 48 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	targets, rev, err := f.resolve(ctx)
	if err != nil {
		return out, err
	}
	if r.Revision != rev {
		return out, management.Failure(409, "catalog_changed")
	}
	selected := make([]SearchTarget, 0, len(r.Sources))
	seen := map[string]bool{}
	// Resolve the complete selection and consent before any external disclosure.
	for _, id := range r.Sources {
		i, ok := slices.BinarySearchFunc(targets, id, compareID)
		if !ok || seen[id] {
			return out, management.Failure(400, "invalid_selection")
		}
		seen[id] = true
		t := targets[i]
		if t.Source.Mode != "indexed" && (!r.AllowLive || r.RequireSnapshot) {
			if r.RequireSnapshot {
				return out, management.Failure(400, "snapshot_unsupported")
			}
			return out, management.Failure(400, "live_consent_required")
		}
		for k := range r.Filters {
			if !slices.Contains(t.Source.Filters, k) {
				return out, management.Failure(400, "unsupported_filter")
			}
		}
		if r.Method != "" && !slices.Contains(t.Source.Methods, r.Method) {
			return out, management.Failure(400, "unsupported_method")
		}
		selected = append(selected, t)
	}
	if f.RequiredSource != "" && !seen[f.RequiredSource] {
		return out, management.Failure(403, "required_source_missing")
	}
	if r.Task != "" {
		if f.Models != nil {
			f.Inference, err = f.Models(ctx, r)
			if err != nil {
				return out, err
			}
		} else if r.Decider != "" || r.Generator != "" {
			return out, management.Failure(400, "model_selection_unavailable")
		}
	}
	q := RankedQuery{Text: r.Text, Limit: r.Limit, Method: r.Method, Filters: r.Filters, RequireSnapshot: r.RequireSnapshot}
	pages := make([]RankedPage, len(selected))
	out.Outcomes = make([]management.RankedOutcome, len(selected))
	work, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	rankedWorkers(len(selected), func(i int) {
		pages[i], out.Outcomes[i] = runRanked(work, selected[i], q)
	})
	failures, err := f.verifyPages(ctx, pages, func(current []SearchTarget, _ string) error {
		for i, t := range selected {
			j, ok := slices.BinarySearchFunc(current, t.Source.Id, compareID)
			o := &out.Outcomes[i]
			if !ok || current[j].Fence != t.Fence || current[j].Source.Status != t.Source.Status || current[j].Source.Mode != t.Source.Mode || current[j].Source.Provider != t.Source.Provider {
				*o = management.RankedOutcome{SourceId: t.Source.Id, Status: "access_changed", ObservedAt: int(time.Now().Unix())}
			}
			if o.Status != "ok" {
				pages[i] = RankedPage{}
			}
		}
		return nil
	})
	if err != nil {
		return management.RankedResponse{}, err
	}
	for i, failure := range failures {
		if failure != nil && out.Outcomes[i].Status == "ok" {
			out.Outcomes[i] = failure.outcome(selected[i].Source.Id)
		}
	}
	if ctx.Err() != nil {
		return management.RankedResponse{}, management.Failure(503, "search_timeout")
	}
	successful := 0
	for i, t := range selected {
		o := &out.Outcomes[i]
		if o.Status != "ok" {
			if t.Source.Id == f.RequiredSource {
				return management.RankedResponse{}, management.Failure(403, "required_source_failed")
			}
			pages[i] = RankedPage{}
			out.Partial = true
			continue
		}
		successful++
		out.Truncated = out.Truncated || o.Truncated
	}
	if successful == 0 {
		return failedRankedSearch(out.Outcomes)
	}
	hits := mergeRanks(pages)
	out.Truncated = out.Truncated || len(hits) > r.Limit
	out.Hits = hits[:min(r.Limit, len(hits))]
	if r.Task != "" {
		return f.infer(ctx, r, selected, pages, out)
	}
	return out, nil
}

func (e *SearchFailure) outcome(id string) management.RankedOutcome {
	return management.RankedOutcome{SourceId: id, Status: e.Code, RetryAfter: rankedRetryAfter(e), ObservedAt: int(time.Now().Unix())}
}

func failedRankedSearch(outcomes []management.RankedOutcome) (management.RankedResponse, error) {
	out := management.RankedResponse{Outcomes: outcomes, Partial: true}
	if len(outcomes) == 1 {
		switch outcomes[0].Status {
		case "needs_consent":
			return out, management.Failure(403, "needs_consent")
		case "unsupported":
			return out, management.Failure(422, "unsupported")
		case "throttled":
			return out, management.Failure(429, "throttled")
		case "access_changed":
			return out, management.Failure(409, "access_changed")
		}
	}
	return out, management.Failure(503, "all_sources_failed")
}

// Keep the same source fanout bound during retrieval and reauthorization.
func rankedWorkers(n int, run func(int)) {
	if n == 1 {
		run(0)
		return
	}
	var wg sync.WaitGroup
	jobs := make(chan int, n)
	for i := range n {
		jobs <- i
	}
	close(jobs)
	for range min(4, n) {
		wg.Go(func() {
			for i := range jobs {
				run(i)
			}
		})
	}
	wg.Wait()
}

// Check source grants before disclosing file identities to a viewer provider.
// Its reply can arrive after a source grant was revoked, including a grant
// for a different page in the same request. Recheck the whole selection then.
func (f Federation) verifyPages(ctx context.Context, pages []RankedPage, check func([]SearchTarget, string) error) ([]*SearchFailure, error) {
	checkGrants := func() error {
		if ctx.Err() != nil {
			return management.Failure(503, "search_timeout")
		}
		current, revision, err := f.resolve(ctx)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return management.Failure(503, "search_timeout")
		}
		return check(current, revision)
	}
	if err := checkGrants(); err != nil {
		return nil, err
	}
	var pending []int
	for i, p := range pages {
		if len(p.proofs) > 0 {
			pending = append(pending, i)
		}
	}
	if len(pending) == 0 {
		return nil, nil
	}
	// A stalled provider must not consume the deadline for checking the
	// grants of every other source. Share one budget across all workers,
	// leaving up to a second for the mandatory final check on the parent.
	budget := 12 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		budget = min(budget, remaining-min(time.Second, remaining/4))
	}
	viewers, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	failures := make([]*SearchFailure, len(pages))
	rankedWorkers(len(pending), func(j int) {
		i := pending[j]
		failures[i] = pages[i].verifyViewers(viewers)
	})
	return failures, checkGrants()
}

func compareID(t SearchTarget, id string) int { return strings.Compare(t.Source.Id, id) }

func runRanked(ctx context.Context, t SearchTarget, q RankedQuery) (RankedPage, management.RankedOutcome) {
	o := management.RankedOutcome{SourceId: t.Source.Id, Status: "unavailable", ObservedAt: int(time.Now().Unix())}
	if ctx.Err() != nil {
		o.Status = "timeout"
		return RankedPage{}, o
	}
	if t.Provider == nil || !(t.Source.Mode == "live" && t.Source.Status == "connected" || (t.Source.Mode == "indexed" || t.Source.Mode == "hybrid") && t.Source.Status == "searchable") {
		return RankedPage{}, o
	}
	q.Filters = maps.Clone(q.Filters)
	p, err := t.Provider.Search(ctx, q)
	o.ObservedAt = int(time.Now().Unix())
	if err != nil || ctx.Err() != nil {
		var failure *SearchFailure
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			o.Status = "timeout"
		} else if errors.As(err, &failure) {
			switch failure.Code {
			case "throttled", "needs_consent", "unsupported", "unavailable", "timeout":
				o.Status = failure.Code
				o.RetryAfter = rankedRetryAfter(failure)
			}
		}
		return RankedPage{}, o
	}
	if !p.prepareForMerge(t.Source.Id, q) {
		if t.Source.Mode == "indexed" {
			indexedWarning(ctx, "ranked_response", nil, &SearchFailure{Code: "unavailable"})
		}
		return RankedPage{}, o
	}
	o.Method = p.Method
	o.Consistency = p.Consistency
	o.Freshness = p.Freshness
	o.ShardFreshness = p.ShardFreshness
	o.Status = "ok"
	o.Truncated = p.Truncated
	return p, o
}

// Validate and bind the provider's hits in a single pass. Discard the
// entire page on failure, including any hits already bound to this source.
func (p *RankedPage) prepareForMerge(sourceID string, q RankedQuery) bool {
	if len(p.Hits) > q.Limit || len(p.Method) > 64 || len(p.Consistency) > 64 || q.RequireSnapshot && p.Consistency != "retained_snapshot" {
		return false
	}
	p.Hits = slices.Clone(p.Hits)
	for i := range p.Hits {
		h := &p.Hits[i]
		if h.ItemId == "" || len(h.ItemId) > MaxRankedItemIDBytes || len(h.Uri) > MaxRankedURIBytes || len(h.Title) > 512 || len(h.Snippet) > 2048 || !utf8.ValidString(h.Snippet) {
			return false
		}
		h.SourceId = sourceID
		h.Probability = nil
	}
	return true
}

// Only IDs in the same source share an authority boundary. A duplicate within
// one list contributes once, regardless of its number of matching passages.
func mergeRanks(pages []RankedPage) []management.RankedHit {
	type key struct{ source, item string }
	scores := map[key]float64{}
	hits := []management.RankedHit{}
	for _, page := range pages {
		seen := map[key]bool{}
		for i, h := range page.Hits {
			k := key{h.SourceId, h.ItemId}
			if seen[k] {
				continue
			}
			seen[k] = true
			if scores[k] == 0 {
				hits = append(hits, h)
			}
			scores[k] += 1 / float64(61+i)
		}
	}
	sort.Slice(hits, func(i, j int) bool {
		a, b := hits[i], hits[j]
		x, y := scores[key{a.SourceId, a.ItemId}], scores[key{b.SourceId, b.ItemId}]
		if x != y {
			return x > y
		}
		if a.SourceId != b.SourceId {
			return a.SourceId < b.SourceId
		}
		return a.ItemId < b.ItemId
	})
	return hits
}

// HybridTarget joins two authorized views of one logical source. key must
// identify the same object across views, including its tenant and namespace.
// No result from either view is returned if the other fails.
func HybridTarget(indexed, live SearchTarget, key func(mode string, hit management.RankedHit) string) (SearchTarget, error) {
	a, b := indexed.Source, live.Source
	if a.Mode != "indexed" || b.Mode != "live" || a.Id != b.Id || a.Id == "" || a.Provider != b.Provider || key == nil || indexed.Fence == "" || live.Fence == "" {
		return SearchTarget{}, errors.New("incompatible hybrid views")
	}
	src := a
	src.Mode = "hybrid"
	src.Methods = nil
	src.Filters = nil
	if len(a.Methods) > 0 && len(b.Methods) > 0 {
		src.Methods = []string{"auto"}
	}
	if a.Status != "searchable" || b.Status != "connected" || indexed.Provider == nil || live.Provider == nil {
		src.Status = "unavailable"
	}
	fence, _ := json.Marshal([]string{indexed.Fence, live.Fence})
	return SearchTarget{Source: src, Fence: string(fence), Provider: hybridProvider{indexed, live, key}}, nil
}

type hybridProvider struct {
	indexed, live SearchTarget
	key           func(string, management.RankedHit) string
}

func (h hybridProvider) Search(ctx context.Context, q RankedQuery) (RankedPage, error) {
	if q.RequireSnapshot || len(q.Filters) > 0 || q.Method != "" && q.Method != "auto" || len(h.indexed.Source.Methods) == 0 || len(h.live.Source.Methods) == 0 {
		return RankedPage{}, &SearchFailure{Code: "unsupported"}
	}
	q.Method = ""
	out := RankedPage{Method: "auto", Consistency: "mixed"}
	var pages []RankedPage
	// Run sequentially inside one worker to preserve the federation's fanout cap.
	for _, t := range []SearchTarget{h.indexed, h.live} {
		p, o := runRanked(ctx, t, q)
		if o.Status != "ok" {
			return RankedPage{}, &SearchFailure{Code: o.Status, RetryAfter: o.RetryAfter}
		}
		for i, hit := range p.Hits {
			id := h.key(t.Source.Mode, hit)
			if id == "" || len(id) > 1024 || !utf8.ValidString(id) {
				return RankedPage{}, errors.New("invalid hybrid item identity")
			}
			p.Hits[i].ItemId = id
		}
		out.proofs = append(out.proofs, p.proofs...)
		pages = append(pages, p)
		out.Truncated = out.Truncated || p.Truncated
	}
	hits := mergeRanks(pages)
	out.Truncated = out.Truncated || len(hits) > q.Limit
	out.Hits = hits[:min(len(hits), q.Limit)]
	return out, nil
}
