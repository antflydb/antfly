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
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources/internal/httpresponse"
	jsonv2 "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	"github.com/google/uuid"
)

// RankedHTTPError carries optional, validated diagnostics from a failed catalog
// or search request. RetryAfter is in seconds. The client never retries a search.
// Use errors.As with *HTTPError for the underlying status and code.
type RankedHTTPError struct {
	*HTTPError
	RetryAfter int
	RequestID  string
}

func (e *RankedHTTPError) Unwrap() error { return e.HTTPError }

func rankedHTTPFailure(ctx, requestCtx context.Context, cancel context.CancelFunc, response *http.Response) error {
	failure := &RankedHTTPError{HTTPError: &HTTPError{Status: response.StatusCode, Code: "request_failed"}}
	if id := rankedResponseID(response.Header); id != uuid.Nil {
		failure.RequestID = id.String()
	}
	if failure.Status == http.StatusTooManyRequests || failure.Status == http.StatusServiceUnavailable {
		now := time.Now()
		if d := httpresponse.RetryAt(response.Header.Values("Retry-After"), now).Sub(now); d > 0 {
			failure.RetryAfter = int((d + time.Second - 1) / time.Second)
		}
	}
	// Error details are optional. A partial or stalled body cannot erase a
	// status and retry hint that already arrived in the response headers.
	raw, complete := httpresponse.ReadErrorBody(requestCtx, cancel, response, 64<<10)
	if err := ctx.Err(); err != nil {
		return transportFailure(ctx, err)
	}
	var detail Error
	if complete && json.Unmarshal(raw, &detail) == nil && detail.Version == ErrorVersionN1 && validID(detail.Code) {
		failure.Code = detail.Code
	}
	return failure
}

// A host may supply empty labels for a live provider. The fields themselves
// are required, and missing identity or routing information invalidates the page.
func decodeRankedCatalog(raw []byte, out *RankedCatalog) error {
	var wire struct {
		RankedCatalog
		Data []struct {
			RankedSource
			Status   *string `json:"status"`
			Provider *string `json:"provider"`
		} `json:"data"`
	}
	if err := jsonv2.Unmarshal(raw, &wire); err != nil || wire.Revision == "" || wire.Data == nil {
		return Failure(http.StatusBadGateway, "incomplete_response")
	}
	rows := make([]RankedSource, len(wire.Data))
	for i, r := range wire.Data {
		if r.Id == "" || r.Name == "" || r.Mode == "" || r.Status == nil || r.Provider == nil {
			return Failure(http.StatusBadGateway, "incomplete_response")
		}
		rows[i] = r.RankedSource
		rows[i].Status, rows[i].Provider = *r.Status, *r.Provider
	}
	*out = wire.RankedCatalog
	out.Data = rows
	return nil
}

// Keep at most one short, positive JSON integer. Do not retain arbitrary
// provider data, and never let the last of several duplicate hints win.
type rankedRetryHint struct {
	seen    bool
	seconds int
}

func (h *rankedRetryHint) UnmarshalJSON(raw []byte) error {
	if h.seen || len(raw) > 5 {
		h.seconds = 0
	} else if n, err := strconv.Atoi(string(raw)); err == nil && n > 0 && n <= 86400 {
		h.seconds = n
	}
	h.seen = true
	return nil
}

// Zero is a real revision. Keep field presence until we have checked the
// observation, including the difference between scalar and shard counters.
type rankedObservation struct {
	Group    *uint64 `json:"group_id"`
	Read     *uint64 `json:"read_revision"`
	Target   *uint64 `json:"target_revision"`
	CaughtUp *bool   `json:"caught_up"`
}

func (o rankedObservation) valid() bool {
	return o.Read != nil && o.Target != nil && o.CaughtUp != nil && *o.Read <= *o.Target && *o.CaughtUp == (*o.Read == *o.Target)
}

type rankedWireOutcome struct {
	RankedOutcome
	Hint   rankedRetryHint     `json:"retry_after"`
	Scalar *rankedObservation  `json:"freshness"`
	Shards []rankedObservation `json:"shard_freshness"`
}

func (o *rankedWireOutcome) decodeFreshness() bool {
	if f := o.Scalar; f != nil {
		if f.Group != nil || len(o.Shards) != 0 || !f.valid() {
			return false
		}
		o.Freshness = &ReadFreshness{ReadRevision: *f.Read, TargetRevision: *f.Target, CaughtUp: *f.CaughtUp}
		return true
	}
	if len(o.Shards) == 0 {
		// Live, legacy and unsuccessful outcomes may lack a database read.
		return o.Status != "ok" || o.Consistency != "published"
	}
	seen := make(map[uint64]bool, len(o.Shards))
	o.ShardFreshness = make([]ShardFreshness, len(o.Shards))
	for i, f := range o.Shards {
		if f.Group == nil || *f.Group == 0 || seen[*f.Group] || !f.valid() {
			return false
		}
		seen[*f.Group] = true
		o.ShardFreshness[i] = ShardFreshness{GroupId: *f.Group, ReadRevision: *f.Read, TargetRevision: *f.Target, CaughtUp: *f.CaughtUp}
	}
	return true
}

// Only run this check on a duplicate-name error. Feed every other token
// to a strict encoder so an ambiguous hint cannot hide a second status,
// identity, freshness record or result set anywhere in the response.
func uniqueExceptRetryHints(raw []byte) bool {
	d := jsontext.NewDecoder(bytes.NewReader(raw), jsontext.AllowDuplicateNames(true))
	e := jsontext.NewEncoder(io.Discard)
	for {
		token, err := d.ReadToken()
		if err != nil {
			return err == io.EOF
		}
		if d.StackDepth() == 3 && token.Kind() == '"' && token.String() == "retry_after" {
			if kind, n := d.StackIndex(3); kind == '{' && n%2 == 1 && strings.HasPrefix(string(d.StackPointer()), "/outcomes/") {
				if d.SkipValue() != nil {
					return false
				}
				continue
			}
		}
		if e.WriteToken(token) != nil {
			return false
		}
	}
}

type rankedEnvelope struct {
	RankedResponse
	Partial   *bool `json:"partial"`
	Truncated *bool `json:"truncated"`
	Hits      []struct {
		RankedHit
		Title *string `json:"title"`
	} `json:"hits"`
	Outcomes []rankedWireOutcome `json:"outcomes"`
}

// Decode healthy replies once. Repeated advisory fields are discarded by
// rankedRetryHint, never combined with partially decoded values.
func decodeRankedResponse(raw []byte, req RankedRequest, out *RankedResponse) error {
	invalid := func() error { return Failure(http.StatusBadGateway, "incomplete_response") }
	var wire rankedEnvelope
	if err := jsonv2.Unmarshal(raw, &wire); err != nil {
		if !errors.Is(err, jsontext.ErrDuplicateName) || !uniqueExceptRetryHints(raw) {
			return invalid()
		}
		wire = rankedEnvelope{}
		if jsonv2.Unmarshal(raw, &wire, jsontext.AllowDuplicateNames(true)) != nil {
			return invalid()
		}
	}
	*out = wire.RankedResponse
	limit := req.Limit
	if limit == 0 {
		limit = 10
	}
	if wire.Hits == nil || len(wire.Hits) > limit || wire.Partial == nil || wire.Truncated == nil ||
		len(wire.Outcomes) == 0 || len(wire.Outcomes) != len(req.Sources) {
		return invalid()
	}
	out.Truncated = *wire.Truncated
	out.Outcomes = make([]RankedOutcome, len(wire.Outcomes))
	// Match by ID and expose a stable order even if providers finished in
	// a different order. Each requested ID must have exactly one outcome.
	positions := make(map[string]int, len(req.Sources))
	for i, id := range req.Sources {
		positions[id] = i
	}
	successes := 0
	for _, o := range wire.Outcomes {
		i, selected := positions[o.SourceId]
		if !selected || o.SourceId == "" || out.Outcomes[i].SourceId != "" || o.Status == "" || o.ObservedAt <= 0 || !o.decodeFreshness() {
			return invalid()
		}
		if o.Status == "ok" {
			if req.RequireSnapshot && o.Consistency != "retained_snapshot" {
				return invalid()
			}
			successes++
		}
		out.Outcomes[i] = o.RankedOutcome
		if o.Status == "throttled" || o.Status == "unavailable" {
			out.Outcomes[i].RetryAfter = o.Hint.seconds
		}
	}
	out.Partial = successes < len(out.Outcomes)
	if successes == 0 || out.Partial != *wire.Partial || !validRankedAnswer(req.Task, out, len(wire.Hits)) {
		return invalid()
	}
	out.Hits = make([]RankedHit, len(wire.Hits))
	for i, hit := range wire.Hits {
		j, selected := positions[hit.SourceId]
		if !selected || out.Outcomes[j].Status != "ok" || hit.ItemId == "" || hit.Title == nil {
			return invalid()
		}
		if req.Task != "" && out.AnswerStatus != "decision_unavailable" {
			score := hit.Probability
			if score == nil || *score < 0 || *score > 1 || req.Threshold != nil && *score < *req.Threshold {
				return invalid()
			}
		}
		out.Hits[i] = hit.RankedHit
		out.Hits[i].Title = *hit.Title
	}
	return nil
}

// The server can return ranked evidence when a model is unavailable, but
// only a complete answer request with evidence may carry generated text.
func validRankedAnswer(task string, out *RankedResponse, hits int) bool {
	if task != "answer" {
		return out.Answer == "" && out.AnswerStatus == ""
	}
	switch out.AnswerStatus {
	case "generated":
		return out.Answer != "" && !out.Partial && hits > 0
	case "decision_unavailable", "generation_unavailable":
		return out.Answer == ""
	case "insufficient_evidence":
		return out.Answer == "" && hits == 0
	default:
		return false
	}
}
