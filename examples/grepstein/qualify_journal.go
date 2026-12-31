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

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
)

// The review journal is sparse. Scan just current head keys and event IDs,
// never event histories or transcripts. Retain a bounded membership set to
// skip negative point reads. If it fills, fall back to per-page lookups.
// Repeat the scan after the publication walk, including both empty ranges.
type reviewHeads struct {
	trustedAI map[string]bool
	keys      map[string]string
	digest    string
}

// This range is deliberately separate from fragment and human decision
// heads. Older readers can still verify the original correction receipt.
func aiVerificationKey(scope, key string) string { return scope + "ai:" + key }

func trustedAIReviewers() (map[string]bool, error) {
	raw := os.Getenv("GREPSTEIN_TRUSTED_AI_REVIEWERS")
	if raw == "" {
		return nil, nil
	}
	var names []string
	invalid := errors.New("invalid GREPSTEIN_TRUSTED_AI_REVIEWERS, expected distinct reviewer names")
	if json.Unmarshal([]byte(raw), &names) != nil || names == nil {
		return nil, invalid
	}
	trusted := make(map[string]bool, len(names))
	for _, name := range names {
		if !validReviewerName(name) || trusted[name] {
			return nil, invalid
		}
		trusted[name] = true
	}
	return trusted, nil
}

func reviewLocation(tableURL string) (table, ledger, scope string, err error) {
	endpoint, encoded, ok := strings.Cut(tableURL, "/tables/")
	table, err = url.PathUnescape(encoded)
	journal := os.Getenv("GREPSTEIN_REVIEW_TABLE")
	if !ok || err != nil || !reviewTableName.MatchString(table) || !reviewTableName.MatchString(journal) || table == journal {
		return "", "", "", errors.New("whole-page verification requires a private review journal")
	}
	return table, endpoint + "/tables/" + journal, "ocr:" + reviewHash([]byte(table)) + ":", nil
}

func scanReviewHeads(ctx context.Context, client *http.Client, tableURL string, retain bool) (*reviewHeads, error) {
	_, ledger, scope, err := reviewLocation(tableURL)
	if err != nil {
		return nil, err
	}
	trusted, err := trustedAIReviewers()
	if err != nil {
		return nil, err
	}
	heads := &reviewHeads{trustedAI: trusted}
	if retain {
		heads.keys = make(map[string]string)
	}
	digest := sha256.New()
	const limit = 256
	prefixes := []string{scope + "head:", verificationKey(scope, "", correctedUnits)}
	if len(trusted) > 0 {
		prefixes = append(prefixes, aiVerificationKey(scope, ""))
	}
	for _, prefix := range prefixes {
		from := prefix
		for {
			body := map[string]any{"from": from, "to": strings.TrimSuffix(prefix, ":") + ";", "exclusive_to": true, "fields": []string{"event"}, "limit": limit}
			raw, err := qualificationRead(ctx, func() ([]byte, error) {
				return corpusRawRequestContext(ctx, client, http.MethodPost, ledger+"/documents", body, nil)
			})
			if err != nil {
				return nil, fmt.Errorf("scan private review journal: %w", err)
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			rows := 0
			for {
				var item struct {
					Key   string `json:"_id"`
					Event string `json:"event"`
				}
				err := dec.Decode(&item)
				if err == io.EOF {
					break
				}
				suffix, ok := strings.CutPrefix(item.Key, prefix)
				if err != nil || rows >= limit || item.Key <= from || !ok || !reviewDigest.MatchString(suffix) || !reviewDigest.MatchString(item.Event) {
					return nil, errors.New("invalid private review journal scan")
				}
				rows++
				from = item.Key
				fmt.Fprintln(digest, item.Key, item.Event)
				if len(heads.keys) >= 65536 {
					heads.keys = nil
				}
				if heads.keys != nil {
					heads.keys[item.Key] = item.Event
				}
			}
			// Even a short response can be a server-side page boundary.
			if rows == 0 {
				break
			}
		}
	}
	heads.digest = fmt.Sprintf("%x", digest.Sum(nil))
	return heads, nil
}

func (h *reviewHeads) absent(key string) bool {
	if h == nil || h.keys == nil {
		return false
	}
	_, exists := h.keys[key]
	return !exists
}

func (h *reviewHeads) recheck(ctx context.Context, client *http.Client, tableURL string) error {
	if h == nil {
		return nil
	}
	current, err := scanReviewHeads(ctx, client, tableURL, false)
	if err != nil {
		return err
	}
	if current.digest != h.digest || !reflect.DeepEqual(current.trustedAI, h.trustedAI) {
		return errors.New("review decisions changed during qualification")
	}
	return nil
}

// Compare the public projection with the authenticated fragment decision,
// including its source version, coordinates, reviewer and page number.
func (c *verificationChecks) checkFragment(page, first int, fragment reviewEvent) error {
	if !c.checkDecisions {
		return nil
	}
	actual, projected := c.fragments["p"+strconv.Itoa(page)]
	if fragment.Action != "publish" {
		if projected {
			return errors.New("unbound published review fragment")
		}
		return nil
	}
	expected, ok := fragment.projection(first)
	if !ok || !projected || !sameProjection(expected, actual) {
		return errors.New("missing or stale published review fragment")
	}
	return nil
}

func sameProjection(expected, actual any) bool {
	// Normalize generated spans and coordinates to the same JSON field types.
	encoded, err := json.Marshal(expected)
	var want any
	return err == nil && json.Unmarshal(encoded, &want) == nil && reflect.DeepEqual(actual, want)
}

func reviewProjections(doc map[string]any, version string, first, last int) (map[string]any, error) {
	raw, ok := doc["ocr_reviews"]
	if !ok || raw == nil {
		return nil, nil
	}
	byVersion, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("invalid review projections")
	}
	raw, ok = byVersion["v"+reviewHash([]byte(version))]
	if !ok || raw == nil {
		return nil, nil
	}
	pages, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("invalid source review window")
	}
	for member := range pages {
		n, err := strconv.Atoi(strings.TrimPrefix(member, "p"))
		if err != nil || n < first || n > last || member != "p"+strconv.Itoa(n) {
			return nil, errors.New("invalid source review page")
		}
	}
	return pages, nil
}
