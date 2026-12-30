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
	"encoding/json"
	"slices"
	"testing"
)

func TestCompareOCR(t *testing.T) {
	snapshot := func(gen uint64, pages ...int) ocrSnapshot {
		failed, attempted := len(pages), 25
		m := ocrInventory{ID: "doc", Generation: gen, Fingerprint: "source", Count: 25, Route: "pdf", Failed: &failed, Attempted: &attempted, Incomplete: &failed, Pages: pages}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return ocrSnapshot{ID: "doc", Name: corpusUnits, URL: "url", Fingerprint: "source", Generation: gen, Count: 25, Merge: "converged", Refresh: &extractionRefresh{Status: "published", Requested: gen}, Raw: string(b)}
	}
	before := snapshot(2, 10, 12, 15, 16, 18)
	before.Refresh = nil
	after := snapshot(3, 5, 12)
	diff, err := compareOCR(before, after)
	if err != nil || !slices.Equal(diff.NewlyFailed, []int{5}) || !slices.Equal(diff.StillFailed, []int{12}) || !slices.Equal(diff.NoLongerFailed, []int{10, 15, 16, 18}) {
		t.Fatalf("%+v %v", diff, err)
	}
	for _, bad := range []ocrSnapshot{snapshot(2), snapshot(3, 0), snapshot(3, 26), snapshot(3, 2, 2)} {
		if _, err := compareOCR(before, bad); err == nil {
			t.Fatalf("accepted invalid retry %+v", bad)
		}
	}
	for _, change := range []func(*ocrSnapshot){
		func(s *ocrSnapshot) { s.Refresh = nil }, func(s *ocrSnapshot) { s.Refresh.Status = "pending" }, func(s *ocrSnapshot) { s.URL = "other" }, func(s *ocrSnapshot) { s.Raw = "{}" },
	} {
		invalid := snapshot(3)
		change(&invalid)
		if _, err := compareOCR(before, invalid); err == nil {
			t.Fatalf("accepted invalid evidence %+v", invalid)
		}
	}
	candidate := snapshot(1)
	candidate.Name = "document_units_v2"
	if _, err := compareOCR(before, candidate); err == nil {
		t.Fatal("accepted unverified content across producers")
	}
	prior := before
	for _, item := range []*ocrSnapshot{&prior, &candidate} {
		var inventory ocrInventory
		if err := json.Unmarshal([]byte(item.Raw), &inventory); err != nil {
			t.Fatal(err)
		}
		inventory.Name = item.Name
		inventory.URL = item.URL
		inventory.PDFDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		data, _ := json.Marshal(inventory)
		item.Raw = string(data)
	}
	if _, err := compareOCR(prior, candidate); err != nil {
		t.Fatal(err)
	}
	forged := candidate
	forged.Name = "document_units_v3"
	if _, err := compareOCR(prior, forged); err == nil {
		t.Fatal("accepted mismatched artifact identity")
	}
	changed := snapshot(3)
	var inventory ocrInventory
	if err := json.Unmarshal([]byte(changed.Raw), &inventory); err != nil {
		t.Fatal(err)
	}
	changed.Fingerprint = "changed"
	inventory.Fingerprint = changed.Fingerprint
	setRaw := func() {
		data, err := json.Marshal(inventory)
		if err != nil {
			t.Fatal(err)
		}
		changed.Raw = string(data)
	}
	setRaw()
	if result, err := compareOCR(before, changed); err != nil || !result.FingerprintChanged {
		t.Fatalf("fingerprint change missed: %+v %v", result, err)
	}
	*inventory.Attempted = 0
	setRaw()
	if result, err := compareOCR(before, changed); err != nil || result.AttemptedBefore != 25 || result.AttemptedAfter != 0 || len(result.NoLongerFailed) != 5 {
		t.Fatalf("changed OCR coverage missing: %+v %v", result, err)
	}
	inventory.Truncated = true
	setRaw()
	if _, err := compareOCR(before, changed); err == nil {
		t.Fatal("accepted truncated page evidence")
	}
	bound := snapshot(2, 5)
	inventory = ocrInventory{}
	if err := json.Unmarshal([]byte(bound.Raw), &inventory); err != nil {
		t.Fatal(err)
	}
	inventory.PDFDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	setRaw()
	bound.Raw = changed.Raw
	if _, err := compareOCR(bound, snapshot(3)); err == nil {
		t.Fatal("accepted missing PDF digest")
	}
	clean := snapshot(3)
	if diff, err := compareOCR(before, clean); err != nil || diff.Incomplete != 0 || len(diff.NoLongerFailed) != 5 {
		t.Fatalf("%+v %v", diff, err)
	}
}

func TestLegacyOCRBaseline(t *testing.T) {
	const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const locator = "gs://bucket/objects/sha256/" + digest + ".pdf?generation=23"
	snapshot := func(name, url, hash string, legacy bool) ocrSnapshot {
		n := 1
		zero := 0
		m := ocrInventory{Name: name, URL: url, ID: "doc", Generation: 1, Fingerprint: "fp", Count: 1, Route: "pdf", Failed: &zero, Attempted: &n, Incomplete: &zero, PDFDigest: hash}
		refresh := &extractionRefresh{Status: "published", Requested: 1}
		if legacy {
			refresh.Status = "unverified"
			m.Incomplete = nil
		}
		b, _ := json.Marshal(m)
		return ocrSnapshot{ID: "doc", Name: name, URL: url, Generation: 1, Fingerprint: "fp", Count: 1, Merge: "converged", Refresh: refresh, Raw: string(b)}
	}
	old := snapshot(corpusUnits, locator, "", true)
	next := snapshot("document_units_v2", locator, digest, false)
	diff, err := compareOCR(old, next)
	if err != nil || !diff.BaselineUnverified || !diff.BaselineCoverageUnknown || !diff.BaselineDigestFromLocator {
		t.Fatalf("%+v %v", diff, err)
	}
	if _, err := old.inventory(); err == nil {
		t.Fatal("qualified legacy baseline")
	}
	for _, invalid := range []ocrSnapshot{
		snapshot(next.Name, locator, "b"+digest[1:], false),
		snapshot(next.Name, locator, "", false),
		snapshot(next.Name, locator+"1", digest, false),
		snapshot(next.Name, locator, digest, true),
	} {
		if _, err := compareOCR(old, invalid); err == nil {
			t.Fatal("accepted invalid candidate")
		}
	}
	for _, url := range []string{"gs://bucket/objects/sha256/" + digest + ".pdf", locator + "&generation=24"} {
		if _, err := compareOCR(snapshot(old.Name, url, "", true), snapshot(next.Name, url, digest, false)); err == nil {
			t.Fatal("accepted unpinned baseline")
		}
	}
}

func TestPageQualityInventory(t *testing.T) {
	var legacy *pageQualitySummary
	if q, err := legacy.counts(3); err != nil || q.Unknown != 3 {
		t.Fatal(q, err)
	}
	evidence := pageQualitySummary{Version: 1, Accepted: 1, NeedsReview: 1}
	if q, err := evidence.counts(3); err != nil || q.Unknown != 1 || q.NeedsReview != 1 {
		t.Fatal(q, err)
	}
	if _, err := evidence.counts(1); err == nil {
		t.Fatal("overlapping inventory accepted")
	}
}
