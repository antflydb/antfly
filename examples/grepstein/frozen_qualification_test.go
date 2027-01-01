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
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Test-only record transport. Never delegate to a real HTTP client or replay
// reviewer decisions. Keep the page projections identical to the real walk.
type frozenWindow struct {
	ID                  string
	Doc                 map[string]any
	Previous, Candidate string
	Pages               int
	Expected            []int
	Rejected            bool
}

func (x frozenWindow) respond(root *os.Root, r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		defer r.Body.Close()
	}
	if r.URL.Host != "replay.invalid" {
		return nil, errors.New("unexpected replay host")
	}
	load := func(name, suffix string) ([]byte, error) {
		dir, tag := x.Previous, "v1"
		switch name {
		case corpusUnits:
		case secondaryUnits:
			tag = "v2"
		case correctedUnits:
			dir, tag = x.Candidate, "v3_preserved"
		default:
			return nil, errors.New("unexpected replay producer")
		}
		f, err := root.Open(filepath.Join(dir, tag+suffix+".json"))
		if err != nil {
			return nil, err
		}
		defer f.Close()
		const bound = 32 << 20
		data, err := io.ReadAll(io.LimitReader(f, bound+1))
		if len(data) > bound {
			return nil, errors.New("oversized replay window")
		}
		return data, err
	}
	var body []byte
	var err error
	status := http.StatusOK
	path := r.URL.Path
	doc := "/tables/pdf/documents/" + x.ID
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/tables/ledger/documents/"):
		body, status = []byte("{}"), http.StatusNotFound
	case r.Method == http.MethodGet && path == doc:
		body, err = json.Marshal(x.Doc)
	case r.Method == http.MethodGet && strings.HasPrefix(path, doc+"/artifacts/"):
		body, err = load(strings.TrimPrefix(path, doc+"/artifacts/"), "-receipt")
	case r.Method == http.MethodPost && path == "/tables/pdf/query":
		var query struct {
			Hierarchy struct {
				Children struct {
					Artifact string
					Parent   struct{ ID string }
				}
			}
			Limit  int
			Fields []string
			Cursor []string `json:"search_after"`
		}
		if err := json.NewDecoder(r.Body).Decode(&query); err != nil {
			return nil, err
		}
		if query.Hierarchy.Children.Parent.ID != x.ID || query.Limit < 1 || query.Limit > 100 {
			return nil, errors.New("invalid replay selector")
		}
		data, errLoad := load(query.Hierarchy.Children.Artifact, "")
		if errLoad != nil {
			return nil, errLoad
		}
		var pages []struct {
			Text       *string
			Provenance map[string]json.RawMessage
		}
		if err := json.Unmarshal(data, &pages); err != nil {
			return nil, err
		}
		start := 0
		if query.Cursor != nil {
			if len(query.Cursor) != 2 {
				return nil, errors.New("invalid replay cursor")
			}
			start, err = strconv.Atoi(query.Cursor[0])
			if err != nil || start < 1 || start > len(pages) {
				return nil, errors.New("invalid replay position")
			}
		}
		hits := make([]any, 0, query.Limit)
		for j := start; j < min(start+query.Limit, len(pages)); j++ {
			proj := map[string]json.RawMessage{}
			src := map[string]any{"provenance": proj}
			for _, k := range query.Fields {
				if k == "text" {
					src["text"] = pages[j].Text
				} else if field, ok := strings.CutPrefix(k, "provenance."); ok {
					if val := pages[j].Provenance[field]; val != nil {
						proj[field] = val
					}
				} else {
					return nil, errors.New("unexpected replay field")
				}
			}
			id := strconv.Itoa(j + 1)
			hits = append(hits, map[string]any{"_source": src, "_id": id, "sort": []string{id, id}})
		}
		body, err = json.Marshal(map[string]any{"responses": []any{map[string]any{"remote_snapshot": "frozen", "status": 200, "hits": map[string]any{"hits": hits}}}})
	default:
		return nil, errors.New("unexpected replay operation")
	}
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: status, Header: http.Header{"X-Antfly-Version": {"42"}}, Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
}

// Compare the entire blocked-page set per window, including expected empty
// sets. Keep scanning after an unexpected pass, failure or missing fixture.
// Exercise the authenticated preview's read path against exactly the same
// publication. Never construct a decision. A retained sibling can be
// inspectable without being eligible for repair or verification.
func checkFrozenPreview(t *testing.T, client *http.Client, row int, x frozenWindow, issue literalIssue) {
	failed := issue.Reason == "failed_ocr"
	raw, err := json.Marshal(x.Doc)
	var doc reviewSource
	if err != nil || json.Unmarshal(raw, &doc) != nil ||
		issue.reviewPath(correctedUnits, corpusRecord{ID: x.ID, Document: x.Doc}) == "" {
		t.Errorf("invalid review locator at row %d page %d", row, issue.Page)
		return
	}
	var view reviewComparison
	b, text, err := inspectTranscript(t.Context(), client, "https://replay.invalid/tables/pdf", x.ID, correctedUnits, doc, issue.Page, reviewEvent{}, &view, transcriptInspection{readOnly: true})
	gen := strconv.FormatUint(issue.Generation, 10)
	if err != nil {
		t.Errorf("unavailable review at row %d page %d", row, issue.Page)
		return
	}
	if b == nil {
		if failed || view.Repair == nil || view.Repair.Binding != nil || view.Repair.Generation != gen || view.Repair.RejectedRefresh != x.Rejected ||
			(len(view.Repair.FailedPages) == 0 && !x.Rejected) {
			t.Errorf("invalid read-only preview at row %d page %d", row, issue.Page)
		}
		return
	}
	if b.Page != issue.Page || b.Generation != gen || b.Text != reviewHash([]byte(text)) ||
		!reviewDigest.MatchString(b.Comparison) || failed != (b.Reason == "failed_ocr") ||
		(failed && (view.Repair == nil || view.Repair.Binding != b || view.Repair.RejectedRefresh != x.Rejected)) ||
		(!failed && (x.Rejected || view.Repair != nil)) {
		t.Errorf("invalid review binding at row %d page %d", row, issue.Page)
	}
}

func TestFrozenPDFQualification(t *testing.T) {
	file := os.Getenv("GREPSTEIN_FROZEN_PDF")
	if file == "" {
		t.Skip("set GREPSTEIN_FROZEN_PDF to a private replay manifest")
	}
	t.Setenv("GREPSTEIN_REVIEW_TABLE", "ledger")
	t.Setenv("ANTFLY_API_KEY", "")
	t.Setenv("GREPSTEIN_OPERATOR_KEY", "")
	root, err := os.OpenRoot(filepath.Dir(file))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	in, err := root.Open(filepath.Base(file))
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	profile, err := processingProfile("pdf")
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(in)
	var manifest struct{ Records, Pages int }
	if _, err = readCorpusLine(reader, &manifest); err != nil || manifest.Records <= 0 || manifest.Pages < manifest.Records {
		t.Fatal("invalid replay totals")
	}
	// Bound the space per record even when IDs are very long. Equal
	// totals alone cannot detect one record substituted for another.
	seen := make(map[[sha256.Size]byte]struct{})
	var records, checked, held int
	for {
		var x frozenWindow
		if _, err = readCorpusLine(reader, &x); errors.Is(err, io.EOF) {
			break
		}
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			t.Fatal("cannot continue reading the replay manifest")
		}
		records++
		if err != nil || x.ID == "" || x.Expected == nil || x.Pages < 1 || x.Pages > 100 {
			t.Errorf("invalid replay row %d", records)
			continue
		}
		key := sha256.Sum256([]byte(x.ID))
		if _, duplicate := seen[key]; duplicate {
			t.Errorf("duplicate record at row %d", records)
			continue
		}
		seen[key] = struct{}{}
		client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) { return x.respond(root, r) })}
		var issues []literalIssue
		q, err := scanRecordWithHeads(t.Context(), client, "https://replay.invalid/tables/pdf", corpusRecord{ID: x.ID, Document: x.Doc}, profile, correctedUnits, nil, true, corpusUnits, &issues, &reviewHeads{keys: map[string]string{}})
		if err != nil || q.Pages != x.Pages || q.Compared != x.Pages || q.SecondaryCompared != x.Pages || q.VerifiedPages != 0 {
			t.Errorf("unverified replay row %d", records)
			continue
		}
		var pages []int
		rejected := false
		for _, i := range issues {
			if i.Page > 0 {
				pages = append(pages, i.Page)
			} else if i.Reason == "refresh_failed" {
				rejected = true
			} else {
				t.Errorf("unexpected record issue at row %d", records)
			}
		}
		slices.Sort(pages)
		pages = slices.Compact(pages)
		if rejected != x.Rejected || !slices.Equal(pages, x.Expected) {
			t.Errorf("row %d blocked pages %v, rejected %t, expected %v, %t", records, pages, rejected, x.Expected, x.Rejected)
		}
		// Open each distinct actionable page once, irrespective of how
		// many reasons it has. Failures require repair before verification.
		if len(pages) > 0 && !needsRegeneration(issues) {
			previews := make(map[int]literalIssue, len(pages))
			for _, issue := range issues {
				if issue.Page > 0 && previews[issue.Page].Reason != "failed_ocr" {
					previews[issue.Page] = issue
				}
			}
			for _, page := range pages {
				checkFrozenPreview(t, client, records, x, previews[page])
			}
		}
		checked += x.Pages
		held += len(pages)
	}
	if records != manifest.Records || checked != manifest.Pages {
		t.Error("incomplete frozen corpus")
	}
	t.Logf("%d records, %d pages checked, %d blocked pages", records, checked, held)
}
