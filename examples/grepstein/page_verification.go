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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// Verification attests to the published literal unit. It never inserts text,
// mutates machine quality or upgrades the coverage of a fragment projection.
type pageVerification struct {
	Artifact   string `json:"artifact"`
	Generation string `json:"generation"`
	Manifest   string `json:"manifest_sha256"`
	Text       string `json:"text_sha256"`
	First      int    `json:"page_start"`
	Page       int    `json:"original_page"`
	Reason     string `json:"reason"`
	Fragment   string `json:"fragment_event"`
}

type literalReview func(page int, text, reason string) error

func canVerifyLiteral(attempted bool, status, task, quality, text string) bool {
	switch status {
	case "completed", "completed_ocr", "completed_embedded_preferred":
	default:
		return false
	}
	return attempted && (task == "completed" || task == "partial") &&
		(quality == "needs_review" || quality == "accepted" || quality == "recovered") && strings.TrimSpace(text) != ""
}

// Keep verification and qualification scoped to explicitly approved
// generations, including the parallel restage of an existing v3 pilot.
func reviewPipeline(name string) bool {
	return name == "v2" || name == "v3" || name == "v3_preserved"
}

func verificationKey(scope, source, artifact string) string {
	return scope + "verified:" + artifact + ":" + source
}

func (e reviewEvent) verificationFor(artifact string) bool {
	return e.Verification != nil && e.Verification.Artifact == artifact &&
		(e.Action == "verify" || e.Action == "revoke") && len(e.Fragments) == 0 &&
		strings.TrimSpace(e.Reviewer) != "" && e.At != "" && e.Row != "" && e.Row != "0"
}

func (e reviewEvent) matches(candidate *pageVerification) bool {
	return e.Action == "verify" && e.Verification != nil && candidate != nil && *e.Verification == *candidate
}

func bindTranscript(snapshot ocrSnapshot, first, page int, fragment reviewEvent, text, reason string) (*pageVerification, error) {
	switch fragment.Action {
	case "publish":
		// A private annotation cannot supply words missing from the searchable
		// candidate. Require the reviewed lines in reading order.
		rest := text
		if _, ok := fragment.projection(first); !ok || len(fragment.Fragments) == 0 {
			return nil, errors.New("invalid fragment decision")
		}
		for _, f := range fragment.Fragments {
			_, tail, found := strings.Cut(rest, f.Text)
			if !found {
				return nil, errors.New("published correction missing from literal transcript")
			}
			rest = tail
		}
	case "withdraw", "queue":
	case "":
		if fragment.Event != "" {
			return nil, errors.New("invalid fragment decision")
		}
	default:
		return nil, errors.New("unexpected fragment decision")
	}
	return &pageVerification{
		Artifact: snapshot.Name, Generation: strconv.FormatUint(snapshot.Generation, 10),
		Manifest: reviewHash([]byte(snapshot.Raw)), Text: reviewHash([]byte(text)),
		First: first, Page: page, Reason: reason, Fragment: fragment.Event,
	}, nil
}

// Reuse the publication traversal so the reviewer sees exactly what will be
// checked at cutover, including the mapping from original page to PDF window.
func inspectTranscript(ctx context.Context, client *http.Client, tableURL, id, artifact string, doc reviewSource, page int, fragment reviewEvent) (*pageVerification, string, error) {
	first, valid := doc.window(page)
	if !valid || doc.Metadata.First != first || doc.Metadata.Last-first >= 100 {
		return nil, "", errors.New("invalid candidate window")
	}
	manifestCtx := ctx
	if key := os.Getenv("GREPSTEIN_OPERATOR_KEY"); key != "" {
		manifestCtx = context.WithValue(ctx, reviewCredential{}, key)
	}
	endpoint := tableURL + "/documents/" + url.PathEscape(id) + "/artifacts/" + artifact + "?detail=raw"
	raw, err := corpusRequestWithContext(manifestCtx, client, "GET", endpoint, nil)
	if err != nil {
		return nil, "", err
	}
	record := corpusRecord{ID: id, unitsArtifact: artifact, Document: map[string]any{"url": doc.URL, "version": doc.Version, "metadata": map[string]any{"page_start": float64(first), "page_end": float64(doc.Metadata.Last)}}}
	var failures []int
	if err := validatePDFCoverage(raw, record, true, &failures); err != nil {
		return nil, "", err
	}
	var snapshot ocrSnapshot
	if err = json.Unmarshal(raw, &snapshot); err != nil {
		return nil, "", err
	}
	m, err := snapshot.inventory()
	if err != nil || snapshot.Name != artifact {
		return nil, "", errors.New("unexpected candidate")
	}
	var binding *pageVerification
	var literal string
	_, err = walkLiteralPages(ctx, client, tableURL, id, doc.URL, snapshot.Count, corpusProfile{Evidence: pdfPageEvidence}, artifact, nil, *m.Attempted, true, failures, nil, func(n int, text, reason string) error {
		if n != page-first+1 {
			return nil
		}
		literal = text
		var e error
		binding, e = bindTranscript(snapshot, first, page, fragment, text, reason)
		return e
	}, nil)
	if err != nil {
		return nil, "", err
	}
	if binding == nil {
		return nil, "", errors.New("no verifiable literal flag on this page")
	}
	latest, err := corpusRequestWithContext(manifestCtx, client, "GET", endpoint, nil)
	if err != nil {
		return nil, "", err
	}
	var after ocrSnapshot
	if json.Unmarshal(latest, &after) != nil || after.Raw != snapshot.Raw || after.ID != id || after.URL != doc.URL || after.Name != artifact {
		return nil, "", errors.New("candidate changed during review")
	}
	if _, err := after.inventory(); err != nil {
		return nil, "", err
	}
	return binding, literal, nil
}

// Only flagged pages consult the private journal. Hold keys and versions for
// one window, never transcripts or the corpus-wide decision history.
type verificationChecks struct {
	snapshot ocrSnapshot
	versions map[string]string
	pages    int
}

func (c *verificationChecks) check(ctx context.Context, client *http.Client, tableURL, id, version string, raw []byte, first, last, n int, text, reason string) error {
	endpoint, encoded, ok := strings.Cut(tableURL, "/tables/")
	table, err := url.PathUnescape(encoded)
	journal := os.Getenv("GREPSTEIN_REVIEW_TABLE")
	if !ok || err != nil || !reviewTableName.MatchString(table) || !reviewTableName.MatchString(journal) || table == journal {
		return errors.New("whole-page verification requires a private review journal")
	}
	ledger := endpoint + "/tables/" + journal
	scope := "ocr:" + reviewHash([]byte(table)) + ":"
	page := first + n - 1
	lookup := func(base, key string, value any) (string, error) {
		v, err := lookupReview(ctx, client, tableURL, base, key, value)
		if err == nil {
			c.versions[base+"/documents/"+url.PathEscape(key)] = v
		}
		return v, err
	}
	if c.versions == nil {
		c.versions = make(map[string]string)
		var doc reviewSource
		if _, err := lookup(tableURL, id, &doc); err != nil {
			return err
		}
		start, valid := doc.window(page)
		if json.Unmarshal(raw, &c.snapshot) != nil || !valid || doc.Version != version || doc.URL != c.snapshot.URL || start != first || doc.Metadata.First != first || doc.Metadata.Last != last || last-first >= 100 || c.snapshot.ID != id {
			return errors.New("unverified source window")
		}
	}
	source, _ := json.Marshal([]any{table, id, version, page})
	key := reviewHash(source)
	valid := func(e reviewEvent) bool {
		return e.ID == id && e.Version == version && e.Page == page && e.Event == e.identity(table)
	}
	var fragment, head, event reviewEvent
	fv, err := lookup(ledger, scope+"head:"+key, &fragment)
	if err != nil {
		return err
	}
	if fv != "0" && (!valid(fragment) || fragment.Verification != nil) {
		return errors.New("unverified fragment decision")
	}
	binding, err := bindTranscript(c.snapshot, first, page, fragment, text, reason)
	if err != nil {
		return err
	}
	v, err := lookup(ledger, verificationKey(scope, key, c.snapshot.Name), &head)
	if err != nil {
		return err
	}
	if v == "0" || !valid(head) || !head.verificationFor(c.snapshot.Name) || !head.matches(binding) {
		return errors.New("missing, stale or revoked whole-page verification")
	}
	v, err = lookupReview(ctx, client, tableURL, ledger, scope+"event:"+head.Event, &event)
	if err != nil {
		return err
	}
	if v == "0" || !valid(event) || event.Event != head.Event || event.At != head.At {
		return errors.New("unverified journal event")
	}
	c.pages++
	return nil
}

func (c *verificationChecks) recheck(ctx context.Context, client *http.Client) error {
	for endpoint, version := range c.versions {
		var h http.Header
		_, err := corpusRequestHeaders(ctx, client, "GET", endpoint+"?fields=version", nil, nil, &h)
		var upstream *corpusHTTPError
		if errors.As(err, &upstream) && upstream.StatusCode == 404 && version == "0" {
			continue
		}
		if err != nil || version == "0" || h.Get("X-Antfly-Version") != version {
			return fmt.Errorf("%s: review state changed during qualification", c.snapshot.ID)
		}
	}
	return nil
}
