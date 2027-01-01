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
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/antflydb/antfly/go/pkg/sdk/evidence"
)

// Decisions and the page projection share a transaction. The journal lives in
// a regular Antfly table outside the replaceable document and artifact rows.
type reviewFragment struct {
	Text string    `json:"text"`
	Box  []float64 `json:"bbox"`
}

// encoding/json accepts null into a float64 as zero. A missing coordinate
// must never become a valid top or left edge.
func (fragment *reviewFragment) UnmarshalJSON(raw []byte) error {
	var value struct {
		Text string     `json:"text"`
		Box  []*float64 `json:"bbox"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	if len(value.Box) != 4 {
		return errors.New("expected four coordinates")
	}
	fragment.Text = value.Text
	fragment.Box = make([]float64, 4)
	for i, v := range value.Box {
		if v == nil {
			return errors.New("missing coordinate")
		}
		fragment.Box[i] = *v
	}
	return nil
}

type reviewCommand struct {
	PreviousAI           string            `json:"previous_ai,omitempty"`
	AdvisorPage          string            `json:"advisor_page_sha256,omitempty"`
	Disposition          string            `json:"disposition,omitempty"`
	AcknowledgeDisplaced bool              `json:"acknowledge_displaced,omitempty"`
	Transcript           string            `json:"transcript,omitempty"`
	Acknowledge          bool              `json:"acknowledge_difference,omitempty"`
	Verification         *pageVerification `json:"verification,omitempty"`
	Action               string            `json:"action"`
	Advisor              string            `json:"advisor,omitempty"`
	Version              string            `json:"version"`
	Row                  string            `json:"row_version"`
	Previous             string            `json:"previous"`
	Fragments            []reviewFragment  `json:"fragments"`
}
type reviewEvent struct {
	reviewCommand
	ID       string `json:"id"`
	Page     int    `json:"page"`
	Reviewer string `json:"reviewer"`
	Event    string `json:"event"`
	At       string `json:"at"`
}

func (event reviewEvent) identity(table string) string {
	event.Event, event.At = "", ""
	canonical, _ := json.Marshal([]any{table, event})
	return reviewHash(canonical)
}

func reviewHash(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

var reviewTableName = explorerTableName
var reviewVersion = regexp.MustCompile("^[0-9a-f]{64}:[1-9][0-9]*$")
var reviewDigest = regexp.MustCompile("^[0-9a-f]{64}$")

// An AI credential has a separate, much narrower set of journal actions.
// Never let the request body select the principal or its authority.
func reviewPrincipal(auth string) (name string, machine bool) {
	if !strings.HasPrefix(auth, "Bearer ") || len(auth) < 39 {
		return "", false
	}
	sum := sha256.Sum256([]byte(auth[7:]))
	seen := map[string]bool{}
	for _, variable := range []string{"GREPSTEIN_REVIEWERS", "GREPSTEIN_AI_REVIEWERS"} {
		raw := os.Getenv(variable)
		if raw == "" {
			continue
		}
		var reviewers map[string]string
		if json.Unmarshal([]byte(raw), &reviewers) != nil || reviewers == nil {
			return "", false
		}
		for label, digest := range reviewers {
			d, err := hex.DecodeString(digest)
			if err != nil || len(d) != 32 || !validReviewerName(label) || seen[label] {
				return "", false
			}
			seen[label] = true
			if subtle.ConstantTimeCompare(d, sum[:]) == 1 {
				if name != "" {
					return "", false
				}
				name, machine = label, variable == "GREPSTEIN_AI_REVIEWERS"
			}
		}
	}
	return name, machine
}

func validReviewerName(s string) bool {
	return s != "" && s == strings.TrimSpace(s) && len(s) <= 256 && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (event reviewEvent) projection(first int) (map[string]any, bool) {
	if len(event.Fragments) > 256 {
		return nil, false
	}
	var lines []string
	var regions []any
	end := 0
	for _, f := range event.Fragments {
		b := f.Box
		if strings.TrimSpace(f.Text) == "" || strings.IndexFunc(f.Text, unicode.IsControl) >= 0 || len(b) != 4 || b[0] < 0 || b[1] < 0 || b[2] > 1 || b[3] > 1 || b[0] >= b[2] || b[1] >= b[3] {
			return nil, false
		}
		if end != 0 {
			end++
		}
		start := end
		end += len(f.Text)
		if end > 65536 {
			return nil, false
		}
		lines = append(lines, f.Text)
		regions = append(regions, map[string]any{"span": []int{start, end}, "bbox": b})
	}
	return map[string]any{"text": strings.Join(lines, "\n"), "location": map[string]any{"page_number": event.Page - first + 1, "original_page": event.Page, "coverage": "partial", "reviewer": event.Reviewer, "source_version": event.Version, "coordinate_space": "normalized_display_top_left", "regions": regions, "decision": event.Event}}, true
}

type reviewCredential struct{}

func reviewHandler(tableURL string, client *http.Client) http.HandlerFunc {
	endpoint, encoded, ok := strings.Cut(tableURL, "/tables/")
	table, _ := url.PathUnescape(encoded)
	journal := os.Getenv("GREPSTEIN_REVIEW_TABLE")
	if !ok || (os.Getenv("GREPSTEIN_REVIEWERS") == "" && os.Getenv("GREPSTEIN_AI_REVIEWERS") == "" && os.Getenv("GREPSTEIN_IAP_AUDIENCE") == "") || !reviewTableName.MatchString(journal) || journal == table || table == "" {
		return nil
	}
	// Neither the reviewer key nor correction bodies may follow redirects.
	if client == nil {
		client = http.DefaultClient
	}
	reviewerClient := *client
	reviewerClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client = &reviewerClient
	ledger := endpoint + "/tables/" + journal
	scope := "ocr:" + reviewHash([]byte(table)) + ":"
	queue := scope + "queue:"
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" && r.Method != "POST" {
			w.WriteHeader(405)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		auth := r.Header.Get("Authorization")
		if token := r.Header.Get("X-Grepstein-Reviewer"); token != "" {
			auth = "Bearer " + token
		}
		reviewer, machine := iapActor(r.Context()), false
		if reviewer == "" && os.Getenv("GREPSTEIN_IAP_AUDIENCE") == "" {
			reviewer, machine = reviewPrincipal(auth)
		}
		if reviewer == "" {
			http.Error(w, "Review access required", 401)
			return
		}
		readCtx := r.Context()
		if writer := os.Getenv("GREPSTEIN_REVIEW_API_KEY"); writer != "" {
			r = r.WithContext(context.WithValue(r.Context(), reviewCredential{}, writer))
		}
		w.Header().Set("Content-Type", "application/json")
		fail := func() { http.Error(w, "Cannot verify review state. Reload before retrying.", 502) }
		conflict := func() { http.Error(w, "Source or decision changed. Refresh the page.", 409) }
		q := r.URL.Query()
		if r.Method == "GET" && q.Get("queue") == "1" {
			cursor := q.Get("cursor")
			if cursor != "" && !reviewDigest.MatchString(cursor) {
				http.Error(w, "Invalid cursor", 400)
				return
			}
			raw, err := corpusRawRequestContext(r.Context(), client, "POST", ledger+"/documents", map[string]any{"from": queue + cursor, "to": strings.TrimSuffix(queue, ":") + ";", "exclusive_to": true, "fields": []string{"id", "page", "version"}, "limit": 50}, nil)
			if err != nil {
				fail()
				return
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			items := []json.RawMessage{}
			next := ""
			for {
				var row json.RawMessage
				if err := dec.Decode(&row); err == io.EOF {
					break
				} else if err != nil {
					fail()
					return
				}
				var item struct {
					Key string `json:"_id"`
				}
				if json.Unmarshal(row, &item) != nil || !strings.HasPrefix(item.Key, queue) || !reviewDigest.MatchString(strings.TrimPrefix(item.Key, queue)) {
					fail()
					return
				}
				next = strings.TrimPrefix(item.Key, queue)
				items = append(items, row)
			}
			if len(items) < 50 {
				next = ""
			}
			json.NewEncoder(w).Encode(map[string]any{"items": items, "cursor": next})
			return
		}
		id := q.Get("id")
		page, err := strconv.Atoi(q.Get("page"))
		if err != nil || page < 1 || len(id) > 1024 || id == "" || id == "." || id == ".." || !utf8.ValidString(id) {
			http.Error(w, "Invalid page", 400)
			return
		}
		lookup := func(base, key string, value any) (string, error) {
			return lookupReview(r.Context(), client, tableURL, base, key, value)
		}
		var doc reviewSource
		version, err := lookup(tableURL, id, &doc)
		if err != nil {
			fail()
			return
		}
		first, validPage := doc.window(page)
		if !validPage {
			conflict()
			return
		}
		binding, _ := json.Marshal([]any{table, id, doc.Version, page})
		key := reviewHash(binding)
		headKey := scope + "head:" + key
		var head reviewEvent
		headVersion, err := lookup(ledger, headKey, &head)
		valid := func(e reviewEvent) bool {
			return e.ID == id && e.Page == page && e.Version == doc.Version && e.Event == e.identity(table)
		}
		if err != nil || headVersion != "0" && (!valid(head) || head.Verification != nil) {
			fail()
			return
		}
		artifact := ""
		if q.Has("pipeline") {
			pipeline := q.Get("pipeline")
			if !reviewPipeline(pipeline) {
				http.Error(w, "Invalid review pipeline", 400)
				return
			}
			artifact = "document_units_" + pipeline
		}
		// A historical decision remains inspectable if the candidate was
		// replaced or repaired. Never pair it with the current transcript.
		if event := q.Get("event"); r.Method == "GET" && event != "" {
			if !reviewDigest.MatchString(event) {
				http.Error(w, "Invalid event", 400)
				return
			}
			var historical reviewEvent
			v, err := lookup(ledger, scope+"event:"+event, &historical)
			if err != nil || v == "0" || !valid(historical) || historical.Event != event ||
				(artifact == "") != (historical.Verification == nil) ||
				artifact != "" && !historical.verificationFor(artifact) && !(artifact == correctedUnits && historical.aiDecision()) {
				http.NotFound(w, r)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"version": doc.Version, "row_version": version, "decision": historical})
			return
		}
		var ai reviewEvent
		var aiKey, aiVersion string
		var comparison reviewComparison
		fragments := head
		var candidate *pageVerification
		var transcript, fragmentKey, fragmentVersion string
		if artifact != "" {
			fragmentKey, fragmentVersion = headKey, headVersion
			headKey = verificationKey(scope, key, artifact)
			head = reviewEvent{}
			headVersion, err = lookup(ledger, headKey, &head)
			if err != nil || headVersion != "0" && (!valid(head) || !head.verificationFor(artifact)) {
				fail()
				return
			}
			candidate, transcript, err = inspectTranscript(readCtx, client, tableURL, id, artifact, doc, page, fragments, &comparison, transcriptInspection{
				readOnly: r.Method == http.MethodGet, priorDecision: headVersion != "0",
			})
			if err != nil {
				var upstream *corpusHTTPError
				if errors.As(err, &upstream) && upstream.StatusCode != http.StatusNotFound {
					fail()
				} else {
					conflict()
				}
				return
			}
			if candidate == nil {
				if r.Method != http.MethodGet || comparison.Repair == nil {
					conflict()
					return
				}
				json.NewEncoder(w).Encode(map[string]any{"version": doc.Version, "repair_required": comparison.Repair, "comparison": comparison})
				return
			}
		}
		pending, displaced := head.correctionState(candidate)
		if artifact == correctedUnits && comparison.Repair == nil {
			aiKey = aiVerificationKey(scope, key)
			aiVersion, err = lookup(ledger, aiKey, &ai)
			if err != nil || aiVersion != "0" && (!valid(ai) || !ai.aiDecision()) {
				fail()
				return
			}
		}
		// A matching head alone cannot attest to a missing journal event.
		// Read each referenced decision once and guard it in the same commit.
		evidenceVersions := make(map[string]string, 2)
		if candidate != nil {
			for _, digest := range []string{head.Event, candidate.Correction, ai.Event} {
				if digest == "" {
					continue
				}
				eventKey := scope + "event:" + digest
				if _, seen := evidenceVersions[eventKey]; seen {
					continue
				}
				var decision reviewEvent
				v, err := lookup(ledger, eventKey, &decision)
				if err != nil {
					fail()
					return
				}
				if v == "0" || !valid(decision) || decision.Event != digest ||
					(digest == head.Event && decision.At != head.At) || (digest == ai.Event && decision.At != ai.At) ||
					(digest == candidate.Correction && !decision.explains(comparison.correction, candidate, transcript)) {
					conflict()
					return
				}
				evidenceVersions[eventKey] = v
			}
		}
		if r.Method == "GET" {
			response := map[string]any{"version": doc.Version, "row_version": version, "decision": head}
			if candidate != nil {
				if comparison.Repair != nil {
					response["repair_required"] = comparison.Repair
				} else {
					response["verification"], response["text"] = candidate, transcript
				}
				if advisor, ok := configuredAdvisor(); ok && artifact == correctedUnits && !pending && !head.matches(candidate) {
					response["advisor_model"] = advisor.model
					if digest, err := (advisorPage{binding: candidate}).read(nil); err == nil {
						response["advisor_page_sha256"] = digest
					}
				}
				response["verified"] = head.matches(candidate) && !pending && !comparison.MissingFragment
				if artifact == correctedUnits {
					if ai.Event != "" {
						response["ai_decision"] = ai
						response["ai_verified"] = ai.aiMatches(candidate, head) && !pending && !comparison.MissingFragment
					}
					response["comparison"] = comparison
					response["differences"] = map[string]evidence.LiteralDifferences{
						"v1": evidence.CompareLiteral(comparison.Primary, transcript),
						"v2": evidence.CompareLiteral(comparison.Secondary, transcript),
					}
					response["publication_pending"] = pending
					response["correction_displaced"] = displaced
				}
			}
			json.NewEncoder(w).Encode(response)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
		var cmd reviewCommand
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err != nil || !utf8.Valid(body) || decoder.Decode(&cmd) != nil || decoder.Decode(new(any)) != io.EOF {
			http.Error(w, "Invalid review or source version", 400)
			return
		}
		aiAction := cmd.Action == "verify_ai" || cmd.Action == "revoke_ai"
		if machine && !aiAction || cmd.Action == "verify_ai" && !machine {
			http.Error(w, "Reviewer cannot perform this action", http.StatusForbidden)
			return
		}
		if !aiAction && cmd.PreviousAI != "" {
			http.Error(w, "Unexpected AI predecessor", 400)
			return
		}
		if cmd.Action != "correct" && cmd.Disposition != "" || cmd.Action != "advise" && (cmd.Advisor != "" || cmd.AdvisorPage != "") {
			http.Error(w, "Invalid review or source version", 400)
			return
		}
		if cmd.Action == "advise" {
			advisor, ok := configuredAdvisor()
			if !ok || cmd.Advisor != advisor.model || artifact != correctedUnits || candidate == nil || cmd.Transcript != "" || len(cmd.Fragments) != 0 || cmd.Acknowledge || cmd.AcknowledgeDisplaced {
				http.Error(w, "Review comparison unavailable", 400)
				return
			}
			if pending || head.matches(candidate) || cmd.Version != doc.Version || cmd.Row != version || cmd.Previous != head.Event || !reflect.DeepEqual(cmd.Verification, candidate) {
				conflict()
				return
			}
			note, err := advisor.checklist(readCtx, client, transcript, comparison, advisorPage{binding: candidate, digest: cmd.AdvisorPage})
			if err != nil {
				http.Error(w, "Review comparison unavailable", 502)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"model": advisor.model, "advisor_page_sha256": cmd.AdvisorPage, "advice": note, "verification": candidate})
			return
		}
		// A verification changes the journal only. A transcript rewrite
		// would replace the manifest while other pages still need repair.
		if len(comparison.InheritedFailures) > 0 && cmd.Action == "correct" {
			conflict()
			return
		}
		if comparison.Repair != nil && (cmd.Action != "correct" || !reflect.DeepEqual(cmd.Verification, candidate)) {
			conflict()
			return
		}
		if (candidate != nil) != (aiAction || cmd.Action == "verify" || cmd.Action == "revoke" || cmd.Action == "correct") ||
			candidate != nil && len(cmd.Fragments) != 0 || (cmd.Action == "correct") != (cmd.Transcript != "") ||
			cmd.Acknowledge != ((cmd.Action == "verify" || cmd.Action == "verify_ai") && candidate != nil && candidate.Change != "") {
			http.Error(w, "Invalid verification command", 400)
			return
		}
		if pending || (comparison.MissingFragment && cmd.Action != "correct") || cmd.Version != doc.Version || !reflect.DeepEqual(cmd.Verification, candidate) {
			conflict()
			return
		}
		event := reviewEvent{reviewCommand: cmd, ID: id, Page: page, Reviewer: reviewer}
		event.Event = event.identity(table)
		event.At = time.Now().UTC().Format(time.RFC3339Nano)
		if aiAction {
			if artifact != correctedUnits || aiKey == "" || displaced || !aiEligible(head, candidate) || cmd.Row != version || cmd.Previous != head.Event || cmd.AcknowledgeDisplaced {
				conflict()
				return
			}
			if event.Event == ai.Event {
				json.NewEncoder(w).Encode(ai)
				return
			}
			// A revocation is final for this binding. Only human review
			// or a newly published candidate can supersede it.
			revoked := ai.Action == "revoke_ai" && *ai.Verification == *candidate
			if revoked || cmd.PreviousAI != ai.Event || ai.aiMatches(candidate, head) != (cmd.Action == "revoke_ai") || machine && cmd.Action == "revoke_ai" && ai.Reviewer != reviewer {
				conflict()
				return
			}
			// Guard both heads. Never replace a human decision or the correction receipt.
			evidenceVersions[headKey] = headVersion
			headKey, headVersion = aiKey, aiVersion
		}
		if event.Event == head.Event && (candidate == nil || cmd.Row == version) {
			json.NewEncoder(w).Encode(head)
			return
		}
		if cmd.AcknowledgeDisplaced != (displaced && cmd.Action == "verify") || cmd.Row != version || cmd.Previous != head.Event {
			conflict()
			return
		}
		eventKey := scope + "event:" + event.Event
		writes := map[string]any{"inserts": map[string]any{headKey: event, eventKey: event}}
		tables := map[string]any{journal: writes}
		switch cmd.Action {
		case "correct":
			correction, err := event.replacement(transcript, fragments)
			if err != nil || head.matches(candidate) {
				http.Error(w, "Revoke verification first and include the full literal page, published fragments and original stamp.", 400)
				return
			}
			op := map[string]any{"op": "$set", "path": "_artifacts." + candidate.Artifact, "value": correction}
			tables[table] = map[string]any{"transforms": []any{map[string]any{"key": id, "upsert": false, "operations": []any{op}}}}
		case "verify_ai", "revoke_ai":
		// The AI side journal has no document projection.
		case "verify", "revoke":
			if head.matches(candidate) != (cmd.Action == "revoke") {
				conflict()
				return
			}
		case "queue":
			if len(cmd.Fragments) != 0 || head.Event != "" {
				conflict()
				return
			}
			writes["inserts"].(map[string]any)[queue+key] = map[string]any{"id": id, "page": page, "version": cmd.Version}
		case "publish", "withdraw":
			if cmd.Action == "publish" && len(cmd.Fragments) == 0 || cmd.Action == "withdraw" && (len(cmd.Fragments) != 0 || head.Action != "publish") {
				http.Error(w, "Invalid decision", 400)
				return
			}
			value, ok := event.projection(first)
			if !ok {
				http.Error(w, "Invalid fragments", 400)
				return
			}
			path := "ocr_reviews.v" + reviewHash([]byte(cmd.Version)) + ".p" + strconv.Itoa(page)
			op := map[string]any{"op": "$set", "path": path, "value": value}
			if cmd.Action == "withdraw" {
				op = map[string]any{"op": "$unset", "path": path}
			}
			tables[table] = map[string]any{"transforms": []any{map[string]any{"key": id, "upsert": false, "operations": []any{op}}}}
			if head.Action == "queue" {
				writes["deletes"] = []string{queue + key}
			}
		default:
			http.Error(w, "Unknown review action", 400)
			return
		}
		guard := func(t, k, v string) map[string]string { return map[string]string{"table": t, "key": k, "version": v} }
		reads := []any{guard(table, id, version), guard(journal, headKey, headVersion), guard(journal, eventKey, "0")}
		if candidate != nil {
			reads = append(reads, guard(journal, fragmentKey, fragmentVersion))
			for k, v := range evidenceVersions {
				reads = append(reads, guard(journal, k, v))
			}
		}
		raw, err := corpusRequestWithContext(r.Context(), client, "POST", endpoint+"/transactions/commit", map[string]any{"sync_level": "write", "tables": tables, "read_set": reads})
		var result struct {
			Status string `json:"status"`
		}
		var httpErr *corpusHTTPError
		if errors.As(err, &httpErr) && httpErr.StatusCode == 409 {
			conflict()
			return
		}
		if err != nil || json.Unmarshal(raw, &result) != nil {
			fail()
			return
		}
		switch result.Status {
		case "committed":
			json.NewEncoder(w).Encode(event)
		case "committed_visibility_pending", "committed_recovery_pending", "committed_repair_required":
			w.Header().Set("X-Antfly-Commit-Status", result.Status)
			w.WriteHeader(202)
			json.NewEncoder(w).Encode(event)
		case "aborted":
			conflict()
		default:
			fail()
		}
	}
}

type reviewSource struct {
	URL      string `json:"url"`
	Version  string `json:"version"`
	Mime     string `json:"mime_type"`
	Metadata struct {
		First int `json:"page_start"`
		Last  int `json:"page_end"`
		Total int `json:"original_pages"`
	} `json:"metadata"`
	Reviews map[string]map[string]json.RawMessage `json:"ocr_reviews"`
}

func (doc reviewSource) window(page int) (int, bool) {
	first, last := doc.Metadata.First, doc.Metadata.Last
	if first == 0 && last == 0 {
		first, last = 1, doc.Metadata.Total
	}
	return first, doc.Mime == "application/pdf" && reviewVersion.MatchString(doc.Version) && first >= 1 && page >= first && page <= last && last <= doc.Metadata.Total
}

// Walk only page heads, in bounded batches independent of corpus size and
// revision history. A concurrent edit invalidates the transaction read set.
func replayReviews(args []string) error {
	f := flag.NewFlagSet("replay-reviews", flag.ContinueOnError)
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API")
	table := f.String("table", "grepstein_corpus", "Physical source table")
	apply := f.Bool("apply", false, "Restore missing projections")
	if err := f.Parse(args); err != nil {
		return err
	}
	journal := os.Getenv("GREPSTEIN_REVIEW_TABLE")
	if !reviewTableName.MatchString(journal) || !reviewTableName.MatchString(*table) || journal == *table {
		return errors.New("invalid journal or source table")
	}
	client := &http.Client{Timeout: time.Minute}
	base := strings.TrimRight(*endpoint, "/")
	ledger := base + "/tables/" + journal
	source := base + "/tables/" + *table
	prefix := "ocr:" + reviewHash([]byte(*table)) + ":head:"
	from := prefix
	missing, stale, restored := 0, 0, 0
	for {
		raw, err := corpusRawRequest(client, "POST", ledger+"/documents", map[string]any{"from": from, "to": strings.TrimSuffix(prefix, ":") + ";", "exclusive_to": true, "fields": []string{"action"}, "limit": 16})
		if err != nil {
			return err
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		count := 0
		for {
			var item struct {
				Key    string `json:"_id"`
				Action string `json:"action"`
			}
			if err := dec.Decode(&item); err == io.EOF {
				break
			} else if err != nil {
				return err
			}
			if item.Key <= from || !strings.HasPrefix(item.Key, prefix) {
				return errors.New("review cursor failed to advance")
			}
			count++
			from = item.Key
			if item.Action == "queue" {
				continue
			}
			data, hv, err := lookupCorpusGraphVersion(client, ledger, item.Key, "")
			if err != nil {
				return err
			}
			var event reviewEvent
			if json.Unmarshal(data, &event) != nil || event.Event != event.identity(*table) || !reviewVersion.MatchString(event.Version) {
				return errors.New("invalid review head")
			}
			if event.Action != "publish" && event.Action != "withdraw" {
				return errors.New("invalid review action")
			}
			binding, _ := json.Marshal([]any{*table, event.ID, event.Version, event.Page})
			if item.Key != prefix+reviewHash(binding) {
				return errors.New("review belongs to another source")
			}
			path := "ocr_reviews.v" + reviewHash([]byte(event.Version)) + ".p" + strconv.Itoa(event.Page)
			doc, rv, err := lookupCorpusGraphVersion(client, source, event.ID, "version,metadata,mime_type,ocr_reviews")
			var apiErr *corpusHTTPError
			if errors.As(err, &apiErr) && apiErr.StatusCode == 404 {
				stale++
				continue
			}
			if err != nil {
				return err
			}
			var current reviewSource
			if err := json.Unmarshal(doc, &current); err != nil {
				return err
			}
			first, valid := current.window(event.Page)
			if !valid || current.Version != event.Version {
				stale++
				continue
			}
			prior := current.Reviews["v"+reviewHash([]byte(event.Version))]["p"+strconv.Itoa(event.Page)]
			if prior != nil {
				var projected struct{ Location struct{ Decision string } }
				if json.Unmarshal(prior, &projected) != nil || projected.Location.Decision == "" {
					stale++
					continue
				}
				if !reviewDigest.MatchString(projected.Location.Decision) {
					stale++
					continue
				}
				if event.Action == "publish" && projected.Location.Decision == event.Event {
					// A full-row import may retain the event ID but corrupt the
					// projection. Compare its content independently of JSON order.
					expected, ok := event.projection(first)
					if !ok {
						return errors.New("invalid review fragments")
					}
					encoded, err := json.Marshal(expected)
					if err != nil {
						return err
					}
					var want, got any
					if json.Unmarshal(encoded, &want) == nil && json.Unmarshal(prior, &got) == nil && reflect.DeepEqual(want, got) {
						continue
					}
				}
			} else if event.Action == "withdraw" {
				continue
			}
			missing++
			if !*apply {
				continue
			}
			value, ok := event.projection(first)
			if !ok {
				return errors.New("invalid review fragments")
			}
			operation := map[string]any{"op": "$set", "path": path, "value": value}
			if event.Action == "withdraw" {
				operation = map[string]any{"op": "$unset", "path": path}
			}
			batch := map[string]any{"transforms": []any{map[string]any{"key": event.ID, "upsert": false, "operations": []any{operation}}}}
			tx := map[string]any{"sync_level": "write", "tables": map[string]any{*table: batch}, "read_set": []any{map[string]string{"table": *table, "key": event.ID, "version": rv}, map[string]string{"table": journal, "key": item.Key, "version": hv}}}
			out, err := corpusRequest(client, "POST", base+"/transactions/commit", tx)
			if err != nil {
				return err
			}
			var result struct{ Status string }
			if json.Unmarshal(out, &result) != nil || result.Status != "committed" {
				return fmt.Errorf("review replay requires observation at %s (%s)", item.Key, result.Status)
			}
			restored++
		}
		if count < 16 {
			break
		}
	}
	fmt.Fprintf(os.Stderr, "missing=%d restored=%d stale_or_unmanaged=%d\n", missing, restored, stale)
	return nil
}

func lookupReview(ctx context.Context, client *http.Client, tableURL, base, key string, value any) (string, error) {
	var h http.Header
	target := base + "/documents/" + url.PathEscape(key)
	if base == tableURL {
		target += "?fields=version,metadata,mime_type,url"
	}
	raw, e := qualificationGetHeaders(ctx, client, target, &h)
	var apiErr *corpusHTTPError
	if errors.As(e, &apiErr) && apiErr.StatusCode == 404 {
		return "0", nil
	}
	if e != nil {
		return "", e
	}
	v := h.Get("X-Antfly-Version")
	if n, e := strconv.ParseUint(v, 10, 64); e != nil || n == 0 {
		return "", errors.New("missing version")
	}
	return v, json.Unmarshal(raw, value)
}
