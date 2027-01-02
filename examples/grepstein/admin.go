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
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2/google"
	"google.golang.org/api/idtoken"
)

//go:embed admin.js
var adminJS string

// IAP authorizes the engineering group on this backend. Preserve each
// signed principal for attribution and reject non-workspace identities.
var workspaceEmail = regexp.MustCompile(`^[a-z0-9][a-z0-9._+-]*@antfly[.]io$`)

func iapActor(ctx context.Context) string {
	email, _ := ctx.Value(iapIdentity{}).(string)
	if !workspaceEmail.MatchString(email) {
		return ""
	}
	return email
}

var adminLog = slog.New(slog.NewJSONHandler(os.Stdout, nil))

type iapIdentity struct{}
type verifyAssertion func(context.Context, string, string) (*idtoken.Payload, error)

var audiencePattern = regexp.MustCompile(`^/projects/[1-9][0-9]*/global/backendServices/[1-9][0-9]*$`)

// Accept only the IAP signing algorithm and its fixed-width P-256 signature.
func verifyIAP(ctx context.Context, jwt, audience string) (*idtoken.Payload, error) {
	parts := strings.SplitN(jwt, ".", 3)
	var header struct{ Alg string }
	if len(parts) == 3 {
		raw, e := base64.RawURLEncoding.DecodeString(parts[0])
		sig, se := base64.RawURLEncoding.DecodeString(parts[2])
		if e == nil && se == nil && len(sig) == 64 && json.Unmarshal(raw, &header) == nil && header.Alg == "ES256" {
			return idtoken.Validate(ctx, jwt, audience)
		}
	}
	return nil, errors.New("invalid IAP assertion")
}

func behindIAP(aud string, verify verifyAssertion, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("X-Frame-Options", "SAMEORIGIN")
		w.Header().Set("Referrer-Policy", "no-referrer")
		denied := func() { http.Error(w, "Private Grepstein administration", 403) }
		jwt := r.Header.Get("X-Goog-IAP-JWT-Assertion")
		if jwt == "" || !audiencePattern.MatchString(aud) || r.Host != "admin.grepstein.io" {
			denied()
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		p, err := verify(ctx, jwt, aud)
		now := time.Now().Unix()
		if err != nil || p == nil || p.Audience != aud || p.Issuer != "https://cloud.google.com/iap" || p.Subject == "" || p.IssuedAt > now+30 || p.Expires <= now || p.Expires <= p.IssuedAt || p.Expires-p.IssuedAt > 660 {
			denied()
			return
		}
		email, _ := p.Claims["email"].(string)
		email = strings.ToLower(email)
		if !workspaceEmail.MatchString(email) {
			denied()
			return
		}
		if r.Method != "GET" && r.Method != "HEAD" {
			if r.Method != "POST" || r.Header.Get("Origin") != adminURL || !validAdminAction(r) {
				denied()
				return
			}
			adminLog.Info("Grepstein administrative request", "actor", email, "subject", p.Subject, "path", r.URL.Path)
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), iapIdentity{}, email)))
	})
}
func validAdminAction(r *http.Request) bool {
	action := r.Header.Get("X-Grepstein-Action")
	return r.URL.Path == "/api/reviews" && action == "review" || r.URL.Path == "/api/operations" && action == "operate"
}

func serveAdminPage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'self'; base-uri 'none'")
	fmt.Fprint(w, strings.Replace(strings.Replace(explorerHTML, `<h1><a href="/">grepstein</a></h1>`, `<small>PRIVATE · `+html.EscapeString(iapActor(r.Context()))+`</small><h1>grepstein operations</h1><section id="operations"></section><h2>Find a document</h2>`, 1), "</html>", `<script src="/admin.js"></script></html>`, 1))
}

func adminHandler(cs []explorerCollection, client *http.Client, viewer http.Handler) (http.Handler, error) {
	seen := map[string]bool{}
	for _, name := range []string{"ANTFLY_API_KEY", "GREPSTEIN_REVIEW_API_KEY", "GREPSTEIN_OPERATOR_KEY", "GREPSTEIN_CLOUD_TOKEN"} {
		key := os.Getenv(name)
		if name == "GREPSTEIN_CLOUD_TOKEN" && key == "" {
			continue
		}
		if strings.TrimSpace(key) == "" || seen[key] {
			return nil, errors.New("admin requires distinct read, review and operation credentials")
		}
		seen[key] = true
	}
	aud := os.Getenv("GREPSTEIN_IAP_AUDIENCE")
	var c explorerCollection
	for _, v := range cs {
		if v.Profile == "pdf" {
			if c.ID != "" {
				return nil, errors.New("ambiguous PDF collection")
			}
			c = v
		}
	}
	if !audiencePattern.MatchString(aud) || c.ID == "" || reviewHandler(c.tableURL, client) == nil || os.Getenv("GREPSTEIN_REVIEWERS") != "" || os.Getenv("GREPSTEIN_AI_REVIEWERS") != "" {
		return nil, errors.New("admin requires IAP, a dedicated reviewer key and a private journal")
	}
	publication, err := publicationPipelineName(os.Getenv("GREPSTEIN_PUBLICATION_PIPELINE"))
	if err != nil {
		return nil, err
	}
	ops := adminOps{publication: publication, exactKey: os.Getenv("GREPSTEIN_EXACT_KEY") == "true", collection: c, client: client, operator: os.Getenv("GREPSTEIN_OPERATOR_KEY"), jobs: os.Getenv("GREPSTEIN_RUN_JOBS")}
	if ops.jobs != "" {
		if !regexp.MustCompile(`^projects/[a-z0-9-]+/locations/[a-z0-9-]+/jobs/grepstein-$`).MatchString(ops.jobs) {
			return nil, errors.New("invalid job prefix")
		}
		ops.jobs += publicationPrefix(publication)
		run, err := google.DefaultClient(context.Background(), "https://www.googleapis.com/auth/cloud-platform")
		if err != nil {
			return nil, err
		}
		run.Timeout = 30 * time.Second
		run.CheckRedirect = client.CheckRedirect
		ops.run = run
	}
	m := http.NewServeMux()
	m.HandleFunc("GET /{$}", serveAdminPage)
	m.HandleFunc("GET /explorer.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		fmt.Fprint(w, "globalThis.grepsteinAdmin=true;\n")
		writeReviewerScripts(w)
	})
	m.HandleFunc("GET /admin.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		fmt.Fprintf(w, "globalThis.grepsteinExactKey=%t;\n", ops.exactKey)
		fmt.Fprintf(w, "globalThis.grepsteinPublication=%q;\n", ops.publication)
		names, _ := json.Marshal(pdfGenerations)
		fmt.Fprintf(w, "globalThis.grepsteinGenerations=%s;\n", names)
		fmt.Fprint(w, adminJS)
	})
	m.Handle("/api/operations", ops)
	m.Handle("/", viewer)
	return behindIAP(aud, verifyIAP, boundExplorerRequests(m, 4)), nil
}

type adminOps struct {
	publication    string
	exactKey       bool
	collection     explorerCollection
	client, run    *http.Client
	operator, jobs string
}
type operation struct{ Action, Pipeline, ID, From, To, Selection, Job, Confirm, Page string }

func (o adminOps) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var cmd operation
	switch r.Method {
	case "GET":
		q := r.URL.Query()
		cmd = operation{Action: q.Get("action"), ID: q.Get("id"), Page: q.Get("page"), Pipeline: q.Get("pipeline"), Job: q.Get("job"), From: q.Get("from")}
	case "POST":
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		d.DisallowUnknownFields()
		if d.Decode(&cmd) != nil || d.Decode(new(any)) != io.EOF || cmd.Action == "" || cmd.Confirm != cmd.Action || r.Header.Get("X-Grepstein-Action") != "operate" {
			http.Error(w, "Confirm action", 400)
			return
		}
	default:
		w.WriteHeader(405)
		return
	}
	actor := iapActor(r.Context())
	if actor == "" {
		w.WriteHeader(403)
		return
	}
	start := time.Now()
	result, err := o.execute(r.Context(), cmd, r.Method == "POST")
	adminLog.Info("Grepstein operation", "actor", actor, "action", cmd.Action, "pipeline", cmd.Pipeline, "job", cmd.Job, "document_hash", reviewHash([]byte(cmd.ID)), "accepted", err == nil, "elapsed_ms", time.Since(start).Milliseconds())
	if err != nil {
		var reviewErr reviewInputError
		if errors.As(err, &reviewErr) {
			http.Error(w, reviewErr.Error(), http.StatusBadRequest)
			return
		}
		if errors.Is(err, errOperation) {
			http.Error(w, "Unsupported operation, scope or missing configuration", 400)
			return
		}
		var upstream *corpusHTTPError
		if cmd.Action == "review-page" && errors.As(err, &upstream) && upstream.StatusCode == http.StatusNotFound {
			http.Error(w, "Document not found. Check the full Document ID from the review queue.", http.StatusNotFound)
			return
		}
		if cmd.Action == "retry" && errors.As(err, &upstream) && upstream.StatusCode == 400 {
			http.Error(w, "Selective retry rejected. Check the producer and Antfly exact_key support. No full retry attempted.", 400)
			return
		}
		if errors.As(err, &upstream) && upstream.StatusCode == 409 {
			http.Error(w, "State changed. Refresh before retrying.", 409)
			return
		}
		http.Error(w, "Operation unconfirmed. Inspect current state before retrying.", 502)
		return
	}
	// Native job IDs are uint64. JSON numbers would lose precision in JS.
	if raw, ok := result.(json.RawMessage); ok {
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) == nil && positiveJob(string(fields["job_id"])) {
			fields["job_id"], _ = json.Marshal(string(fields["job_id"]))
			result = fields
		}
	}
	sendJSON(w, result)
}

// Only fixed, actionable messages from the review form may reach the client.
type reviewInputError string

func (e reviewInputError) Error() string { return string(e) }

var errOperation = errors.New("invalid operation")
var publicationActions = []string{"attach", "validate", "promote", "restore"}

func (o adminOps) execute(ctx context.Context, cmd operation, write bool) (any, error) {
	c := o.collection
	if !write && cmd.Action == "review-page" && !reviewPipeline(cmd.Pipeline) {
		return nil, reviewInputError("Select the generation from your review queue. Transcript review is available for " + strings.Join(reviewGenerations, ", ") + ".")
	}
	if cmd.Pipeline != "" && !slices.Contains(pdfGenerations, cmd.Pipeline) {
		return nil, errOperation
	}
	p, _ := selectPipeline(cmd.Pipeline)
	get := func(path string) (json.RawMessage, error) {
		return corpusRequestWithContext(ctx, o.client, "GET", c.tableURL+path, nil)
	}
	if !write {
		switch cmd.Action {
		case "overview":
			out := map[string]any{"collection": c.ID, "reviewer": iapActor(ctx), "jobs": o.jobs != "", "publication_pipeline": o.publication, "operator": o.operator != "", "text_index": c.TextIndex}
			for _, name := range pdfGenerations {
				pipeline, _ := selectPipeline(name)
				for _, idx := range []string{pipeline.pages, pipeline.text} {
					data, err := get("/indexes/" + idx)
					var v struct{ Status json.RawMessage }
					if err != nil || json.Unmarshal(data, &v) != nil {
						out[idx] = "unavailable"
						continue
					}
					out[idx] = v.Status
				}
			}
			if c.TextIndex == "document_search" {
				if raw, err := get("/index-aliases/document_search"); err == nil {
					out["alias"] = raw
				} else {
					out["alias"] = "unavailable"
				}
			}
			return out, nil
		case "compare":
			if !validDocumentID(cmd.ID) {
				return nil, errOperation
			}
			out := map[string]any{}
			for _, name := range pdfGenerations {
				units := "document_units_" + name
				endpoint := c.tableURL + "/documents/" + url.PathEscape(cmd.ID) + "/artifacts/" + units + "?detail=raw"
				manifestCtx := ctx
				if o.operator != "" {
					manifestCtx = context.WithValue(ctx, reviewCredential{}, o.operator)
				}
				raw, e := corpusRequestWithContext(manifestCtx, o.client, "GET", endpoint, nil)
				var manifest map[string]json.RawMessage
				if e != nil || json.Unmarshal(raw, &manifest) != nil {
					out[name] = "unavailable"
					continue
				}
				var embedded string
				var counts map[string]json.RawMessage
				if json.Unmarshal(manifest["manifest_json"], &embedded) == nil && json.Unmarshal([]byte(embedded), &counts) == nil {
					for _, key := range []string{"quality_counts", "ocr_failed_page_numbers", "ocr_attempted_count", "ocr_failed_count", "incomplete_unit_count"} {
						if value, ok := counts[key]; ok {
							manifest[key] = value
						}
					}
				}
				view := map[string]json.RawMessage{}
				// Keep comparisons bounded. A converged manifest can describe
				// a retained generation whose children are no longer readable.
				state := "unverified"
				type publication struct {
					Source     string `json:"source_url"`
					Generation uint64
					Units      int `json:"unit_count"`
				}
				var initial publication
				if json.Unmarshal(raw, &initial) == nil && initial.Generation > 0 && initial.Source != "" && initial.Units > 0 && initial.Units <= 100 {
					_, probeErr := qualifyProducerUnits(ctx, o.client, c.tableURL, cmd.ID, initial.Source, initial.Units, corpusProfile{Evidence: pdfPageEvidence}, units)
					if errors.Is(probeErr, errPublicationFailed) {
						state = "failed"
					} else if probeErr == nil {
						latest, err := corpusRequestWithContext(manifestCtx, o.client, "GET", endpoint, nil)
						var after publication
						if err == nil && json.Unmarshal(latest, &after) == nil && after == initial {
							state = "readable"
						}
					}
				}
				view["publication"], _ = json.Marshal(state)
				for _, key := range []string{"generation", "quality_counts", "merge_status", "unit_count", "ocr_failed_page_numbers", "ocr_attempted_count", "ocr_failed_count", "last_error_code", "reprocess", "incomplete_unit_count"} {
					if v, ok := manifest[key]; ok {
						view[key] = v
					}
				}
				if generation := string(view["generation"]); positiveJob(generation) {
					view["generation"], _ = json.Marshal(generation)
				}
				out[name] = view
			}
			return out, nil
		case "status":
			if !positiveJob(cmd.Job) {
				return nil, errOperation
			}
			return get("/artifacts/" + p.units + "/reprocess-jobs/" + cmd.Job)
		case "executions":
			if !slices.Contains(publicationActions, cmd.Job) {
				return nil, errOperation
			}
			return o.cloudJob(ctx, cmd.Job, false)
		case "usage", "cost", "imports":
			return o.metrics(ctx, cmd.Action)
		case "audit":
			return o.audit(ctx, cmd.From)
		case "review-page":
			// A baseline-only disagreement may have accepted machine quality.
			// Open the exact sealed page from the private qualification queue
			// without scanning unrelated records or running inference.
			page, err := strconv.Atoi(cmd.Page)
			if !validDocumentID(cmd.ID) || strings.TrimSpace(cmd.ID) == "" {
				return nil, reviewInputError("Enter the full Document ID from the review queue.")
			}
			if err != nil || page < 1 || strconv.Itoa(page) != cmd.Page {
				return nil, reviewInputError("Enter the original PDF page number, starting at 1.")
			}
			raw, err := get("/documents/" + url.PathEscape(cmd.ID) + "?fields=version,metadata,mime_type")
			if err != nil {
				return nil, err
			}
			var source reviewSource
			if json.Unmarshal(raw, &source) != nil {
				return nil, errOperation
			}
			if _, ok := source.window(page); !ok {
				return nil, reviewInputError("Check the Document ID and use an original page number within its PDF window.")
			}
			return map[string]any{"collection": c.ID, "id": cmd.ID, "page": page, "version": source.Version}, nil
		case "discover":
			return o.discover(ctx, p, cmd.From)
		}
		return nil, errOperation
	}
	if slices.Contains(publicationActions, cmd.Action) {
		// Job identity and target come from the deployment. The UI sends
		// only its expectation, so stale clients cannot switch generations.
		target, err := publicationPipelineName(o.publication)
		if err != nil {
			return nil, err
		}
		if cmd.Action == "restore" {
			if cmd.From != target && !(cmd.From == "" && target == "v2") {
				return nil, errOperation
			}
			target = "v1"
		}
		if cmd.Pipeline != target {
			return nil, errOperation
		}
		return o.cloudJob(ctx, cmd.Action, true)
	}
	if o.operator == "" || cmd.Pipeline == "" {
		return nil, errOperation
	}
	writeCtx := context.WithValue(ctx, reviewCredential{}, o.operator)
	post := func(path string, body any) (json.RawMessage, error) {
		return corpusRequestWithContext(writeCtx, o.client, "POST", c.tableURL+path, body)
	}
	jobs := "/artifacts/" + p.units + "/reprocess-jobs"
	switch cmd.Action {
	case "start":
		if cmd.Selection != "" && cmd.Selection != "incomplete" || !backfillRange(cmd.From, cmd.To) {
			return nil, errOperation
		}
		return post(jobs, map[string]any{"selection": "incomplete", "advance": false, "from_key": cmd.From, "to_key": cmd.To, "limit": 20})
	case "advance", "cancel":
		if !positiveJob(cmd.Job) {
			return nil, errOperation
		}
		path := jobs + "/" + cmd.Job
		raw, err := get(path)
		if err != nil {
			return nil, err
		}
		if !boundedJob(raw, cmd.Job, c.Table, p.units) {
			return nil, errOperation
		}
		return post(path+"/"+cmd.Action, map[string]any{})
	case "retry":
		if !o.exactKey || !validDocumentID(cmd.ID) || cmd.Selection != "incomplete" && cmd.Selection != "needs_review" {
			return nil, errOperation
		}
		// The single-document route forces regeneration and ignores selection.
		raw, err := post("/artifacts/"+p.units+"/reprocess", map[string]any{"selection": cmd.Selection, "exact_key": cmd.ID, "limit": 1})
		if err != nil {
			return nil, err
		}
		var result struct {
			Status                       string `json:"reprocess_status"`
			Artifact                     string `json:"artifact_name"`
			Scanned                      *uint
			Reprocessed, Skipped, Failed uint
		}
		if json.Unmarshal(raw, &result) != nil || result.Status != "complete" || result.Artifact != p.units || result.Scanned == nil || *result.Scanned > 1 || result.Reprocessed+result.Skipped+result.Failed != *result.Scanned {
			return nil, errors.New("unexpected retry result")
		}
		return raw, nil
	}
	return nil, errOperation
}
func backfillRange(from, to string) bool {
	return validDocumentID(to) && from < to && (from == "" || validDocumentID(from))
}

// Job bounds and selection are immutable. After a sharded pass the top-level
// limit is the sum, and each continuation carries its own per-shard limit.
func boundedJob(raw []byte, id, table, artifact string) bool {
	var job struct {
		ID        json.Number `json:"job_id"`
		Table     string      `json:"table_name"`
		Artifact  string      `json:"artifact_name"`
		Selection string
		From      string `json:"from_key"`
		To        string `json:"to_key"`
		Limit     uint
		Cursors   []struct{ Limit uint } `json:"shard_cursors"`
	}
	if json.Unmarshal(raw, &job) != nil || job.ID.String() != id || job.Table != table || job.Artifact != artifact || job.Selection != "incomplete" || !backfillRange(job.From, job.To) {
		return false
	}
	if len(job.Cursors) == 0 {
		return job.Limit > 0 && job.Limit <= 20
	}
	for _, cursor := range job.Cursors {
		if cursor.Limit == 0 || cursor.Limit > 20 {
			return false
		}
	}
	return true
}
func positiveJob(v string) bool { n, e := strconv.ParseUint(v, 10, 64); return e == nil && n > 0 }
func (o adminOps) cloudJob(ctx context.Context, action string, start bool) (any, error) {
	if o.run == nil || o.jobs == "" || !slices.Contains(publicationActions, action) {
		return nil, errOperation
	}
	path := "https://run.googleapis.com/v2/" + o.jobs + action
	method := "GET"
	if start {
		path += ":run"
		method = "POST"
	} else {
		path += "/executions?pageSize=5"
	}
	req, err := http.NewRequestWithContext(ctx, method, path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := o.run.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var data map[string]any
	if resp.StatusCode/100 != 2 || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&data) != nil {
		return nil, errors.New("execution unavailable")
	}
	if start {
		return pick(data, "name", "done"), nil
	}
	rows, _ := data["executions"].([]any)
	out := []any{}
	for _, row := range rows {
		out = append(out, pick(object(row), "name", "startTime", "completionTime", "succeededCount", "failedCount", "runningCount", "logUri"))
	}
	return out, nil
}
func (o adminOps) metrics(ctx context.Context, action string) (any, error) {
	root := os.Getenv("GREPSTEIN_METRICS_ROOT")
	instance := os.Getenv("GREPSTEIN_INSTANCE_ID")
	token := os.Getenv("GREPSTEIN_CLOUD_TOKEN")
	if !regexp.MustCompile(`^https://platform\.antfly\.io/api/v1/organizations/[0-9a-f-]{36}/cloud$`).MatchString(root) || !regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(instance) || token == "" {
		return nil, errOperation
	}
	path := map[string]string{"usage": "/antfly-inference-usage-summary?cloud_instance_id=" + instance, "cost": "/antfly-inference-daily-cost?days=7&cloud_instance_id=" + instance, "imports": "/instances/" + instance + "/import-jobs"}[action]
	raw, err := corpusRequestWithContext(context.WithValue(ctx, reviewCredential{}, token), o.client, "GET", root+path, nil)
	if err != nil {
		return nil, err
	}
	if action != "imports" {
		var envelope struct {
			Instance string `json:"cloud_instance_id"`
		}
		if json.Unmarshal(raw, &envelope) != nil || envelope.Instance != instance {
			return nil, errOperation
		}
		return raw, nil
	}
	var data struct{ Data []map[string]any }
	if json.Unmarshal(raw, &data) != nil {
		return nil, errOperation
	}
	rows := []any{}
	for _, row := range data.Data {
		if row["cloud_instance_id"] == instance && row["table_name"] == o.collection.Table {
			view := pick(row, "name", "status", "next_run_at")
			if run := object(row["last_run"]); run != nil {
				last := pick(run, "status", "started_at", "completed_at")
				d := object(run["diagnostics"])
				progress := pick(d, "phase", "error_count", "failed_source_count", "last_observed_progress_at")
				progress["summary"] = pick(object(d["summary"]), "loaded_records", "mapped_records", "source_rows_loaded", "skipped_records")
				last["diagnostics"] = progress
				view["last_run"] = last
			}
			rows = append(rows, view)
		}
	}
	return rows, nil
}
func (o adminOps) audit(ctx context.Context, cursor string) (any, error) {
	if cursor != "" && !reviewDigest.MatchString(cursor) {
		return nil, errOperation
	}
	prefix := "ocr:" + reviewHash([]byte(o.collection.Table)) + ":event:"
	base, _, _ := strings.Cut(o.collection.tableURL, "/tables/")
	raw, e := corpusRawRequestContext(context.WithValue(ctx, reviewCredential{}, os.Getenv("GREPSTEIN_REVIEW_API_KEY")), o.client, "POST", base+"/tables/"+os.Getenv("GREPSTEIN_REVIEW_TABLE")+"/documents", map[string]any{"from": prefix + cursor, "to": strings.TrimSuffix(prefix, ":") + ";", "exclusive_to": true, "fields": []string{"id", "action", "page", "reviewer", "at", "event", "verification"}, "limit": 50}, nil)
	if e != nil {
		return nil, e
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	events := []reviewEvent{}
	next := ""
	for {
		var event reviewEvent
		err := dec.Decode(&event)
		if err == io.EOF {
			break
		}
		if err != nil || !reviewDigest.MatchString(event.Event) {
			return nil, errOperation
		}
		events = append(events, event)
		next = event.Event
	}
	if len(events) < 50 {
		next = ""
	}
	return map[string]any{"events": events, "cursor": next}, nil
}
func publicationPipelineName(name string) (string, error) {
	switch name {
	case "", "v2":
		return "v2", nil
	case "v3_preserved":
		return name, nil
	default:
		return "", errOperation
	}
}

// Use different jobs for each nonlegacy target. A staggered rollout can
// never dispatch an existing v2 promotion in response to a v3 request.
func publicationPrefix(name string) string {
	if name == "v2" {
		return ""
	}
	return strings.ReplaceAll(name, "_", "-") + "-"
}
func publicationTarget(action, name, job string) (string, string, error) {
	suffix, err := publicationPipelineName(name)
	if err != nil || !slices.Contains(publicationActions, action) {
		return "", "", errOperation
	}
	if (job != "" || suffix != "v2") && job != "grepstein-"+publicationPrefix(suffix)+action {
		return "", "", errOperation
	}
	if action == "restore" {
		p, _ := selectPipeline(suffix)
		return "v1", p.text, nil
	}
	return suffix, corpusTextIndex, nil
}

func publicationArguments(action, suffix, expected, execution string) []string {
	args := []string{"--action", action, "--pipeline", suffix, "--state", "/publication", "--url", os.Getenv("GREPSTEIN_DB_URL"), "--table", os.Getenv("GREPSTEIN_PDF_TABLE"), "--expected-index", expected, "--idempotency-key", execution}
	// Only the dedicated preserved-v3 jobs compare against serving v1.
	// Restore and legacy jobs retain their existing coverage requirement.
	if suffix == "v3_preserved" && expected == corpusTextIndex && action != "restore" {
		args = append(args, "--coverage", "available")
	}
	return args
}

func publicationJob() error {
	action := os.Getenv("GREPSTEIN_JOB")
	execution := os.Getenv("CLOUD_RUN_EXECUTION")
	if !slices.Contains(publicationActions, action) || execution == "" || os.Getenv("ANTFLY_API_KEY") == "" {
		return errOperation
	}
	suffix, expected, err := publicationTarget(action, os.Getenv("GREPSTEIN_PUBLICATION_PIPELINE"), os.Getenv("CLOUD_RUN_JOB"))
	if err != nil {
		return err
	}
	args := publicationArguments(action, suffix, expected, execution)
	if err := migratePipeline(args, os.Stdout, true); err != nil {
		var response *corpusHTTPError
		if errors.As(err, &response) {
			return fmt.Errorf("publication %s rejected with status %d", action, response.StatusCode)
		}
		return err
	}
	return nil
}

// Discovery decodes the same bounded fields as the qualification queue.
func discoveredInterruption(prov map[string]any) string {
	if object(prov["quality"])["status"] != "needs_review" || prov["method"] == "ocr_retained" || prov["ocr_attempted"] != true {
		return ""
	}
	warning, _ := prov["extraction_warning"].(string)
	var r recoveryReceipt
	if v := prov["ocr_recovery"]; v != nil {
		fields := object(v)
		calls, _ := fields["calls"].(float64)
		if calls < 1 || calls > 8 || calls != float64(int(calls)) {
			return ""
		}
		r.Calls = int(calls)
		r.Route, _ = fields["route"].(string)
		r.Outcome, _ = fields["outcome"].(string)
		r.ModelHash, _ = fields["configured_model_sha256"].(string)
	}
	return recoveryInterruption(warning, r)
}

// Only a review receipt and a marked crop may expose a reader suggestion.
func reviewCrop(prov map[string]any) string {
	r := object(prov["ocr_recovery"])
	if r["route"] != "photo" || r["outcome"] != "review" {
		return ""
	}
	raw, _ := prov["ocr_output_quality"].(string)
	var data map[string]any
	if len(raw) > 65536 || json.Unmarshal([]byte(raw), &data) != nil {
		return ""
	}
	evidence := object(data["pdf_evidence"])
	text, _ := evidence["reader_output"].(string)
	if evidence["review_crop"] != true || len(text) > 8192 {
		return ""
	}
	return text
}

// Keep the 100-unit discovery window independent of the HTTP byte budget.
// On overflow, retry from the same cursor. Never retain a window of private
// evidence or combine a transcript and a suggestion from separate responses.
func inventoryUnits(body map[string]any, corrected bool, query func(map[string]any) ([]map[string]any, error)) ([]map[string]any, error) {
	const window = 100
	base := body["fields"].([]string)
	var units []map[string]any
	size := window
	withGrounding := false
	for len(units) < window {
		limit := min(size, window-len(units))
		body["limit"], body["fields"] = limit, base
		if withGrounding {
			body["fields"] = append(base, "text", "provenance.ocr_rendered_width", "provenance.ocr_rendered_height", "provenance.grounded_page_json")
		}
		page, err := query(body)
		if err != nil {
			if limit > 1 && oversizedUnitResponse(err) {
				size = limit / 2
				continue
			}
			return nil, err
		}
		if len(page) > limit {
			return nil, errOperation
		}
		if corrected && !withGrounding && slices.ContainsFunc(page, func(u map[string]any) bool {
			prov := object(object(u["_source"])["provenance"])
			method, _ := prov["method"].(string)
			status, _ := object(prov["quality"])["status"].(string)
			outcome, _ := object(prov["ocr_recovery"])["outcome"].(string)
			trigger, _ := prov["ocr_trigger_reasons"].(string)
			return needsAlternate(method, status, outcome) || needsScanProof(method, status, trigger)
		}) {
			withGrounding = true
			continue
		}
		// Process each response before advancing the cursor. In particular
		// a retained transcript can embed the full displaced reading in
		// ocr_output_quality. Do not accumulate that JSON across windows.
		for _, u := range page {
			if err := projectInventoryUnit(object(u["_source"]), corrected); err != nil {
				return nil, err
			}
		}
		units = append(units, page...)
		if len(page) < limit {
			break
		}
		cursor, ok := page[len(page)-1]["_sort"].([]any)
		if !ok || len(cursor) != 2 {
			return nil, errors.New("missing inventory cursor")
		}
		pos, _ := cursor[0].(string)
		key, _ := cursor[1].(string)
		previous, _ := body["search_after"].([]any)
		if pos == "" || key == "" || len(previous) == 2 && previous[0] == pos && previous[1] == key {
			return nil, errors.New("invalid inventory continuation")
		}
		body["search_after"] = cursor
		withGrounding = false
	}
	return units, nil
}

func projectInventoryUnit(src map[string]any, corrected bool) error {
	prov := object(src["provenance"])
	if prov == nil {
		delete(src, "text")
		return nil
	}
	receipt, _ := prov["ocr_output_quality"].(string)
	crop := reviewCrop(prov)
	delete(prov, "ocr_output_quality")
	// Only copy the bounded, marked crop. Discard unsolicited projections.
	prov["review_crop"] = crop
	native := prov["native_text_diagnostics"]
	delete(prov, "native_text_diagnostics")
	if !corrected {
		delete(src, "text")
		delete(prov, "grounded_page_json")
		return nil
	}
	defer checkInventoryReading(src)
	quality := object(prov["quality"])
	warning, _ := prov["extraction_warning"].(string)
	numeric := prov["method"] == "ocr_text" && native != nil && hasNumericLayerWarning(warning)
	embedded := prov["method"] == "pdf_text" && (native != nil || prov["ocr_trigger_reasons"] == "unverified_text_layer")
	if (numeric || embedded) && quality["version"] == float64(1) && (quality["status"] == "accepted" || quality["status"] == "recovered") {
		raw, err := json.Marshal(native)
		var layer nativeLayer
		if err != nil || json.Unmarshal(raw, &layer) != nil {
			return errors.New("invalid native layer diagnostics")
		}
		if layer.unverified() || (embedded && prov["ocr_trigger_reasons"] == "unverified_text_layer") {
			tasks := object(prov["tasks"])
			if embedded && layer.corroboratable() && prov["ocr_attempted"] == true && prov["ocr_used"] == false && tasks["ocr"] == "completed" && tasks["native_text"] == "completed" &&
				prov["extraction_status"] == "completed_embedded_preferred" && prov["ocr_trigger_reasons"] == "unverified_text_layer" {
				text, _ := src["text"].(string)
				var evidence struct {
					alternateEvidence
					PDF  string `json:"source_sha256"`
					Page int    `json:"page_number"`
				}
				// Keep the large grounding out of the metadata round trip.
				evidence.Grounding, _ = prov["grounded_page_json"].(string)
				delete(prov, "grounded_page_json")
				raw, err := json.Marshal(prov)
				if err == nil && json.Unmarshal(raw, &evidence) == nil && evidence.scanConfirmed(receipt, evidence.Page, evidence.PDF, text) {
					return nil
				}
			}
			quality["status"] = "needs_review"
			quality["reasons"] = []string{"unverified_text_layer"}
		}
	}
	return nil
}

func checkInventoryReading(src map[string]any) {
	prov := object(src["provenance"])
	text, _ := src["text"].(string)
	delete(src, "text")
	var g alternateEvidence
	g.Grounding, _ = prov["grounded_page_json"].(string)
	delete(prov, "grounded_page_json")
	quality := object(prov["quality"])
	state, _ := quality["status"].(string)
	if prov["method"] != "ocr_retained" || quality["version"] != float64(1) || (state != "accepted" && state != "recovered") {
		return
	}
	// Decode the small receipt without copying the potentially large frame.
	raw, err := json.Marshal(prov)
	if err == nil && json.Unmarshal(raw, &g) == nil && !g.alternateDisagrees(text) {
		return
	}
	quality["status"] = "needs_review"
	quality["reasons"] = []string{"literal_disagreement"}
	tasks := object(prov["tasks"])
	if tasks == nil {
		tasks = map[string]any{}
		prov["tasks"] = tasks
	}
	tasks["ocr"] = "partial"
}

// Traverse a small keyset page, never an unbounded corpus scan on the request path.
// Rank only this bounded inventory window. Resume from the last source
// key scanned, never the last card displayed. Keep source order within a tier.
func reviewPriority(item map[string]any) int {
	switch item["status"] {
	case "missing", "publication_failed", "partial_inventory", "failed", "unknown":
		return 0
	}
	if item["failed_ocr"] == true {
		return 0
	}
	if item["partial"] == true || item["recovery_interruption"] != "" {
		return 1
	}
	// Downgrade only an isolated, recognizable flag. Mixed warnings need
	// the same attention as conflicts, lost table cells and missing regions.
	var reason string
	switch reasons := item["reasons"].(type) {
	case []string:
		if len(reasons) == 1 {
			reason = reasons[0]
		}
	case []any:
		if len(reasons) == 1 {
			reason, _ = reasons[0].(string)
		}
	}
	switch reason {
	case "unverified_text_layer":
		return 2
	case "footer_only":
		return 3
	}
	return 1
}

func (o adminOps) discover(ctx context.Context, p corpusPipeline, after string) (any, error) {
	if after != "" && !validDocumentID(after) {
		return nil, errOperation
	}
	query := func(body map[string]any) ([]map[string]any, error) {
		var headers http.Header
		if body["hierarchy"] != nil {
			headers = http.Header{"Prefer": {"retained-snapshot"}}
		}
		raw, e := corpusRequestHeaders(ctx, o.client, "POST", o.collection.tableURL+"/query", body, headers, nil)
		var batch struct {
			Errors    json.RawMessage
			Responses []struct {
				Status   int
				Snapshot string `json:"remote_snapshot"`
				Live     bool   `json:"live_read"`
				Errors   json.RawMessage
				Error    json.RawMessage
				Hits     struct{ Hits []map[string]any }
			}
		}
		if e != nil {
			return nil, e
		}
		if json.Unmarshal(raw, &batch) != nil || hasQueryErrors(batch.Errors) || len(batch.Responses) != 1 {
			return nil, errors.New("incomplete inventory")
		}
		res := batch.Responses[0]
		if res.Status == http.StatusRequestEntityTooLarge {
			return nil, errCorpusResponseTooLarge
		}
		if res.Status != 200 || hasQueryErrors(res.Errors) || hasQueryErrors(res.Error) || res.Hits.Hits == nil {
			return nil, errors.New("incomplete inventory")
		}
		if body["hierarchy"] != nil {
			limit := body["limit"].(int)
			pinned, _ := body["remote_snapshot"].(string)
			if unitSnapshotChanged(pinned, res.Snapshot, res.Live, body["search_after"] != nil || len(res.Hits.Hits) == limit) {
				return nil, errors.New("inventory snapshot changed")
			}
			if res.Snapshot != "" {
				body["remote_snapshot"] = res.Snapshot
			}
		}
		return res.Hits.Hits, nil
	}
	body := map[string]any{"query": map[string]any{"match_all": map[string]any{}}, "fields": []string{"version", "metadata.page_start"}, "limit": 4, "order_by": []any{map[string]string{"field": "_id"}}}
	if after != "" {
		body["search_after"] = []string{after}
	}
	docs, e := query(body)
	if e != nil {
		return nil, e
	}
	items := []any{}
	cursor := ""
	counts := map[string]int{}
	for _, doc := range docs {
		id, _ := doc["_id"].(string)
		if !validDocumentID(id) || id <= after || id <= cursor {
			return nil, errOperation
		}
		cursor = id
		src := object(doc["_source"])
		first, _ := object(src["metadata"])["page_start"].(float64)
		children := map[string]any{"hierarchy": map[string]any{"children": map[string]any{"level": "unit", "artifact": p.units, "parent": map[string]string{"level": "source", "id": id}}}, "fields": []string{"provenance.page_number", "provenance.tasks", "provenance.extraction_status", "provenance.quality", "provenance.extraction_warning", "provenance.method", "provenance.ocr_attempted", "provenance.reader_model", "provenance.ocr_recovery", "provenance.ocr_output_quality"}, "order_by": []any{map[string]string{"field": "_hierarchy.position"}}, "limit": 100}
		if p.units == correctedUnits {
			children["fields"] = append(children["fields"].([]string), "provenance.ocr_used", "provenance.native_text_diagnostics", "provenance.ocr_trigger_reasons", "provenance.source_sha256")
		}
		units, e := inventoryUnits(children, p.units == correctedUnits, query)
		if publicationFailed(e) {
			counts["publication_failed"]++
			items = append(items, map[string]any{"id": id, "status": "publication_failed"})
			continue
		}
		if e != nil {
			return nil, e
		}
		// A full window may also be the final one. Probe just the next ID
		// using the server's position cursor within the 100-unit limit.
		if len(units) == 100 {
			children["limit"] = 1
			children["fields"] = []string{}
			more, err := query(children)
			if err != nil {
				return nil, err
			}
			if len(more) != 0 {
				counts["partial_inventory"]++
				items = append(items, map[string]any{"id": id, "status": "partial_inventory"})
			}
		}
		if len(units) == 0 {
			counts["missing"]++
			items = append(items, map[string]any{"id": id, "status": "missing"})
		}
		for _, u := range units {
			prov := object(object(u["_source"])["provenance"])
			quality := object(prov["quality"])
			state, _ := quality["status"].(string)
			if state == "" || quality["version"] != float64(1) {
				state = "unknown"
			}
			partial := prov["extraction_status"] == "failed_ocr" || object(prov["tasks"])["ocr"] == "partial"
			counts[state]++
			if !partial && (state == "accepted" || state == "recovered") {
				continue
			}
			page, _ := prov["page_number"].(float64)
			if page < 1 {
				continue
			}
			items = append(items, map[string]any{"id": id, "page": int(page) + max(0, int(first)-1), "version": src["version"], "tasks": prov["tasks"], "failed_ocr": prov["extraction_status"] == "failed_ocr", "partial": partial, "status": state, "reasons": quality["reasons"], "warning": prov["extraction_warning"], "recovery_interruption": discoveredInterruption(prov), "reader_model": prov["reader_model"], "recovery": prov["ocr_recovery"], "review_crop": prov["review_crop"]})
		}
	}
	slices.SortStableFunc(items, func(a, b any) int { return reviewPriority(object(a)) - reviewPriority(object(b)) })
	if len(docs) < 4 {
		cursor = ""
	}
	return map[string]any{"items": items, "cursor": cursor, "counts": counts, "records": len(docs), "collection": o.collection.ID}, nil
}
