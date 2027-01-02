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
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"golang.org/x/oauth2/google"
)

// A feed is specific to a deployment and distinct from the archive of
// publications. Only an explicit enqueue makes a publication discoverable.
var feedName = regexp.MustCompile("^[a-z0-9][a-z0-9_-]{0,62}$")
var feedID = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9:_.-]{0,511}$")
var feedHash = regexp.MustCompile("^[a-f0-9]{64}$")

type cloudAppendOptions struct {
	Feed, Connection, Table, TableID, Bucket, Artifact string
	MaxPages                                           int
}

func (o cloudAppendOptions) plan(definitions []byte) (cloudSourceJob, error) {
	var list struct {
		Artifacts []map[string]any `json:"artifacts"`
	}
	decoder := json.NewDecoder(bytes.NewReader(definitions))
	decoder.UseNumber()
	if !json.Valid(definitions) || decoder.Decode(&list) != nil {
		return cloudSourceJob{}, fmt.Errorf("invalid artifact definitions")
	}
	for _, def := range list.Artifacts {
		policy, _ := def["ocr_policy"].(map[string]any)
		if len(policy) == 0 || def["name"] != o.Artifact || def["kind"] != "asset" || def["field"] != "url" {
			continue
		}
		canonical, err := json.Marshal(def)
		if err != nil {
			return cloudSourceJob{}, err
		}
		job := cloudSourceJob{
			Name: "grepstein-" + o.Feed, ProviderAuthID: o.Connection, TargetTable: o.Table, Mode: "unstructured",
			RunPolicy: "scheduled", ScheduleInterval: 300,
			SourceConfig: map[string]any{"bucket": o.Bucket, "prefix": "objects/sha256/feeds/" + o.Feed + "/", "append_manifest": map[string]any{
				"object_prefix": "objects/sha256/", "table_id": o.TableID, "artifact": o.Artifact,
				"artifact_sha256": fmt.Sprintf("%x", sha256.Sum256(canonical)), "max_pages": o.MaxPages,
			}},
		}
		if !validCloudAppend(job) {
			return cloudSourceJob{}, fmt.Errorf("invalid feed, connection, table, artifact or page bound")
		}
		return job, nil
	}
	return cloudSourceJob{}, fmt.Errorf("missing native URL artifact %q", o.Artifact)
}

func validCloudAppend(j cloudSourceJob) bool {
	feed := strings.TrimPrefix(j.Name, "grepstein-")
	bucket, _ := j.SourceConfig["bucket"].(string)
	cfg, ok := j.SourceConfig["append_manifest"].(map[string]any)
	if !ok {
		return false
	}
	num, ok := corpusMetadataNumber(cfg["max_pages"])
	if n, isInt := cfg["max_pages"].(int); isInt {
		num, ok = float64(n), true
	}
	artifact, _ := cfg["artifact"].(string)
	digest, _ := cfg["artifact_sha256"].(string)
	tableID, _ := cfg["table_id"].(string)
	return j.Mode == "unstructured" && j.RunPolicy == "scheduled" && j.ScheduleInterval == 300 && feedName.MatchString(feed) &&
		j.Name == "grepstein-"+feed && j.ProviderAuthID != "" && feedID.MatchString(j.TargetTable) && feedID.MatchString(tableID) && feedID.MatchString(artifact) &&
		bucket != "" && !strings.ContainsAny(bucket, "/%?#:@\\ \t\r\n") && len(j.SourceConfig) == 3 && j.SourceConfig["prefix"] == "objects/sha256/feeds/"+feed+"/" && len(cfg) == 5 &&
		cfg["object_prefix"] == "objects/sha256/" && feedHash.MatchString(digest) && ok && num >= 1 && num <= 2000 && float64(int(num)) == num
}

func (o cloudAppendOptions) checkFeed(data []byte, accepted ...string) error {
	if len(data) > 8<<20 {
		return fmt.Errorf("manifest exceeds 8 MiB")
	}
	pages := 0
	seen, identities := map[string]string{}, map[string]string{}
	for _, line := range bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n")) {
		var rec corpusRecord
		d := json.NewDecoder(bytes.NewReader(line))
		d.UseNumber()
		d.DisallowUnknownFields()
		if len(line) >= 128<<10 || !json.Valid(line) || d.Decode(&rec) != nil || !feedID.MatchString(rec.ID) || seen[rec.ID] != "" || len(seen) >= 1000 {
			return fmt.Errorf("invalid, oversized or duplicate manifest row")
		}

		doc := rec.Document
		for k, v := range doc {
			switch k {
			case "url", "original_url", "version", "filename", "title", "mime_type":
				if _, ok := v.(string); !ok {
					return fmt.Errorf("invalid field %q", k)
				}
			case "metadata":
			default:
				return fmt.Errorf("unsupported Cloud document field %q", k)
			}
		}
		meta, _ := doc["metadata"].(map[string]any)
		start, _ := meta["page_start"].(json.Number)
		end, _ := meta["page_end"].(json.Number)
		first, f := start.Int64()
		last, l := end.Int64()
		if doc["mime_type"] != "application/pdf" || f != nil || l != nil || first < 1 || last < first || last > 1<<31 {
			return fmt.Errorf("invalid PDF window")
		}
		pages += int(last-first) + 1
		if pages > o.MaxPages {
			return fmt.Errorf("manifest exceeds %d pages, split before handoff", o.MaxPages)
		}
		check := func(raw, version any) bool {
			v, _ := version.(string)
			digest, gen, _ := strings.Cut(v, ":")
			return feedHash.MatchString(digest) && validGCSGeneration(gen) && raw == "gs://"+o.Bucket+"/objects/sha256/"+digest+".pdf?generation="+gen
		}
		if !check(doc["url"], doc["version"]) || !check(doc["original_url"], meta["original_version"]) {
			return fmt.Errorf("invalid or out-of-scope PDF for %s", rec.ID)
		}
		key, err := corpusSourceIdentity(doc)
		if err != nil || identities[key] != "" {
			return fmt.Errorf("duplicate or ambiguous content for %s", rec.ID)
		}
		identities[key] = rec.ID
		seen[rec.ID], err = corpusDocumentDigest(doc)
		if err != nil {
			return err
		}
	}
	for _, state := range accepted {
		if err := walkCorpusPublication(state, func(r corpusRecord) error {
			if r.Document["mime_type"] != "application/pdf" {
				return nil
			}
			id, err := corpusSourceIdentity(r.Document)
			if err != nil {
				return err
			}
			if prior := identities[id]; prior != "" && prior != r.ID {
				return fmt.Errorf("already published as %s, retain this canonical ID", r.ID)
			}
			if want := seen[r.ID]; want != "" {
				got, err := corpusDocumentDigest(r.Document)
				if err != nil || want != got {
					return fmt.Errorf("conflicting source row for %s", r.ID)
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func cloudAppendCmd(args []string) error {
	var o cloudAppendOptions
	f := flag.NewFlagSet("cloud-append", flag.ContinueOnError)
	state := f.String("state", "./grepstein-corpus", "Sealed PDF batch")
	artifacts := f.String("artifacts", "", "Saved GET /tables/{table}/artifacts response")
	f.StringVar(&o.Feed, "feed", "", "Dedicated private feed name")
	f.StringVar(&o.Bucket, "bucket", "", "Private bucket holding the prepared objects")
	f.StringVar(&o.Connection, "connection", "", "Cloud GCS connection ID")
	f.StringVar(&o.Table, "table", "", "Existing table")
	f.StringVar(&o.TableID, "table-id", "", "Expected native table ID")
	f.StringVar(&o.Artifact, "artifact", corpusUnits, "Native document extraction artifact")
	f.IntVar(&o.MaxPages, "max-pages", 500, "Maximum pages per immutable manifest")
	var accepted StringSliceFlag
	f.Var(&accepted, "accepted-state", "Repeatable sealed state to check for duplicate sources under another ID")
	enqueue := f.Bool("enqueue", false, "Publish this batch to the feed after checking the saved plan")
	if err := f.Parse(args); err != nil {
		return err
	}
	unlock, err := corpusLock(*state)
	if err != nil {
		return err
	}
	defer unlock()
	defs, err := os.ReadFile(*artifacts)
	if err != nil {
		return err
	}
	job, err := o.plan(defs)
	if err != nil {
		return err
	}
	if stat, err := os.Stat(filepath.Join(*state, "published.ndjson")); err != nil {
		return err
	} else if stat.Size() > 8<<20 {
		return fmt.Errorf("manifest exceeds 8 MiB")
	}
	if err = validatePublication(*state); err != nil {
		return err
	}
	file, err := os.Open(filepath.Join(*state, "published.ndjson"))
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, (8<<20)+1))
	if err != nil {
		return err
	}
	bindings, err := acceptedBindings(accepted)
	if err != nil {
		return err
	}
	if err = o.checkFeed(data, accepted...); err != nil {
		return err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(data))
	var source struct {
		SHA string `json:"sha256"`
	}
	if err = readCorpusJSON(filepath.Join(*state, "publication.json"), &source); err != nil || hash != source.SHA {
		return fmt.Errorf("manifest changed during handoff")
	}
	plan := filepath.Join(*state, "cloud-append.json")
	binding := filepath.Join(*state, "cloud-append-plan.json")
	after, err := acceptedBindings(accepted)
	if err != nil || !slices.Equal(bindings, after) {
		return fmt.Errorf("accepted publication changed during review")
	}
	expected := recordPlanHash(job, hash, bindings...)
	if !*enqueue {
		if err = atomicCorpusJSON(plan, []cloudSourceJob{job}); err != nil {
			return err
		}
		return atomicCorpusJSON(binding, expected)
	}
	var prior string
	var jobs []cloudSourceJob
	if readCorpusJSON(binding, &prior) != nil || prior != expected || readCorpusJSON(plan, &jobs) != nil || len(jobs) != 1 || recordPlanHash(jobs[0], hash, bindings...) != expected {
		return fmt.Errorf("run without --enqueue first and review the unchanged plan")
	}
	client, err := google.DefaultClient(context.Background(), "https://www.googleapis.com/auth/devstorage.read_write")
	if err != nil {
		return err
	}
	client.Timeout = 2 * time.Minute
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	key := "objects/sha256/feeds/" + o.Feed + "/" + hash + ".ndjson"
	md := md5.Sum(data)
	object, err := putGCS(client, o.Bucket, key, "application/x-ndjson", bytes.NewReader(data), int64(len(data)), base64.StdEncoding.EncodeToString(md[:]))
	if err != nil {
		return err
	}
	return atomicCorpusJSON(filepath.Join(*state, "cloud-append-receipt.json"), map[string]string{"sha256": hash, "generation": object.Generation, "key": key, "plan": expected})
}

func recordPlanHash(job cloudSourceJob, hash string, accepted ...string) string {
	raw, _ := json.Marshal([]any{job, accepted})
	return fmt.Sprintf("%x", sha256.Sum256(append(raw, hash...)))
}

// Bind each accepted ledger by its sealed digest as well as its path. checkFeed
// verifies the publication itself, including the record count and content hash.
func acceptedBindings(states []string) ([]string, error) {
	var out []string
	for _, state := range states {
		var rec struct {
			SHA string `json:"sha256"`
		}
		if err := readCorpusJSON(filepath.Join(state, "publication.json"), &rec); err != nil {
			return nil, err
		}
		if !feedHash.MatchString(rec.SHA) {
			return nil, fmt.Errorf("invalid accepted publication digest")
		}
		out = append(out, state, rec.SHA)
	}
	return out, nil
}
