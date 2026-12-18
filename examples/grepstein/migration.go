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
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Keep the serving alias separate from the physical names used to qualify
// each candidate. An operator can switch the alias back during rollback.
type corpusPipeline struct{ units, chunks, text, pages string }

var readerReference = regexp.MustCompile(`^(?:hf:)?([a-zA-Z0-9_.-]+)/([a-zA-Z0-9_.-]+)(?::[a-zA-Z0-9_.:-]+)?@(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})$`)

// Match the server's immutableAntflyModel registry reference rules.
func pinnedReader(model string) bool {
	m := readerReference.FindStringSubmatch(model)
	return m != nil && m[1] != "." && m[1] != ".." && m[2] != "." && m[2] != ".."
}

var originalPipeline = corpusPipeline{corpusUnits, corpusChunks, corpusTextIndex, corpusUnitsIndex}

func selectPipeline(suffix string) (corpusPipeline, error) {
	if suffix == "" || suffix == "v1" {
		return originalPipeline, nil
	}
	if !regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`).MatchString(suffix) {
		return corpusPipeline{}, fmt.Errorf("invalid pipeline suffix %q", suffix)
	}
	return corpusPipeline{"document_units_" + suffix, "document_chunks_" + suffix, corpusTextIndex + "_" + suffix, corpusUnitsIndex + "_" + suffix}, nil
}

func migrateCmd(args []string) error {
	return runMigration(args, os.Stdout)
}
func runMigration(args []string, output io.Writer) error {
	return migratePipeline(args, output, false)
}

func migratePipeline(args []string, output io.Writer, sealed bool) error {
	report := json.NewEncoder(output)
	report.SetIndent("", "  ")
	f := flag.NewFlagSet("migrate", flag.ContinueOnError)
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API root")
	table := f.String("table", "", "Required PDF table from the serving collection")
	suffix := f.String("pipeline", "", "Required physical pipeline suffix")
	action := f.String("action", "plan", "plan, stage, start, advance, status, cancel, attach, validate, promote or restore")
	state := f.String("state", "./grepstein-corpus", "Sealed publication for coverage checks")
	reader := f.String("reader-config", "", "Primary reader configuration")
	recovery := f.String("recovery-model", "", "Pinned alternate OCR reader")
	connection := f.String("source-connection", "", "Source connection")
	inference := f.String("inference-url", "", "Inference endpoint")
	secret := f.String("inference-secret", "", "Server secret reference name")
	limit := f.Int("batch-size", 25, "Records per shard and advance")
	job := f.Uint64("job", 0, "Existing reprocess job ID")
	from := f.String("from-key", "", "Exclusive lower bound")
	to := f.String("to-key", "", "Inclusive upper bound")
	alias := f.String("alias", "document_search", "Serving index alias")
	expected := f.String("expected-index", "", "Exact previous target, empty for first creation")
	key := f.String("idempotency-key", "", "Unique promotion request identifier")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *suffix == "" || *table == "" {
		return fmt.Errorf("provide --pipeline and --table without positional arguments")
	}
	var errFlag error
	f.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "batch-size", "from-key", "to-key":
			if *action != "start" {
				errFlag = fmt.Errorf("--%s only applies to start", option.Name)
			}
		case "job":
			if *action != "advance" && *action != "cancel" && *action != "status" {
				errFlag = fmt.Errorf("--job requires advance, status or cancel")
			}
		}
	})
	if errFlag != nil {
		return errFlag
	}
	target, err := pipelineTarget(*endpoint, *table)
	if err != nil {
		return err
	}
	if !validExplorerIndex(*alias) || *alias == corpusTextIndex {
		return fmt.Errorf("invalid serving alias")
	}
	if target.TextIndex != "" && target.TextIndex != corpusTextIndex && target.TextIndex != *alias {
		return fmt.Errorf("configured PDF text index %q differs from alias %q", target.TextIndex, *alias)
	}
	if *action == "promote" && os.Getenv("GREPSTEIN_COLLECTIONS") != "" && target.TextIndex != *alias {
		return fmt.Errorf("configure PDF text_index %q before promoting", *alias)
	}
	p, err := selectPipeline(*suffix)
	if err != nil {
		return err
	}
	if *action == "plan" {
		return report.Encode(map[string]string{"table": *table, "units": p.units, "chunks": p.chunks, "text": p.text, "pages": p.pages, "alias": *alias})
	}
	if p == originalPipeline && *action != "restore" {
		return fmt.Errorf("use restore for the original v1 pipeline")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	client := &http.Client{Timeout: 5 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if os.Getenv("GREPSTEIN_PRIVATE_NETWORK") == "true" {
		if !strings.HasPrefix(*endpoint, "https://") {
			return fmt.Errorf("private CloudAF requires HTTPS")
		}
		client.Transport = privateTransport()
	}

	base := target.tableURL
	request := func(method, path string, body any) (json.RawMessage, error) {
		return corpusRequestWithContext(ctx, client, method, base+path, body)
	}
	inventory := func() (map[string]pipelineArtifact, error) {
		raw, e := request("GET", "/artifacts", nil)
		if e != nil {
			return nil, e
		}
		var catalog struct{ Artifacts []pipelineArtifact }
		if e = json.Unmarshal(raw, &catalog); e != nil {
			return nil, e
		}
		if catalog.Artifacts == nil {
			return nil, fmt.Errorf("missing artifact inventory")
		}
		byName := make(map[string]pipelineArtifact, len(catalog.Artifacts))
		for _, a := range catalog.Artifacts {
			byName[a.Name] = a
		}
		return byName, nil
	}
	if *action == "start" || *action == "advance" || *action == "attach" || *action == "promote" || *action == "validate" {
		if *action == "advance" && *job == 0 {
			return fmt.Errorf("advance requires --job")
		}
		if *action == "start" && (*limit < 1 || *limit > 1000 || (*to != "" && *from >= *to)) {
			return fmt.Errorf("start requires an ordered key range and batch-size 1..1000")
		}
		catalog, e := inventory()
		if e != nil {
			return e
		}
		if catalog[p.units].Kind != "asset" || catalog[p.chunks].Kind != "chunk" || catalog[p.chunks].Source != p.units {
			return fmt.Errorf("expected %s to consume %s", p.chunks, p.units)
		}
	}
	jobs := "/artifacts/" + p.units + "/reprocess-jobs"
	var result json.RawMessage
	switch *action {
	case "stage":
		if *reader == "" || *recovery == "" {
			return fmt.Errorf("stage requires --reader-config and --recovery-model")
		}
		indexes, e := corpusIndexes("", "", *inference, *reader, false, false, corpusIndexOptions{InferenceSecret: *secret, SourceConnection: *connection, RecoveryModel: *recovery})
		if e != nil {
			return e
		}
		defs := indexes[corpusTextIndex].(map[string]any)["enrichments"].([]any)
		units, chunks := defs[0].(map[string]any), defs[1].(map[string]any)
		delete(units, "name")
		delete(chunks, "name")
		chunks["source_artifact_name"] = p.units
		catalog, e := inventory()
		if e != nil {
			return e
		}
		for _, name := range []string{p.units, p.chunks} {
			if _, exists := catalog[name]; exists {
				return fmt.Errorf("artifact %s already exists, inspect the existing stage before continuing", name)
			}
		}
		create := func(name string, definition any) error {
			_, err := corpusRequestHeaders(ctx, client, http.MethodPut, base+"/artifacts/"+name+"/enrichment", definition, http.Header{"If-None-Match": {"*"}}, nil)
			return err
		}
		if e = create(p.units, units); e != nil {
			return e
		}
		if e = create(p.chunks, chunks); e != nil {
			return fmt.Errorf("registered %s but failed to register %s: %w", p.units, p.chunks, e)
		}
		return report.Encode(map[string]string{"units": p.units, "chunks": p.chunks})
	case "start":
		result, err = request("POST", jobs, map[string]any{"advance": false, "selection": "incomplete", "limit": *limit, "from_key": *from, "to_key": *to})
	case "advance", "status", "cancel":
		if *job == 0 {
			return fmt.Errorf("provide --job")
		}
		path := fmt.Sprintf("%s/%d", jobs, *job)
		if *action == "status" {
			result, err = request("GET", path, nil)
		} else {
			result, err = request("POST", path+"/"+*action, map[string]any{})
		}
	case "attach", "promote", "restore", "validate":
		restore := *action == "restore"
		if restore && p != originalPipeline {
			return fmt.Errorf("restore is reserved for the original v1 index")
		}
		if *action != "attach" && *action != "validate" && (*key == "" || len(*key) > 256) {
			return fmt.Errorf("alias change needs --alias and --idempotency-key")
		}
		var q extractionQualification
		if !restore {
			if !sealed {
				unlock, e := corpusLock(*state)
				if e != nil {
					return e
				}
				defer unlock()
			}
			// A successfully qualified pilot manifest may cover only a subset
			// of the live table. Fail closed on additional or unobserved rows.
			tableInfo, e := request("GET", "", nil)
			if e != nil {
				return e
			}
			sourceIndex, e := migrationSourceIndex(tableInfo)
			if e != nil {
				return e
			}
			raw, e := request("GET", "/indexes/"+sourceIndex, nil)
			if e != nil {
				return e
			}
			var inventory struct {
				Status struct {
					Count int `json:"doc_count"`
				}
			}
			if e = json.Unmarshal(raw, &inventory); e != nil {
				return e
			}
			var receipt struct {
				Records int `json:"records"`
			}
			if e = readCorpusJSON(filepath.Join(*state, "publication.json"), &receipt); e != nil {
				return e
			}
			ready, e := indexComplete(raw)
			if e != nil {
				return e
			}
			if !ready || inventory.Status.Count != receipt.Records {
				return fmt.Errorf("expected a complete source index with %d records, observed %d (ready=%t). Use a sealed source-only table for migration", receipt.Records, inventory.Status.Count, ready)
			}

			// Reject a pending or misbound target before scanning every source.
			// Recheck after the scan in case publication changed during qualification.
			q, e = qualifyPipeline(ctx, client, base, *state, 4, p, *action == "promote" || *action == "validate")
			if e != nil {
				return e
			}
			if !q.Complete || q.Records != receipt.Records || q.Profile != "pdf" {
				return fmt.Errorf("expected a qualified PDF publication")
			}

		}
		for _, target := range []struct{ name, artifact string }{{p.pages, p.units}, {p.text, p.chunks}} {
			// The hosted adapter follows this alias for both native streams.
			// Local bootstraps can still create a text-only v1 alias.
			if !sealed && p == originalPipeline && target.name == p.pages {
				continue
			}
			path := "/indexes/" + target.name
			raw, e := request("GET", path, nil)
			var httpErr *corpusHTTPError
			if *action == "attach" && errors.As(e, &httpErr) && httpErr.StatusCode == 404 {
				_, e = request("POST", path, map[string]any{"type": "full_text", "field": "text", "sources": []any{map[string]string{"artifact": target.artifact}}})
				if e != nil {
					return e
				}
				continue
			}
			if e != nil {
				return e
			}
			if !pipelineTextIndex(raw, target.artifact) {
				return fmt.Errorf("unexpected source for %s", target.name)
			}
			if *action == "promote" || *action == "validate" || sealed && restore {
				ready, e := indexComplete(raw)
				if e != nil {
					return e
				}
				if !ready {
					return fmt.Errorf("%s has not reached complete coverage", target.name)
				}
			}
		}
		if *action == "attach" || *action == "validate" {
			return report.Encode(q)
		}
		require := "complete"
		if restore && !sealed {
			require = "queryable"
		}
		body := map[string]any{"index": p.text, "require": require, "idempotency_key": *key}
		if *expected != "" {
			body["expected_index"] = *expected
		}
		path := "/index-aliases/" + *alias
		result, err = request("PUT", path, body)
		if err != nil {
			return err
		}
		// A replay returns the original receipt, even after a later rollback.
		current, e := request("GET", path, nil)
		if e != nil {
			return fmt.Errorf("alias change acknowledged but current binding unverified: %w", e)
		}
		var binding struct {
			Index string
			Key   string `json:"idempotency_key"`
		}
		if e = json.Unmarshal(current, &binding); e != nil {
			return e
		}
		if binding.Index != p.text || binding.Key != *key {
			return fmt.Errorf("alias change superseded, %s currently points at %q", *alias, binding.Index)
		}
		result = current
	default:
		return fmt.Errorf("unknown migration action %q", *action)
	}
	if err != nil {
		return err
	}
	return report.Encode(result)
}

type pipelineArtifact struct {
	Name, Kind string
	Source     string `json:"source_artifact_name"`
}

// Versioned PDF workflows must never fall back to a historical table name.
func pipelineTarget(endpoint, table string) (explorerCollection, error) {
	cs, err := parseExplorerCollections(endpoint, table, os.Getenv("GREPSTEIN_COLLECTIONS"))
	if err != nil {
		return explorerCollection{}, err
	}
	for _, c := range cs {
		if c.Table == table && c.Profile == "pdf" {
			return c, nil
		}
	}
	return explorerCollection{}, fmt.Errorf("table %q is not a configured PDF collection", table)
}

func pipelineForTable(endpoint string, table *string, suffix string) (corpusPipeline, error) {
	if suffix == "" {
		if *table == "" {
			*table = "grepstein_corpus"
		}
	} else {
		if *table == "" {
			return corpusPipeline{}, fmt.Errorf("--pipeline requires an explicit --table")
		}
		if _, err := pipelineTarget(endpoint, *table); err != nil {
			return corpusPipeline{}, err
		}
	}
	return selectPipeline(suffix)
}

// A supplied suffix selects a PDF collection, including an explicit v1.
func publicationPipeline(endpoint string, table *string, suffix, state string) (corpusPipeline, error) {
	pipeline, err := pipelineForTable(endpoint, table, suffix)
	if err != nil || suffix == "" {
		return pipeline, err
	}
	var cfg corpusConfig
	if err := readCorpusJSON(filepath.Join(state, "sources.json"), &cfg); err != nil {
		return corpusPipeline{}, err
	}
	profile, err := processingProfile(cfg.Profile)
	if err != nil {
		return corpusPipeline{}, err
	}
	if profile.Evidence != pdfPageEvidence {
		return corpusPipeline{}, fmt.Errorf("--pipeline requires a PDF publication")
	}
	return pipeline, nil
}

// Existing tables may have a different generation of the built-in document
// index. Never use an artifact index count as evidence of source coverage.
func migrationSourceIndex(raw []byte) (string, error) {
	var table struct {
		Indexes map[string]struct {
			Type         string
			Sources      []json.RawMessage
			ArtifactName string `json:"artifact_name"`
		}
	}
	if err := json.Unmarshal(raw, &table); err != nil {
		return "", err
	}
	versioned := regexp.MustCompile(`^full_text_index_v[0-9]+$`)
	var selected string
	for name, idx := range table.Indexes {
		if !versioned.MatchString(name) || idx.Type != "full_text" || len(idx.Sources) != 0 || idx.ArtifactName != "" {
			continue
		}
		if selected != "" {
			return "", fmt.Errorf("ambiguous document indexes, verify the source inventory before migrating")
		}
		selected = name
	}
	if selected == "" {
		return "", fmt.Errorf("no versioned document index for source coverage")
	}
	return selected, nil
}

func pipelineTextIndex(raw []byte, artifact string) bool {
	var idx struct {
		Config struct {
			Type, Field string
			Sources     []struct{ Artifact, Field string }
		}
	}
	if json.Unmarshal(raw, &idx) != nil || idx.Config.Type != "full_text" || len(idx.Config.Sources) != 1 {
		return false
	}
	source := idx.Config.Sources[0]
	return source.Artifact == artifact && (source.Field == "text" || idx.Config.Field == "text") && (source.Field == "" || source.Field == "text") && (idx.Config.Field == "" || idx.Config.Field == "text")
}
