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

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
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

var antflyModelName = regexp.MustCompile("^[a-zA-Z0-9_.:-]+(?:/[a-zA-Z0-9_.:-]+)*$")

func validAntflyModel(model string) bool {
	if strings.Contains(model, "@") {
		return pinnedReader(model)
	}
	name := strings.TrimPrefix(model, "hf:")
	if len(model) > 256 || !antflyModelName.MatchString(name) || strings.Contains(name, "..") || strings.HasPrefix(name, "connections/") {
		return false
	}
	for _, part := range strings.Split(name, "/") {
		if part == "." || strings.HasPrefix(part, ":") || strings.HasSuffix(part, ":") || strings.Contains(part, "::") {
			return false
		}
	}
	return true
}

var errMigrationSourcePending = errors.New("source index publication pending")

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

func (p corpusPipeline) visual() bool { return strings.HasPrefix(p.units, "document_units_captions_") }
func visualPipeline(index string) (corpusPipeline, error) {
	p, err := selectPipeline(strings.TrimPrefix(index, corpusTextIndex+"_"))
	if err != nil || !p.visual() || p.text != index {
		return corpusPipeline{}, fmt.Errorf("captions require document_text_captions_<version>")
	}
	return p, nil
}

// Copy the selector as supplied, including any explicit revision. A later
// replacement of the OCR recipe cannot change this caption recipe.
func configureCaptions(units map[string]any, model, recovery, inference, secret, executor, format, providerName, revision string, tokens int) error {
	if tokens < 1 || tokens > 8192 {
		return fmt.Errorf("caption tokens must be in 1..8192")
	}
	config := units["producer"].(map[string]any)["config"].(map[string]any)
	reuse := model == "primary" || model == "recovery"
	if reuse && (providerName != "antfly" || (executor != "" && executor != "reader")) {
		return fmt.Errorf("primary and recovery refer to Antfly readers")
	}
	if model == "primary" {
		ocr, _ := config["ocr"].(map[string]any)
		reader, _ := ocr["reader"].(map[string]any)
		if reader["provider"] != "antfly" {
			return fmt.Errorf("primary requires an Antfly reader")
		}
		if reader["api_url"] != nil || reader["url"] != nil {
			if inference == "" {
				return fmt.Errorf("specify --inference-url to reuse a remote primary reader")
			}
			if err := validateCorpusInferenceEndpoint(reader, inference); err != nil {
				return err
			}
		}
		model, _ = reader["model"].(string)
	} else if model == "recovery" {
		model = recovery
	}
	if executor == "" {
		executor = "generator"
		if reuse {
			executor = "reader"
		}
	}
	if executor != "generator" && executor != "reader" {
		return fmt.Errorf("caption executor must be reader or generator")
	}
	if format != "" && format != "regions" && format != "page" && !(format == "grounding" && executor == "reader") {
		return fmt.Errorf("unsupported caption format for %s", executor)
	}
	if providerName == "antfly" {
		if revision != "" || !validAntflyModel(model) {
			return fmt.Errorf("provide an Antfly caption model or resolve primary/recovery")
		}
	} else {
		if inference != "" || secret != "" {
			return fmt.Errorf("Antfly inference routing options cannot be used with external providers")
		}
		if !validCaptionIdentity(providerName+"/"+model, revision) || model == "" {
			return fmt.Errorf("invalid external caption model or deployment revision")
		}
		// The server validates task capabilities and provider-specific settings.
		valid := oapi.GeneratorProvider(providerName).Valid()
		if executor == "reader" {
			valid = oapi.DocumentExtractionReaderConfigProvider(providerName).Valid()
		}
		if !valid || providerName == "apple" || providerName == "chatgpt" {
			return fmt.Errorf("unsupported caption %s provider %q", executor, providerName)
		}
	}
	provider := map[string]any{"model": model, "provider": providerName}
	if inference != "" {
		u, err := inferenceMLBaseURL(inference)
		if err != nil {
			return err
		}
		provider["api_url"] = u
		if secret != "" {
			provider["api_key"] = "${secret:" + secret + "}"
		}
	}
	// Older explicit prompt formats still round-trip through the original
	// producer contract. New deployments use the sibling recipe.
	render := map[string]any{"dpi": 150, "resolution": "model_input", "max_dimension": 1600, "max_pixels": 2000000}
	if executor == "reader" && format == "regions" {
		config["route_preset"] = "explicit_only"
		config["routes"] = []any{map[string]any{"extractor": map[string]any{"type": "pdf", "unit": "page"}}}
		config["ocr"] = map[string]any{"mode": "visual_descriptions", executor: provider, "render": render, "caption_format": format}
		if revision != "" {
			config["ocr"].(map[string]any)["caption_revision"] = revision
		}
		delete(config, "captioning")
	} else {
		delete(config, "ocr")
		delete(config, "routes")
		delete(config, "route_preset")
		granularity := "auto"
		if format == "page" {
			granularity = "page"
		} else if format != "" {
			granularity = "region"
		}
		cap := map[string]any{executor: provider, "render": render, "granularity": granularity}
		if revision != "" {
			cap["revision"] = revision
		}
		config["captioning"] = cap
	}
	units["execution"] = map[string]any{"batch_items": 1, "max_output_tokens_per_item": tokens}
	return nil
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
	coverage := f.String("coverage", "complete", "PDF publication policy (complete or available)")
	action := f.String("action", "plan", "plan, stage, start, advance, status, cancel, build, attach, validate, promote or restore")
	state := f.String("state", "./grepstein-corpus", "Sealed publication for coverage checks")
	caption := f.String("caption-model", "", "For captions_<version>, primary, recovery or model")
	executor := f.String("caption-executor", "", "reader or generator (direct models default to generator)")
	format := f.String("caption-format", "", "grounding, regions or page")
	provider := f.String("caption-provider", "antfly", "Caption provider")
	revision := f.String("caption-revision", "", "Optional external deployment revision")
	tokens := f.Int("caption-tokens", 1024, "Caption output budget per page")
	var options corpusIndexOptions
	reader := options.bindReaderFlags(f)
	preserve := f.String("preserve-from", "", "Explicitly retain v1 as a fallback during grounded migration")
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
		case "recovery-model":
			if *action != "stage" || !validAntflyModel(options.RecoveryModel) {
				errFlag = fmt.Errorf("--recovery-model requires stage and an Antfly reader")
			}
		case "grounding", "content-aware", "detector-model", "preserve-from":
			if *action != "stage" || strings.HasPrefix(*suffix, "captions_") {
				errFlag = fmt.Errorf("--%s requires a literal PDF stage", option.Name)
			} else if option.Name == "detector-model" && !validAntflyModel(options.DetectorModel) {
				errFlag = fmt.Errorf("--detector-model requires an Antfly detector")
			}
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
	if p.visual() && (*action == "promote" || *action == "restore") {
		return fmt.Errorf("caption pipelines cannot replace literal search")
	}
	available := *coverage == "available"
	if available && p.units == correctedUnits && *expected != "" && *expected != corpusTextIndex {
		return fmt.Errorf("available v3_preserved coverage requires --expected-index %s", corpusTextIndex)
	}
	if available && *action == "promote" && *expected == "" {
		return fmt.Errorf("partial promotion requires --expected-index for rollback")
	}
	if *coverage != "complete" && (!available || p.visual() || (*action != "attach" && *action != "validate" && *action != "promote")) {
		return fmt.Errorf("use --coverage available only for literal PDF attach, validate or promote")
	}
	if (*caption != "" || *tokens != 1024 || *executor != "" || *format != "" || *provider != "antfly" || *revision != "") && (!p.visual() || *action != "stage") {
		return fmt.Errorf("caption options require stage with --pipeline captions_<version>")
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
	var baseline corpusPipeline
	if !p.visual() && (*action == "promote" || (*action == "validate" && *expected != "")) {
		// On first creation compare to v1. The alias CAS still requires absence.
		baseline = originalPipeline
		if *expected != "" && *expected != corpusTextIndex {
			baseline, err = selectPipeline(strings.TrimPrefix(*expected, corpusTextIndex+"_"))
			if err != nil || baseline.text != *expected || baseline.visual() || baseline == p {
				return fmt.Errorf("--expected-index must name a different literal document index")
			}
		}
	}
	build := *action == "build"
	if build && (p.visual() || *alias == p.text || *alias == p.pages || *key != "" || *expected != "") {
		return fmt.Errorf("build only creates isolated literal indexes and cannot change a serving alias")
	}
	if build || *action == "start" || *action == "advance" || *action == "attach" || *action == "promote" || *action == "validate" {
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
		if baseline.units != "" {
			if catalog[baseline.units].Kind != "asset" || catalog[baseline.chunks].Kind != "chunk" || catalog[baseline.chunks].Source != baseline.units {
				return fmt.Errorf("cannot verify baseline producer %s", baseline.units)
			}
			raw, e := request("GET", "/indexes/"+baseline.text, nil)
			if e != nil {
				return e
			}
			if !pipelineTextIndex(raw, baseline.chunks) {
				return fmt.Errorf("unexpected source for baseline %s", baseline.text)
			}
		}
		if catalog[p.units].Kind != "asset" || catalog[p.chunks].Kind != "chunk" || catalog[p.chunks].Source != p.units {
			return fmt.Errorf("expected %s to consume %s", p.chunks, p.units)
		}
	}
	jobs := "/artifacts/" + p.units + "/reprocess-jobs"
	var result json.RawMessage
	switch *action {
	case "stage":
		if !p.visual() && *reader == "" {
			return fmt.Errorf("stage requires --reader-config")
		}
		var reference corpusPipeline
		if *preserve != "" {
			reference, err = selectPipeline(*preserve)
			if err != nil || reference != originalPipeline || reference == p || !options.Grounding {
				return fmt.Errorf("--preserve-from only supports v1 as a separate fallback with --grounding")
			}
		}
		var comparisons []string
		if p.units == correctedUnits {
			if !options.Grounding {
				return fmt.Errorf("v3_preserved requires --grounding")
			}
			// Neither frozen transcript is ground truth. Automatic retention
			// is opt-in, and only the serving generation is eligible.
			if reference.units == "" {
				comparisons = append(comparisons, corpusUnits)
			}
			comparisons = append(comparisons, secondaryUnits)
		}
		primary, alternate := *reader, options.RecoveryModel
		if p.visual() {
			options.RecoveryModel = ""
			if *caption != "primary" {
				primary = ""
			}
		}
		options.InferenceSecret, options.SourceConnection = *secret, *connection
		options.PreserveFrom, options.CompareWith = reference.units, comparisons
		options.RecoveryDetail = p.units == correctedUnits
		indexes, e := corpusIndexes("", "", *inference, primary, false, false, options)
		if e != nil {
			return e
		}
		defs := indexes[corpusTextIndex].(map[string]any)["enrichments"].([]any)
		units, chunks := defs[0].(map[string]any), defs[1].(map[string]any)
		if p.visual() {
			if e = configureCaptions(units, *caption, alternate, *inference, *secret, *executor, *format, *provider, *revision, *tokens); e != nil {
				return e
			}
		}
		delete(units, "name")
		delete(chunks, "name")
		chunks["source_artifact_name"] = p.units
		catalog, e := inventory()
		if e != nil {
			return e
		}
		for _, name := range comparisons {
			if catalog[name].Kind != "asset" {
				return fmt.Errorf("missing frozen comparison producer %s", name)
			}
		}
		if reference.units != "" && catalog[reference.units].Kind != "asset" {
			return fmt.Errorf("missing frozen literal producer %s", reference.units)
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
	case "build", "attach", "validate", "promote", "restore":
		restore := *action == "restore"
		if restore && p != originalPipeline {
			return fmt.Errorf("restore is reserved for the original v1 index")
		}
		if !build && *action != "attach" && *action != "validate" && (*key == "" || len(*key) > 256) {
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
			if !ready && inventory.Status.Count == receipt.Records {
				return fmt.Errorf("%w for %d records", errMigrationSourcePending, receipt.Records)
			}
			if inventory.Status.Count != receipt.Records {
				return fmt.Errorf("expected a complete source index with %d records, observed %d (ready=%t). Use a sealed source-only table for migration", receipt.Records, inventory.Status.Count, ready)
			}

			if build {
				// Index creation may overlap extraction. Proof of page
				// identity is still mandatory at validation and cutover.
				if _, e = publicationPipeline(*endpoint, table, *suffix, *state); e != nil {
					return e
				}
				if e = validatePublication(*state); e != nil {
					return e
				}
				binding, err := request("GET", "/index-aliases/"+*alias, nil)
				var current struct{ Index string }
				if err != nil {
					return fmt.Errorf("verify current alias before building: %w", err)
				}
				if json.Unmarshal(binding, &current) != nil || !validExplorerIndex(current.Index) || current.Index == p.text || current.Index == p.pages {
					return fmt.Errorf("expected a separate active serving index before building %s", p.text)
				}
			} else {
				// Reject a pending or misbound target before scanning every source.
				// Recheck after the scan in case publication changed during qualification.
				q, e = inspectPublication(ctx, client, base, *state, 4, p, *action == "promote" || *action == "validate", false, available, baseline.units)
				if e != nil {
					return e
				}
				expectedProfile := "pdf"
				if p.visual() {
					expectedProfile = "captions"
				}
				if (!q.Complete && !available) || q.Unverified != 0 || q.Records != receipt.Records || q.Profile != expectedProfile {
					return fmt.Errorf("expected a qualified PDF publication")
				}

			}
		}
		var missing []struct{ name, artifact string }
		for _, target := range []struct{ name, artifact string }{{p.pages, p.units}, {p.text, p.chunks}} {
			// The hosted adapter follows this alias for both native streams.
			// Local bootstraps can still create a text-only v1 alias.
			if !sealed && p == originalPipeline && target.name == p.pages {
				continue
			}
			path := "/indexes/" + target.name
			raw, e := request("GET", path, nil)
			var httpErr *corpusHTTPError
			if (build || *action == "attach") && errors.As(e, &httpErr) && httpErr.StatusCode == 404 {
				missing = append(missing, target)
				continue
			}
			if e != nil {
				return e
			}
			if !pipelineTextIndex(raw, target.artifact) {
				return fmt.Errorf("unexpected source for %s", target.name)
			}
			if *action == "promote" || *action == "validate" || sealed && restore {
				ready, e := indexReady(raw, available && !q.Complete)
				if e != nil {
					return e
				}
				if !ready {
					return fmt.Errorf("%s has not reached complete coverage", target.name)
				}
			}
		}
		// Check both bindings before issuing the first create. After
		// a partial failure the next run reuses compatible indexes.
		for _, target := range missing {
			if _, e := request("POST", "/indexes/"+target.name, map[string]any{"type": "full_text", "field": "text", "sources": []any{map[string]string{"artifact": target.artifact}}}); e != nil {
				return fmt.Errorf("create %s: %w", target.name, e)
			}
		}
		if build {
			return report.Encode(map[string]any{"pages": p.pages, "text": p.text, "created": len(missing), "qualified": false})
		}
		if *action == "attach" || *action == "validate" {
			return report.Encode(q)
		}
		require := "complete"
		if (restore && !sealed) || (available && !q.Complete) {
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

func validCaptionIdentity(model, revision string) bool {
	if model == "" || len(model) > 512 {
		return false
	}
	for i := range len(model) {
		if model[i] <= ' ' || model[i] == 0x7f || model[i] == '@' {
			return false
		}
	}
	if revision == "" {
		return true
	}
	// Only a pinned identity includes the separator in the byte budget.
	if (len(revision) != 40 && len(revision) != 64) || len(model)+1+len(revision) > 512 {
		return false
	}
	for _, c := range revision {
		if !strings.ContainsRune("0123456789abcdefABCDEF", c) {
			return false
		}
	}
	return true
}

func captionMethod(method any) bool {
	return method == "visual_description" || method == "visual_page_description"
}
