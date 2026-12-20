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
	"flag"
	"fmt"
	"path/filepath"

	"github.com/antflydb/antfly/go/pkg/sources"
)

// Grep consumes the same native extraction units as the explorer. Semantic
// chunks remain explicitly selectable; overlap never duplicates default hits.
func grepCmd(args []string) error {
	f := flag.NewFlagSet("grep", flag.ContinueOnError)
	visual := f.String("with-captions", "", "Combine this PDF binding with a pinned captions_<version> pipeline")
	suffix := f.String("pipeline", "", "Versioned artifacts and physical indexes")
	state := f.String("state", "./grepstein-corpus", "Prepared/published state")
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API")
	table := f.String("table", "", "Required with --pipeline. Native artifact table")
	if err := f.Parse(args); err != nil {
		return err
	}
	if err := validatePublication(*state); err != nil {
		return err
	}
	var cfg corpusConfig
	if err := readCorpusJSON(filepath.Join(*state, "sources.json"), &cfg); err != nil {
		return err
	}
	profile, err := processingProfile(cfg.Profile)
	if err != nil {
		return err
	}
	pipeline, err := publicationPipeline(*endpoint, table, *suffix, *state)
	if err != nil {
		return err
	}
	config := nativePipelineGrepConfig(*endpoint, *table, profile, pipeline)
	output := filepath.Join(*state, "grep.json")
	if pipeline != originalPipeline {
		output = filepath.Join(*state, "grep-"+*suffix+".json")
	}
	if *visual != "" {
		cap, err := selectPipeline(*visual)
		if err != nil || !cap.visual() || profile.Name != "pdf" || pipeline.visual() {
			return fmt.Errorf("--with-captions requires a PDF text pipeline, and captions_<version>")
		}
		extra := nativePipelineGrepConfig(*endpoint, *table, captionProfile(), cap)
		binding := extra["tables"].([]any)[0].(map[string]any)
		binding["name"] = "visual"
		config["tables"] = append(config["tables"].([]any), binding)
		output = filepath.Join(*state, "grep-combined-"+*suffix+"-"+*visual+".json")
	}
	if err := atomicCorpusJSON(output, config); err != nil {
		return err
	}
	fmt.Printf("Native artifact binding: %s\nSearch with grepaf --table-config %s PATTERN\n", output, output)
	return nil
}
func nativeGrepConfig(endpoint, table string) map[string]any {
	profile, _ := processingProfile("pdf")
	return nativeGrepConfigForProfile(endpoint, table, profile)
}
func nativeGrepConfigForProfile(endpoint, table string, profile corpusProfile) map[string]any {
	return nativePipelineGrepConfig(endpoint, table, profile, originalPipeline)
}
func captionProfile() corpusProfile {
	p, _ := processingProfile("pdf")
	p.Name = "captions"
	p.Purpose = "caption"
	return p
}

func nativePipelineGrepConfig(endpoint, table string, profile corpusProfile, pipeline corpusPipeline) map[string]any {
	if pipeline.visual() {
		profile = captionProfile()
	}
	bindingName := "grepstein"
	name := "extracted"
	if profile.Name != "pdf" {
		name = "transcript"
		if profile.Name == "captions" {
			name = "captions"
		}
		if profile.Name == "images" {
			name = "grounded"
		}
		bindingName = table
	}
	fields := sources.DocumentFields{URI: "original_url", Path: "filename", Revision: "version", IndexedAt: "indexed_at", Permissions: "permissions", Metadata: "metadata"}
	type grepStream struct {
		sources.SearchStream
		LocationProjection []string `json:"location_projection,omitempty"`
	}
	units := grepStream{SearchStream: sources.SearchStream{Name: name, Artifact: pipeline.units, Index: pipeline.pages, Field: "text", Purpose: profile.Purpose, Generated: profile.Name == "images" || profile.Name == "captions", Default: true, Boundary: "unit", LocationField: "provenance"}}
	if profile.Name == "pdf" {
		units.LocationProjection = []string{"page_number", "page_label", "page_bbox", "page_rotation", "char_start", "char_end"}
	}
	if profile.Name == "captions" {
		units.LocationProjection = []string{"page_number", "page_label", "page_bbox", "page_rotation", "char_start", "char_end", "text_regions", "reader_model", "reader_revision", "method"}
	}
	chunks := sources.SearchStream{Name: "chunks", Artifact: pipeline.chunks, Index: pipeline.text, Field: "text", Purpose: "semantic-chunks", Generated: profile.Name == "images" || profile.Name == "captions", Boundary: "unit", LocationField: "provenance"}
	return map[string]any{
		"version": 1, "endpoint": endpoint, "principals": []string{"user:self"},
		"tables": []any{map[string]any{
			"name": bindingName, "table": table, "fields": fields,
			"streams": []grepStream{units, {SearchStream: chunks}},
		}},
	}
}
