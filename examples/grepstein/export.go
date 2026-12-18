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
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
)

// A private, restartable spool. A unit file is committed only after the
// qualifier has rechecked the generation and the source binding.
type datasetUnit struct {
	ID         string  `json:"id"`
	Ordinal    int     `json:"ordinal"`
	Generation uint64  `json:"generation"`
	Page       int     `json:"page"`
	Text       string  `json:"text"`
	Model      string  `json:"model"`
	Revision   string  `json:"revision"`
	Quality    string  `json:"quality"`
	Verified   bool    `json:"verified"`
	Start      *uint64 `json:"start_ms"`
	End        *uint64 `json:"end_ms"`
	Timing     string  `json:"timing"`
	Correction string  `json:"correction"`
}
type recordExport struct {
	enc         *json.Encoder
	generation  uint64
	first       int
	corrections map[int]string
}
type exportReceipt struct {
	ID            string                  `json:"id"`
	Version       string                  `json:"version"`
	Original      string                  `json:"original"`
	Generation    uint64                  `json:"generation"`
	Digest        string                  `json:"digest"`
	Qualification extractionQualification `json:"qualification"`
}

func exportCmd(args []string) error {
	f := flag.NewFlagSet("export", flag.ContinueOnError)
	state := f.String("state", "", "sealed corpus directory")
	output := f.String("output", "", "private spool directory for one snapshot and collection")
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API")
	table := f.String("table", "", "published table")
	suffix := f.String("pipeline", "", "published pipeline suffix")
	workers := f.Int("concurrency", 4, "concurrent records (1–16)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *state == "" || *output == "" || !explorerTableName.MatchString(*table) || *workers < 1 || *workers > 16 {
		return errors.New("provide state, output, table and valid concurrency")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	unlock, err := corpusLock(*state)
	if err != nil {
		return err
	}
	defer unlock()
	if err = validatePublication(*state); err != nil {
		return err
	}
	var cfg corpusConfig
	if err = readCorpusJSON(filepath.Join(*state, "sources.json"), &cfg); err != nil {
		return err
	}
	profile, err := processingProfile(cfg.Profile)
	if err != nil {
		return err
	}
	p, err := publicationPipeline(*endpoint, table, *suffix, *state)
	if err != nil {
		return err
	}
	tableURL := strings.TrimRight(*endpoint, "/") + "/tables/" + *table
	client := &http.Client{Timeout: time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var pub struct {
		SHA256  string
		Records int
	}
	if err = readCorpusJSON(filepath.Join(*state, "publication.json"), &pub); err != nil {
		return err
	}
	// Never mix a resumed export with a different publication or producer.
	root := filepath.Join(*output, reviewHash([]byte(tableURL+"\n"+pub.SHA256+"\n"+p.units+"\n"+profile.Name)))
	if err = os.MkdirAll(root, 0700); err != nil {
		return err
	}
	release, err := corpusLock(root)
	if err != nil {
		return err
	}
	defer release()
	input, err := os.Open(filepath.Join(*state, "published.ndjson"))
	if err != nil {
		return err
	}
	defer input.Close()
	seal := sha256.New()
	scan := bufio.NewReader(io.TeeReader(input, seal))
	file, err := os.CreateTemp(root, ".inventory-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	hash := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(file, hash))
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(*workers)
	for work.Err() == nil {
		var record corpusRecord
		_, err = readCorpusLine(scan, &record)
		if errors.Is(err, io.EOF) {
			err = nil
			break
		}
		if err != nil {
			break
		}
		if !validDocumentID(record.ID) {
			err = errors.New("invalid public ID")
			break
		}
		key := reviewHash([]byte(record.ID))
		if err = enc.Encode(key); err != nil {
			break
		}
		group.Go(func() error {
			return exportRecord(work, client, tableURL, profile, p, record, filepath.Join(root, key))
		})
	}
	if e := group.Wait(); e != nil {
		return e
	}
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if fmt.Sprintf("%x", seal.Sum(nil)) != pub.SHA256 {
		return errors.New("publication changed")
	}
	for index, artifact := range map[string]string{p.text: p.chunks, p.pages: p.units} {
		raw, err := corpusRequestWithContext(ctx, client, "GET", tableURL+"/indexes/"+index, nil)
		if err != nil {
			return err
		}
		ready, err := indexComplete(raw)
		if err != nil || !ready || !pipelineTextIndex(raw, artifact) {
			return fmt.Errorf("unqualified index %s", index)
		}
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), filepath.Join(root, "inventory.jsonl")); err != nil {
		return err
	}
	if err = atomicCorpusJSON(filepath.Join(root, "complete.json"), map[string]any{"publication": pub.SHA256, "profile": profile.Name, "artifact": p.units, "records": pub.Records, "inventory": fmt.Sprintf("%x", hash.Sum(nil)), "at": time.Now().UTC()}); err != nil {
		return err
	}
	fmt.Println(root)
	return nil
}

func exportRecord(ctx context.Context, client *http.Client, tableURL string, profile corpusProfile, p corpusPipeline, record corpusRecord, path string) error {
	version, _ := record.Document["version"].(string)
	original, _ := record.Document["original_url"].(string)
	u, err := url.Parse(original)
	if err != nil || !validProcessingLocator(u) || profileOriginalContentType(u, u.Host, profile.Name) == "" {
		return errors.New("expected pinned original")
	}
	var receipt exportReceipt
	if err = readCorpusJSON(path+".json", &receipt); err == nil {
		if receipt.ID != record.ID || receipt.Version != version || receipt.Original != original {
			return errors.New("stale spool record")
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".units-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	digest := sha256.New()
	writer := bufio.NewWriter(io.MultiWriter(file, digest))
	out := recordExport{enc: json.NewEncoder(writer), corrections: map[int]string{}}
	if profile.Name == "pdf" {
		key := "v" + reviewHash([]byte(version))
		raw, err := corpusRequestWithContext(ctx, client, "GET", tableURL+"/documents/"+url.PathEscape(record.ID)+"?fields=version,metadata.page_start,metadata.page_end,ocr_reviews."+key, nil)
		if err != nil {
			return err
		}
		var doc reviewSource
		if json.Unmarshal(raw, &doc) != nil || doc.Version != version || doc.Metadata.First < 1 {
			return errors.New("invalid review source")
		}
		out.first = doc.Metadata.First
		first, _ := corpusMetadataNumber(object(record.Document["metadata"])["page_start"])
		if float64(out.first) != first {
			return errors.New("page window changed")
		}
		for member, raw := range doc.Reviews[key] {
			var correction struct {
				Text     string
				Location struct {
					Version string `json:"source_version"`
					Page    int    `json:"original_page"`
				}
			}
			if json.Unmarshal(raw, &correction) != nil || correction.Location.Version != version || member != "p"+strconv.Itoa(correction.Location.Page) {
				return errors.New("inconsistent published correction")
			}
			out.corrections[correction.Location.Page] = correction.Text
		}
	}
	q, err := qualifyRecordExport(ctx, client, tableURL, record, profile, p.units, &out)
	if err != nil {
		return err
	}
	if err = writer.Flush(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), path+".jsonl"); err != nil {
		return err
	}
	return atomicCorpusJSON(path+".json", exportReceipt{record.ID, version, original, out.generation, fmt.Sprintf("%x", digest.Sum(nil)), q})
}

// Coverage records unknowns instead of treating failed lookups as zero debt.
func coverageCmd(args []string) error {
	f := flag.NewFlagSet("coverage", flag.ContinueOnError)
	endpoint := f.String("url", DefaultAntflyURL, "Antfly API")
	config := f.String("config", "", "private collection/state mapping")
	output := f.String("output", "", "public coverage JSON")
	concurrency := f.Int("concurrency", 4, "concurrent records")
	if err := f.Parse(args); err != nil {
		return err
	}
	var inputs []struct{ Collection, State, Table, Pipeline string }
	if err := readCorpusJSON(*config, &inputs); err != nil {
		return err
	}
	if len(inputs) < 1 || len(inputs) > 4 || *output == "" {
		return errors.New("expected one to four collections and an output path")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	client := &http.Client{Timeout: time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var rows []map[string]any
	seen := map[string]bool{}
	for _, item := range inputs {
		if !explorerCollectionID.MatchString(item.Collection) || seen[item.Collection] || !explorerTableName.MatchString(item.Table) {
			return errors.New("invalid or duplicate collection")
		}
		seen[item.Collection] = true
		unlock, err := corpusLock(item.State)
		if err != nil {
			return err
		}
		defer unlock()
		pipeline, err := publicationPipeline(*endpoint, &item.Table, item.Pipeline, item.State)
		if err != nil {
			return err
		}
		table := strings.TrimRight(*endpoint, "/") + "/tables/" + item.Table
		var prepared corpusProgress
		if err = readCorpusJSON(filepath.Join(item.State, "prepare.json"), &prepared); err != nil {
			return err
		}
		inventory, err := os.Open(filepath.Join(item.State, "inventory.ndjson"))
		if err != nil {
			return err
		}
		defer inventory.Close()
		reader := bufio.NewReader(inventory)
		known := 0
		for {
			var entry corpusEntry
			_, err := readCorpusLine(reader, &entry)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			known++
		}
		q, err := inspectPipeline(ctx, client, table, item.State, *concurrency, pipeline, false, true)
		if err != nil {
			return err
		}
		row := map[string]any{"collection": item.Collection, "artifact": pipeline.units, "publication": q.PublicationSHA256, "inventory_files": known, "prepared_files": prepared.Files, "source_bytes": prepared.SourceBytes, "published_records": q.Checked, "qualified_records": q.Records, "unverified_records": q.Unverified, "qualified_units": q.Units, "pending_records": q.PendingRecords, "observed_ocr_failures": q.OCRFailed, "needs_review": q.Quality.NeedsReview, "unknown_quality": q.Quality.Unknown, "qualified_pages": q.Pages, "transcript_segments": q.TranscriptSegments, "grounded_blocks": q.GroundedBlocks}
		for index, artifact := range map[string]string{pipeline.text: pipeline.chunks, pipeline.pages: pipeline.units} {
			raw, e := corpusRequestWithContext(ctx, client, "GET", table+"/indexes/"+index, nil)
			if e != nil {
				continue
			}
			if ready, e := indexComplete(raw); e == nil && pipelineTextIndex(raw, artifact) {
				row[artifact+"_index_complete"] = ready
			}
		}
		rows = append(rows, row)
	}
	return atomicCorpusJSON(*output, map[string]any{"at": time.Now().UTC(), "collections": rows})
}
