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
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"
)

type cloudSourceJob struct {
	Status           string         `json:"status,omitempty"`
	ID               string         `json:"id,omitempty"`
	Name             string         `json:"name"`
	ProviderAuthID   string         `json:"provider_auth_id"`
	TargetTable      string         `json:"target_table"`
	TableName        string         `json:"table_name,omitempty"`
	Mode             string         `json:"mode"`
	SourceConfig     map[string]any `json:"source_config"`
	RunPolicy        string         `json:"run_policy"`
	ScheduleInterval int            `json:"schedule_interval_seconds"`
}

func cloudJobsCmd(args []string) error {
	f := flag.NewFlagSet("cloud-jobs", flag.ContinueOnError)
	planFile := f.String("plan", "./grepstein-corpus/cloud-jobs.json", "Reviewed Cloud job plan")
	endpoint := f.String("jobs-url", "", "Colony organization/instance import-jobs API URL")
	tokenEnv := f.String("token-env", "GREPSTEIN_CLOUD_TOKEN", "Environment variable holding a Colony user access token")
	if err := f.Parse(args); err != nil {
		return err
	}
	parsed, err := url.Parse(*endpoint)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || !strings.HasSuffix(parsed.Path, "/import-jobs") {
		return fmt.Errorf("jobs-url must be the HTTPS instance import-jobs endpoint")
	}
	token := os.Getenv(*tokenEnv)
	if token == "" {
		return fmt.Errorf("%s is required", *tokenEnv)
	}
	unlock, err := corpusLock(filepath.Dir(*planFile))
	if err != nil {
		return err
	}
	defer unlock()
	var jobs []cloudSourceJob
	if err = readCorpusJSON(*planFile, &jobs); err != nil {
		return err
	}
	if len(jobs) == 0 || len(jobs) > 1000 {
		return fmt.Errorf("invalid job plan")
	}
	client := &http.Client{Timeout: time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return reconcileCloudJobs(client, strings.TrimRight(*endpoint, "/"), token, jobs)
}

func cloudJobRequest(client *http.Client, method, endpoint, token string, body any) (json.RawMessage, error) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, endpoint, reader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "antfly-grepstein/1")
	req.Header.Set("Authorization", "Bearer "+token)
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("Cloud job request HTTP %d", response.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, (16<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > 16<<20 || !json.Valid(raw) {
		return nil, fmt.Errorf("invalid Cloud job response")
	}
	return raw, nil
}

func reconcileCloudJobs(client *http.Client, endpoint, token string, jobs []cloudSourceJob) error {
	wanted := map[string]bool{}
	requireAppend := false
	for _, job := range jobs {
		_, appendField := job.SourceConfig["append_manifest"]
		requireAppend = requireAppend || appendField
		if !strings.HasPrefix(job.Name, "grepstein-") || wanted[job.Name] || ((job.Mode != "source" || appendField) && !validCloudAppend(job)) || job.ProviderAuthID == "" || job.TargetTable == "" || job.RunPolicy != "scheduled" || job.ScheduleInterval < 60 {
			return fmt.Errorf("invalid or duplicate Grepstein job")
		}
		wanted[job.Name] = true
	}
	if requireAppend {
		raw, err := cloudJobRequest(client, "GET", endpoint+"/capabilities", token, nil)
		if err != nil {
			return fmt.Errorf("cannot verify Cloud append capability: %w", err)
		}
		var caps struct {
			Data struct {
				Providers []struct {
					Provider string
					Modes    []string
					Version  int `json:"append_manifest_version"`
				}
			}
		}
		if err := json.Unmarshal(raw, &caps); err != nil {
			return err
		}
		supported := false
		for _, provider := range caps.Data.Providers {
			if provider.Provider == "gcs" && provider.Version == 1 && slices.Contains(provider.Modes, "unstructured") {
				supported = true
			}
		}
		if !supported {
			return fmt.Errorf("Cloud must support GCS append manifest v1 before creating an import job")
		}
	}
	raw, err := cloudJobRequest(client, "GET", endpoint, token, nil)
	if err != nil {
		return err
	}
	var existing struct {
		Data []cloudSourceJob `json:"data"`
	}
	if err = json.Unmarshal(raw, &existing); err != nil {
		return err
	}
	byName := map[string]cloudSourceJob{}
	for _, job := range existing.Data {
		if !wanted[job.Name] {
			continue
		}
		if _, ok := byName[job.Name]; ok {
			return fmt.Errorf("ambiguous existing job name: %s", job.Name)
		}
		byName[job.Name] = job
	}
	for _, job := range jobs {
		if current, ok := byName[job.Name]; ok {
			// Normalize JSON numbers and explicit permissions structs before comparing.
			a, _ := json.Marshal(current.SourceConfig)
			b, _ := json.Marshal(job.SourceConfig)
			var ac, bc any
			json.Unmarshal(a, &ac)
			json.Unmarshal(b, &bc)
			target := current.TargetTable
			if target == "" {
				target = current.TableName
			}
			if _, appendJob := job.SourceConfig["append_manifest"]; appendJob && current.Status != "active" {
				return fmt.Errorf("existing append job %s is not active, inspect its diagnostics before resuming", job.Name)
			}
			if current.ID == "" || current.ProviderAuthID != job.ProviderAuthID || target != job.TargetTable || current.Mode != job.Mode || current.RunPolicy != job.RunPolicy || current.ScheduleInterval != job.ScheduleInterval || !reflect.DeepEqual(ac, bc) {
				return fmt.Errorf("existing job %s differs; review its lifecycle before replacing it", job.Name)
			}
			continue
		}
		raw, err = cloudJobRequest(client, "POST", endpoint, token, job)
		if err != nil {
			return err
		}
		var created cloudSourceJob
		if json.Unmarshal(raw, &created) != nil || created.ID == "" {
			return fmt.Errorf("Cloud returned no created job identity")
		}
		if _, appendJob := job.SourceConfig["append_manifest"]; appendJob && created.Status != "active" {
			return fmt.Errorf("created append job %s has no active schedule", job.Name)
		}
		// Scheduled jobs are admitted and run by Colony. Never publish their catalog
		// directly or infer query readiness from this create response.
		fmt.Printf("Created %s (%s)\n", job.Name, created.ID)
	}
	return nil
}
