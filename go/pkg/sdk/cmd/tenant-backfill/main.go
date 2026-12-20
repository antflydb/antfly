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

// Command tenant-backfill validates an offline export against an independent
// ownership manifest. It only writes new files. It has no server credentials.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sdk"
	jsonv2 "github.com/go-json-experiment/json"
)

type assignment struct {
	Tenant   string `json:"tenant_id"`
	Local    string `json:"local_id"`
	Audience string `json:"audience_id,omitempty"`
}

type exportRow struct {
	Key      string                     `json:"key"`
	Document map[string]json.RawMessage `json:"document"`
}

type usage struct {
	Rows          int   `json:"rows"`
	KeyBytes      int64 `json:"key_bytes"`
	DocumentBytes int64 `json:"document_bytes"`
}

func main() {
	manifest := flag.String("owners", "", "trusted JSON map from source keys to tenant_id and local_id")
	output := flag.String("out", "", "new file for NDJSON batch requests (default validates only)")
	only := flag.String("only", "", "emit one tenant after validating the whole snapshot")
	deletes := flag.Bool("deletes", false, "emit deletion requests for rekeyed rows of -only")
	flag.Parse()
	if *manifest == "" || flag.NArg() != 0 || (*deletes && *only == "") {
		flag.Usage()
		os.Exit(2)
	}
	owners, err := os.ReadFile(*manifest)
	if err == nil {
		err = build(owners, os.Stdin, *output, *only, *deletes, os.Stdout)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Publish the plan only after proving a one-to-one mapping. A late conflict
// must leave both the destination and existing plans untouched.
func build(manifest []byte, input io.Reader, path, only string, deletes bool, report io.Writer) error {
	if deletes && only == "" {
		return errors.New("deletion requires a tenant")
	}
	var owners map[string]assignment
	if err := jsonv2.Unmarshal(manifest, &owners, jsonv2.RejectUnknownMembers(true)); err != nil || len(owners) == 0 {
		return errors.New("invalid or empty ownership manifest")
	}
	var plan io.Writer = io.Discard
	var f *os.File
	if path != "" {
		var err error
		f, err = os.CreateTemp(filepath.Dir(path), ".tenant-backfill-*")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		defer f.Close()
		plan = f
	}

	totals := make(map[string]usage)
	seen := make(map[string]bool)
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 65536), 16<<20)
	writer := json.NewEncoder(plan)
	for line := 1; scan.Scan(); line++ {
		var row exportRow
		if err := jsonv2.Unmarshal(scan.Bytes(), &row, jsonv2.RejectUnknownMembers(true)); err != nil || row.Key == "" || row.Document == nil {
			return fmt.Errorf("invalid export at line %d", line)
		}
		owner, ok := owners[row.Key]
		if !ok {
			return fmt.Errorf("missing or repeated source key at line %d", line)
		}
		delete(owners, row.Key)
		key, err := rekey(row.Document, owner)
		if err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		if seen[key] {
			return fmt.Errorf("target key collision at line %d", line)
		}
		seen[key] = true
		if only != "" && only != owner.Tenant {
			continue
		}
		body, err := json.Marshal(row.Document)
		if err != nil {
			return err
		}
		u := totals[owner.Tenant]
		u.Rows++
		u.KeyBytes += int64(len(key))
		u.DocumentBytes += int64(len(body))
		totals[owner.Tenant] = u
		req := sdk.BatchRequest{SyncLevel: sdk.SyncLevelWrite}
		if deletes {
			req.Deletes = []string{key}
		} else {
			req.Inserts = map[string]any{key: json.RawMessage(body)}
		}
		if err := writer.Encode(req); err != nil {
			return err
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if len(owners) != 0 {
		return errors.New("manifest includes absent source rows")
	}
	if len(totals) == 0 {
		return errors.New("no matching tenant")
	}
	if f != nil {
		if err := f.Close(); err != nil {
			return err
		}
		if err := os.Link(f.Name(), path); err != nil {
			return err
		}
	}
	return json.NewEncoder(report).Encode(totals)
}

func rekey(doc map[string]json.RawMessage, owner assignment) (string, error) {
	p, err := sdk.NewTenantPartition(owner.Tenant)
	if err != nil {
		return "", err
	}
	if owner.Local == "" || strings.ContainsRune(owner.Local, 0) {
		return "", errors.New("invalid local ID")
	}
	values := map[string]string{"tenant_id": owner.Tenant}
	local := owner.Local
	if owner.Audience != "" {
		if len(owner.Audience) > 256 || strings.ContainsRune(owner.Audience, 0) || len(local) > 256 {
			return "", errors.New("invalid audience or evidence ID")
		}
		values["audience_id"] = owner.Audience
		values["evidence_id"] = local
		local = owner.Audience + "\x00" + local
	} else if doc["audience_id"] != nil || doc["evidence_id"] != nil {
		return "", errors.New("evidence requires independent audience ownership")
	}
	for field, expected := range values {
		if raw, ok := doc[field]; ok {
			var actual string
			if err := json.Unmarshal(raw, &actual); err != nil || expected != actual {
				return "", fmt.Errorf("conflicting %s", field)
			}
		}
		doc[field], _ = json.Marshal(expected)
	}
	return p.Key(local)
}
