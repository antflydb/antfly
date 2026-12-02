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
	"encoding/json"
	"flag"
	"fmt"
	"io"

	"github.com/antflydb/antfly/go/pkg/sources"
)

func coverageCommand(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("antfly-source coverage", flag.ContinueOnError)
	state := flags.String("state-dir", "", "private durable source state directory")
	sourceID := flags.String("source", "", "source UUID")
	format := flags.String("format", "json", "json or csv")
	reason := flags.String("reason", "", "filter to protected, format_not_supported, could_not_be_read or too_large")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *state == "" || *sourceID == "" {
		return fmt.Errorf("coverage requires --state-dir DIR and --source UUID")
	}
	if *format != "json" && *format != "csv" {
		return fmt.Errorf("coverage format must be json or csv")
	}
	artifact, err := sources.ReadCoverageArtifact(*state, *sourceID)
	if err != nil {
		return err
	}
	view, err := sources.CoverageViewFor(artifact, *reason)
	if err != nil {
		return err
	}
	if *format == "csv" {
		return sources.WriteCoverageCSV(out, view)
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(view)
}
