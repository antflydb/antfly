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

// Apply checked SQL and graph operation hooks after oapi-codegen. Fail closed if an
// upstream generator changes the expected functions instead of silently
// dropping transport safety from regenerated clients.
package main

import (
	"bytes"
	"fmt"
	"go/format"
	"os"
	"regexp"
)

func main() {
	path := "oapi/client.gen.go"
	source, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	// Keep ownership of a built request through the last editor. On
	// failure the transport never receives (or closes) the edited body.
	const editAndSend = `if err := c.applyEditors(ctx, req, reqEditors); err != nil {
		return nil, err
	}
	return c.Client.Do(req)`
	for _, change := range []struct{ function, from, to string }{
		// Both the SDK and direct callers can supply a typed nil *http.Client.
		// Normalize before dispatching to operation-specific transport policy.
		{`func NewClient\(`, "if client.Client == nil {", "if h, ok := client.Client.(*http.Client); client.Client == nil || (ok && h == nil) {"},
		{`func \(c \*Client\) ReplaceArtifactModelWithBody\(`, editAndSend, "return c.executeArtifactModelRequest(req, reqEditors)"},
		{`func \(c \*Client\) ReplaceArtifactModel\(`, editAndSend, "return c.executeArtifactModelRequest(req, reqEditors)"},
		{`func ParseReplaceArtifactModelResponse\(`, "io.ReadAll(rsp.Body)", "readArtifactModelResponseBody(rsp.Body)"},
		{`func ParseReplaceArtifactModelResponse\(`, `strings.Contains(rsp.Header.Get("Content-Type"), "json") && rsp.StatusCode == 200`, "rsp.StatusCode == 200"},
		{`func ParseReplaceArtifactModelResponse\(`, `strings.Contains(rsp.Header.Get("Content-Type"), "json") && rsp.StatusCode == 202`, "rsp.StatusCode == 202"},
		{`func ParseReplaceArtifactModelResponse\(`, "return response, nil", "return checkArtifactModelResponse(response)"},
		{`func \(c \*Client\) ExecuteGraphQueryWithBody\(`, "return c.Client.Do(req)", "return executeGraphRequest(c.Client, req)"},
		{`func \(c \*Client\) ExecuteGraphQuery\(`, "return c.Client.Do(req)", "return executeGraphRequest(c.Client, req)"},
		{`func NewExecuteGraphQueryRequest\(`, "json.Marshal(body)", "marshalGraphRequest(body)"},
		{`func ParseExecuteGraphQueryResponse\(`, "io.ReadAll(rsp.Body)", "readGraphResponseBody(rsp.Body)"},
		{`func \(c \*Client\) CreateGraphWithBody\(`, "return c.Client.Do(req)", "return executeGraphCatalogRequest(c.Client, req)"},
		{`func \(c \*Client\) CreateGraph\(`, "return c.Client.Do(req)", "return executeGraphCatalogRequest(c.Client, req)"},
		{`func NewCreateGraphRequest\(`, "json.Marshal(body)", "marshalGraphCatalogRequest(body)"},
		{`func ParseCreateGraphResponse\(`, "io.ReadAll(rsp.Body)", "readGraphResponseBody(rsp.Body)"},
		{`func \(c \*Client\) UpdateGraphWithBody\(`, "return c.Client.Do(req)", "return executeGraphCatalogRequest(c.Client, req)"},
		{`func \(c \*Client\) UpdateGraph\(`, "return c.Client.Do(req)", "return executeGraphCatalogRequest(c.Client, req)"},
		{`func NewUpdateGraphRequest\(`, "json.Marshal(body)", "marshalGraphCatalogRequest(body)"},
		{`func ParseUpdateGraphResponse\(`, "io.ReadAll(rsp.Body)", "readGraphResponseBody(rsp.Body)"},
		{`func \(c \*Client\) DropGraph\(`, "return c.Client.Do(req)", "return executeGraphCatalogRequest(c.Client, req)"},
		{`func ParseDropGraphResponse\(`, "io.ReadAll(rsp.Body)", "readGraphResponseBody(rsp.Body)"},
		{`func \(c \*Client\) ExecuteSQLWithBody\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func \(c \*Client\) ExecuteSQL\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func NewExecuteSQLRequest\(`, "json.Marshal(body)", "marshalSQLRequest(body)"},
		{`func ParseExecuteSQLResponse\(`, "io.ReadAll(rsp.Body)", "readSQLResponseBody(rsp.Body)"},
		{`func \(c \*Client\) PrepareSQLWithBody\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func \(c \*Client\) PrepareSQL\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func NewPrepareSQLRequest\(`, "json.Marshal(body)", "marshalSQLRequest(body)"},
		{`func ParsePrepareSQLResponse\(`, "io.ReadAll(rsp.Body)", "readSQLResponseBody(rsp.Body)"},
		{`func \(c \*Client\) ExecutePreparedSQLWithBody\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func \(c \*Client\) ExecutePreparedSQL\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func NewExecutePreparedSQLRequest\(`, "json.Marshal(body)", "marshalSQLRequest(body)"},
		{`func ParseExecutePreparedSQLResponse\(`, "io.ReadAll(rsp.Body)", "readSQLResponseBody(rsp.Body)"},
		{`func \(c \*Client\) ClosePreparedSQL\(`, "return c.Client.Do(req)", "return executeSQLRequest(c.Client, req)"},
		{`func ParseClosePreparedSQLResponse\(`, "io.ReadAll(rsp.Body)", "readSQLResponseBody(rsp.Body)"},
	} {
		re := regexp.MustCompile(`(?s)` + change.function + `.*?\n}`)
		matches := re.FindAllIndex(source, -1)
		if len(matches) != 1 {
			panic(fmt.Sprintf("SQL generator hook matched %d functions: %s", len(matches), change.function))
		}
		start, end := matches[0][0], matches[0][1]
		function := source[start:end]
		if bytes.Count(function, []byte(change.from)) != 1 {
			panic("SQL generator hook no longer matches: " + change.function)
		}
		replacement := bytes.Replace(function, []byte(change.from), []byte(change.to), 1)
		updated := append([]byte{}, source[:start]...)
		updated = append(updated, replacement...)
		source = append(updated, source[end:]...)
	}
	source, err = format.Source(source)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, source, 0o644); err != nil {
		panic(err)
	}
}
