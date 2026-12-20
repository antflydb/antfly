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

package oapi

// DefaultLookupKeyParams requests projected fields using the server defaults.
// The generated query encoder emits even zero-valued enum parameters. Empty
// enum strings are invalid on servers that enforce the lookup contract.
func DefaultLookupKeyParams(fields string) *LookupKeyParams {
	return &LookupKeyParams{Fields: fields, Consistency: LookupKeyParamsConsistencyReadIndex, ArtifactView: ArtifactViewDescriptive}
}
