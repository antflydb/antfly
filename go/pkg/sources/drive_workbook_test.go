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

package sources

import (
	"archive/zip"
	"bytes"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestGoogleSheetsWholeWorkbook(t *testing.T) {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	f, err := w.Create("content.xml")
	require.NoError(t, err)
	_, err = f.Write([]byte(`<root xmlns:t="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:x="urn:oasis:names:tc:opendocument:xmlns:text:1.0">
 <t:table t:name="First"><t:table-cell><x:p>A</x:p></t:table-cell></t:table>
 <t:table t:name="Second"><t:table-cell t:formula="secret"><x:p>B<x:span>C</x:span></x:p></t:table-cell></t:table>
 </root>`))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	data, err := extractWorkbook(t.Context(), b.Bytes(), 1024)
	require.NoError(t, err)
	require.Equal(t, "First\nA\nSecond\nBC\n", string(data))
	data, err = extractWorkbook(t.Context(), b.Bytes(), 6)
	require.Error(t, err)
	require.Nil(t, data)
}
