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
	"strings"
	"testing"
)

func TestLegacyContactHintsCannotClearLoss(t *testing.T) {
	const labels = "IMG_11.CR2 IMG_11.JPG IMG_11.JPG L1012.psd"
	const grid = "<table>" + "<td>![image](image_1.png)</td><td>![image](image_2.png)</td>" +
		"<td>![image](image_3.png)</td><td>![image](image_4.png)</td><td>" + labels + "</td></table>"
	layer := "L1012.psd IMG_11.JPG IMG_11.CR2 IMG_11.JPG"
	ref := &literalBaseline{pages: []string{grid + embeddedRows + layer}}
	if ref.contactHint(1, labels) != "" {
		t.Fatal("unmarked layer")
	}
	ref.hybrids = map[int]bool{1: true}
	set := comparisonSet{primary: ref, secondary: ref}
	before, hash, _, err := set.assess(1, labels, false)
	if err != nil || before == "" {
		t.Fatal(before, err)
	}
	if got := ref.contactHint(1, labels); got != "repeated_layer_labels" {
		t.Fatal(got)
	}
	for _, candidate := range []string{
		layer,
		strings.Replace(labels, ".CR2", ".JPG", 1),
		strings.Replace(labels, ".CR2", ".CR2.tmp", 1),
		strings.Replace(labels, "IMG_11.JPG ", "", 1),
		strings.Replace(labels, "IMG_11.JPG", "![image](IMG_11.JPG)", 1),
	} {
		if got := ref.contactHint(1, candidate); got != "check_grid_labels" {
			t.Fatal(got)
		}
	}
	if after, h, _, e := set.assess(1, labels, false); e != nil || before != after || hash != h {
		t.Fatal(after, h, e)
	}
	ref.pages[0] = grid + embeddedRows + strings.Replace(layer, "IMG_11.JPG", "IMG_12.JPG", 1)
	if got := ref.contactHint(1, labels); got != "check_layer_labels" {
		t.Fatal(got)
	}
}
