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
	"fmt"
	"strings"
	"unicode/utf8"
)

// Keep field selection and cost under server control. Antfly parses and
// evaluates the expression, including implicit AND and phrase positions.
func passageQuery(q string) (string, error) {
	if !utf8.ValidString(q) || strings.ContainsAny(q, "\x00\r") {
		return "", fmt.Errorf("Enter valid search text")
	}
	depth, terms, prefixes := 0, 0, 0
	needTerm := true
	pending := ""
	missing := func() error {
		if pending != "" {
			return fmt.Errorf("Add a word or phrase after %s.", pending)
		}
		return fmt.Errorf("Enter a word or phrase inside each group.")
	}
	for rest := q; rest != ""; {
		rest = strings.TrimLeft(rest, " \t\n")
		if rest == "" {
			break
		}
		switch rest[0] {
		case '(':
			depth++
			if depth > 8 {
				return "", fmt.Errorf("Use at most 8 levels of parentheses.")
			}
			rest = rest[1:]
			needTerm = true
			pending = ""
			continue
		case ')':
			if depth == 0 {
				return "", fmt.Errorf("Remove the extra closing parenthesis.")
			}
			if needTerm {
				return "", missing()
			}
			depth--
			rest = rest[1:]
			continue
		case '"':
			end := strings.IndexByte(rest[1:], '"')
			if end < 0 {
				return "", fmt.Errorf("Close the quoted phrase.")
			}
			phrase := strings.Fields(rest[1 : 1+end])
			if len(phrase) == 0 {
				return "", fmt.Errorf("Enter words inside the quotes.")
			}
			terms += len(phrase)
			rest = rest[end+2:]
		default:
			end := strings.IndexAny(rest, " \t\n()\"")
			if end < 0 {
				end = len(rest)
			}
			word := rest[:end]
			rest = rest[end:]
			switch word {
			case "AND", "OR":
				if needTerm {
					return "", fmt.Errorf("Add a word or phrase before %s.", word)
				}
				pending = word
				needTerm = true
				continue
			case "NOT":
				pending = word
				needTerm = true
				continue
			}
			if strings.ContainsAny(word, ":?^~[]{}\\") || word == "-" || word == "+" {
				return "", fmt.Errorf("Use words, quoted phrases, AND, OR, NOT or a trailing * for a prefix.")
			}
			if strings.Contains(word, "*") {
				stem, ok := strings.CutSuffix(word, "*")
				if !ok || strings.Contains(stem, "*") || utf8.RuneCountInString(strings.TrimLeft(stem, "+-")) < 2 {
					return "", fmt.Errorf("Use * only after a prefix of at least two characters.")
				}
				prefixes++
			}
			terms++
		}
		if terms > 64 || prefixes > 4 {
			return "", fmt.Errorf("Use at most 64 words and 4 prefixes.")
		}
		needTerm = false
		pending = ""
	}
	if needTerm {
		return "", missing()
	}
	if depth != 0 {
		return "", fmt.Errorf("Close the open parenthesis.")
	}
	return "text:(" + q + ")", nil
}
