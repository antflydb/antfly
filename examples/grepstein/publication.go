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
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

// Publication is a complete, sealed source inventory. Derived stages cannot
// silently interpret a lost/truncated local manifest as the full release set.
func validatePublication(state string) error {
	var receipt struct {
		SHA256  string `json:"sha256"`
		Records int    `json:"records"`
	}
	if err := readCorpusJSON(filepath.Join(state, "publication.json"), &receipt); err != nil {
		return err
	}
	if len(receipt.SHA256) != 64 || receipt.Records < 1 {
		return fmt.Errorf("invalid publication receipt")
	}
	file, err := os.Open(filepath.Join(state, "published.ndjson"))
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	reader := bufio.NewReader(io.TeeReader(file, hash))
	count := 0
	var ids publicationIDs
	defer ids.close()
	for {
		var record corpusRecord
		if _, err = readCorpusLine(reader, &record); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return err
		}
		if record.ID == "" || record.Document == nil {
			return fmt.Errorf("invalid or duplicate publication record")
		}
		if err = ids.add(record.ID); err != nil {
			return err
		}
		count++
	}
	if count != receipt.Records || hex.EncodeToString(hash.Sum(nil)) != receipt.SHA256 {
		return fmt.Errorf("published source inventory changed; recover the sealed GCS manifest")
	}
	return ids.check()
}

// Sort fixed-width digests in bounded runs. Small publications stay in RAM.
// Larger ones alternate two temporary files with buffered sequential I/O.
const publicationRunSize = 32768

type publicationDigest = [sha256.Size]byte
type publicationIDs struct {
	batch []publicationDigest
	file  *os.File
	size  int64
}

func (ids *publicationIDs) close() {
	if ids.file != nil {
		ids.file.Close()
		os.Remove(ids.file.Name())
	}
}

func (ids *publicationIDs) add(id string) error {
	if len(ids.batch) == publicationRunSize {
		if err := ids.flush(); err != nil {
			return err
		}
	}
	ids.batch = append(ids.batch, sha256.Sum256([]byte(id)))
	return nil
}

func (ids *publicationIDs) flush() error {
	slices.SortFunc(ids.batch, func(a, b publicationDigest) int { return bytes.Compare(a[:], b[:]) })
	for i := 1; i < len(ids.batch); i++ {
		if ids.batch[i] == ids.batch[i-1] {
			return fmt.Errorf("duplicate publication record")
		}
	}
	if ids.file == nil {
		if len(ids.batch) < publicationRunSize {
			return nil
		}
		f, err := os.CreateTemp("", "grepstein-publication-*")
		if err != nil {
			return err
		}
		ids.file = f
	}
	w := bufio.NewWriter(ids.file)
	for i := range ids.batch {
		if _, err := w.Write(ids.batch[i][:]); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	ids.size += int64(len(ids.batch)) * sha256.Size
	ids.batch = ids.batch[:0]
	return nil
}

func (ids *publicationIDs) check() error {
	if err := ids.flush(); err != nil {
		return err
	}

	// Merge adjacent runs, alternating files to keep temporary space linear.
	for width := int64(publicationRunSize * sha256.Size); width < ids.size; width *= 2 {
		next, err := os.CreateTemp("", "grepstein-publication-*")
		if err != nil {
			return err
		}
		err = ids.merge(next, width)
		ids.close()
		ids.file = next
		if err != nil {
			return err
		}
	}
	return nil
}

func (ids *publicationIDs) merge(file *os.File, width int64) error {
	out := bufio.NewWriter(file)
	var offset int64
	for offset < ids.size {
		var readers [2]*bufio.Reader
		var heads [2]publicationDigest
		var left [2]int64
		for i := 0; i < 2 && offset < ids.size; i++ {
			n := min(width, ids.size-offset)
			readers[i] = bufio.NewReader(io.NewSectionReader(ids.file, offset, n))
			offset += n
			left[i] = n
			if _, err := io.ReadFull(readers[i], heads[i][:]); err != nil {
				return err
			}
		}

		for left[0]+left[1] > 0 {
			i := 0
			if left[0] == 0 {
				i = 1
			} else if left[1] > 0 {
				switch bytes.Compare(heads[0][:], heads[1][:]) {
				case 0:
					return fmt.Errorf("duplicate publication record")
				case 1:
					i = 1
				}
			}
			if _, err := out.Write(heads[i][:]); err != nil {
				return err
			}
			left[i] -= sha256.Size
			if left[i] > 0 {
				if _, err := io.ReadFull(readers[i], heads[i][:]); err != nil {
					return err
				}
			}
		}
	}
	return out.Flush()
}
