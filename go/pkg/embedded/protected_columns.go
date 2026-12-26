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

//go:build cgo

package embedded

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
)

const columnMagic = "AFPC1"
const columnLimit = 64 << 10

type protectedColumns struct {
	Field  string   `json:"field"`
	Fields []string `json:"fields"`
}

// Read the current authenticated policy rather than caching a potentially
// stale column order. The native owner checks the proof on the row operation.
func (t *ProtectedTable) columns() (protectedColumns, error) {
	var enrollment struct {
		Policy           protectedColumns `json:"policy"`
		RelationalSchema json.RawMessage  `json:"relational_schema"`
	}
	raw, err := t.PolicyJSON()
	if err != nil {
		return protectedColumns{}, err
	}
	if json.Unmarshal(raw, &enrollment) != nil || len(enrollment.RelationalSchema) == 0 || string(enrollment.RelationalSchema) == "null" {
		return protectedColumns{}, InvalidArgument
	}
	p := enrollment.Policy
	if len(p.Fields) == 0 && p.Field == "" {
		return protectedColumns{}, InvalidArgument
	}
	return p, nil
}

// PutColumns stores the public row and all enrolled bytea columns together.
// Each enrolled column must be present. A nil value represents empty bytea.
func (t *ProtectedTable) PutColumns(proof []byte, rowKey string, publicJSON []byte, columns map[string][]byte) error {
	p, err := t.columns()
	if err != nil {
		return err
	}
	if len(p.Fields) == 0 {
		value, ok := columns[p.Field]
		if !ok || len(columns) != 1 {
			return InvalidArgument
		}
		return t.Put(proof, rowKey, publicJSON, value)
	}
	frame, err := p.encode(columns)
	if err != nil {
		return err
	}
	defer clear(frame)
	return t.Put(proof, rowKey, publicJSON, frame)
}

func (p protectedColumns) encode(columns map[string][]byte) ([]byte, error) {
	if len(columns) != len(p.Fields) || len(columns) == 0 {
		return nil, InvalidArgument
	}
	size := len(columnMagic)
	for _, name := range p.Fields {
		value, ok := columns[name]
		if !ok || len(name) == 0 || len(name) > 255 || len(value) > columnLimit-size-3-len(name) {
			return nil, InvalidArgument
		}
		size += 3 + len(name) + len(value)
	}
	// Allocate exactly once so growth cannot leave plaintext in old buffers.
	frame := make([]byte, 0, size)
	frame = append(frame, columnMagic...)
	for _, name := range p.Fields {
		value := columns[name]
		frame = append(frame, byte(len(name)))
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(value)))
		frame = append(frame, name...)
		frame = append(frame, value...)
	}
	return frame, nil
}

// GetColumns returns public JSON and, when requested, only the private
// columns admitted by the signed proof. Clear the returned values after use.
func (t *ProtectedTable) GetColumns(proof []byte, rowKey string, decrypt bool) ([]byte, map[string][]byte, error) {
	p, err := t.columns()
	if err != nil {
		return nil, nil, err
	}
	row, frame, err := t.Get(proof, rowKey, decrypt)
	if err != nil {
		return nil, nil, err
	}
	if !decrypt {
		clear(frame)
		return row, nil, nil
	}
	if len(p.Fields) == 0 {
		return row, map[string][]byte{p.Field: frame}, nil
	}
	values, err := p.decode(frame)
	if err != nil {
		clear(frame)
		return nil, nil, err
	}
	return row, values, nil
}

func (p protectedColumns) decode(frame []byte) (map[string][]byte, error) {
	if len(frame) > columnLimit || !bytes.HasPrefix(frame, []byte(columnMagic)) {
		return nil, InvalidArgument
	}
	rest := frame[len(columnMagic):]
	values := make(map[string][]byte, len(p.Fields))
	for _, name := range p.Fields {
		if len(rest) == 0 {
			break
		}
		if len(rest) < 3 {
			return nil, InvalidArgument
		}
		start := 3 + int(rest[0])
		end := start + int(binary.BigEndian.Uint16(rest[1:3]))
		if end > len(rest) {
			return nil, InvalidArgument
		}
		if string(rest[3:start]) != name {
			continue
		}
		// Limit capacity to this value so append cannot touch the next field.
		values[name] = rest[start:end:end]
		rest = rest[end:]
	}
	if len(rest) != 0 || len(values) == 0 {
		return nil, InvalidArgument
	}
	return values, nil
}
