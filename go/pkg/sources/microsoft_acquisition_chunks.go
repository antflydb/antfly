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

import "context"

const microsoftAcquisitionChunkItems = 32
const microsoftAcquisitionChunkBytes = 8 << 20

type microsoftAcquisitionChunks struct {
	sink     func(context.Context, Inventory) error
	revision string
	pending  []Item
	bytes    int64
}

func newMicrosoftAcquisitionChunks(c *CollaborationConnector, r Request, config CollaborationConfig, inventory Inventory) *microsoftAcquisitionChunks {
	chunks := &microsoftAcquisitionChunks{revision: inventory.SourceRevision}
	if r.Mode == ImportModeSource && !r.Preview && len(r.RetrySourceKeys) == 0 && config.MaxObjects == 0 {
		chunks.sink = c.OnAcquired
	}
	return chunks
}
func (c *microsoftAcquisitionChunks) add(ctx context.Context, item Item) error {
	if c.sink == nil {
		return nil
	}
	if len(c.pending) > 0 && c.bytes+item.Size > microsoftAcquisitionChunkBytes {
		if err := c.flush(ctx); err != nil {
			return err
		}
	}
	c.pending = append(c.pending, item)
	c.bytes += item.Size
	// A single document can exceed the target byte size, but remains bounded by
	// the connector's existing per-document limit. Never split a normalized item.
	if len(c.pending) >= microsoftAcquisitionChunkItems || c.bytes >= microsoftAcquisitionChunkBytes {
		return c.flush(ctx)
	}
	return nil
}
func (c *microsoftAcquisitionChunks) flush(ctx context.Context) error {
	if c.sink == nil || len(c.pending) == 0 {
		return nil
	}
	objects := make([]Item, len(c.pending))
	for i, item := range c.pending {
		objects[i] = item
		objects[i].Metadata = cloneSourceMetadata(item.Metadata)
	}
	batch := Inventory{SourceRevision: c.revision, Authoritative: false, AdditiveOnly: true, Objects: objects, BatchObjects: 1, BatchBytes: maxImportSourceObjectBytes}
	if err := c.sink(ctx, batch); err != nil {
		return err
	}
	c.pending = nil
	c.bytes = 0
	return nil
}
