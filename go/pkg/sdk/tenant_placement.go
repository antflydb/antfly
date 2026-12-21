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

package sdk

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

// CheckTenantPlacement verifies a dedicated tenant span in one complete
// operator topology observation. Pass every participating table ID and its
// expected voter count. An empty node pool permits any eligible nodes.
// A successful observation cannot authorize requests or fence later moves.
func CheckTenantPlacement(data oapi.ClusterDataStatus, tenant string, tables map[uint64]uint32, pool []uint64) error {
	if !tenantKeyValid(tenant) || len(tables) == 0 {
		return errors.New("missing tenant placement scope")
	}
	reserved := map[uint64]bool{}
	for _, id := range pool {
		if id == 0 || reserved[id] {
			return errors.New("invalid tenant node pool")
		}
		reserved[id] = true
	}
	prefix := "t/" + base64.RawURLEncoding.EncodeToString([]byte(tenant))
	start, end := prefix+"/", prefix+"0"
	ranges := make(map[uint64][]oapi.ClusterDataRangeStatus)
	groups := make(map[uint64]oapi.ClusterDataRangeStatus)
	seen := map[uint64]bool{}
	for _, r := range data.Ranges {
		if seen[r.GroupId] {
			return fmt.Errorf("group %d has multiple ranges", r.GroupId)
		}
		seen[r.GroupId] = true
		if _, ok := tables[r.TableId]; !ok {
			continue
		}
		if r.EndKey != "" && r.StartKey >= r.EndKey {
			return fmt.Errorf("invalid range in table %d", r.TableId)
		}
		if r.StartKey >= end || r.EndKey != "" && r.EndKey <= start {
			continue
		}
		if r.GroupId == 0 || r.State != "healthy" || r.VoterCount != tables[r.TableId] || r.LeaderDataId == 0 {
			return fmt.Errorf("group %d has no unique healthy placement", r.GroupId)
		}
		ranges[r.TableId] = append(ranges[r.TableId], r)
		groups[r.GroupId] = r
	}
	for table, n := range tables {
		if table == 0 || n == 0 {
			return errors.New("invalid placement target")
		}
		parts := ranges[table]
		slices.SortFunc(parts, func(a, b oapi.ClusterDataRangeStatus) int { return strings.Compare(a.StartKey, b.StartKey) })
		cursor := start
		for _, r := range parts {
			if r.StartKey != cursor || r.EndKey == "" || r.EndKey > end {
				return fmt.Errorf("table %d has a shared or discontinuous range", table)
			}
			cursor = r.EndKey
		}
		if cursor != end {
			return fmt.Errorf("table %d lacks complete tenant coverage", table)
		}
	}
	healthy := map[uint64]bool{}
	for _, g := range data.Groups {
		r, ok := groups[g.GroupId]
		if !ok {
			continue
		}
		if healthy[g.GroupId] || !g.LeaderKnown || g.LeaderDataId != r.LeaderDataId || !g.VoterCountKnown || g.VoterCount != r.VoterCount || g.HealthyVoterReports != r.VoterCount || g.JointConsensus || g.TransitionPending || g.ReplayRequired && !g.ReplayCaughtUp {
			return fmt.Errorf("group %d has unsettled voter evidence", g.GroupId)
		}
		healthy[g.GroupId] = true
	}
	rosters := map[uint64]map[uint64]bool{}
	stores := map[uint64]map[uint64]bool{}
	leaders := map[uint64]bool{}
	for _, replica := range data.Replicas {
		r, owned := groups[replica.GroupId]
		if len(pool) > 0 && owned != reserved[replica.NodeId] {
			return fmt.Errorf("group %d crosses the node pool boundary", replica.GroupId)
		}
		if !owned {
			continue
		}
		roster := rosters[r.GroupId]
		if roster == nil {
			roster = map[uint64]bool{}
			rosters[r.GroupId] = roster
			stores[r.GroupId] = map[uint64]bool{}
		}
		if replica.NodeId == 0 || replica.DataId == 0 || roster[replica.NodeId] || stores[r.GroupId][replica.DataId] {
			return fmt.Errorf("group %d has an invalid replica", r.GroupId)
		}
		roster[replica.NodeId] = true
		stores[r.GroupId][replica.DataId] = true
		if replica.DataId == r.LeaderDataId {
			leaders[r.GroupId] = true
		}
	}
	for id, r := range groups {
		if !healthy[id] || !leaders[id] || len(rosters[id]) != int(r.VoterCount) {
			return fmt.Errorf("group %d is missing voter evidence", id)
		}
	}
	for _, replica := range data.Replicas {
		roster := rosters[replica.GroupId]
		if roster == nil {
			continue
		}
		peers := map[uint64]bool{}
		for _, id := range replica.PeerNodeIds {
			if !roster[id] || peers[id] {
				return fmt.Errorf("group %d has inconsistent peer lists", replica.GroupId)
			}
			peers[id] = true
		}
		if len(peers) != len(roster) {
			return fmt.Errorf("group %d has incomplete peer lists", replica.GroupId)
		}
	}
	return nil
}
