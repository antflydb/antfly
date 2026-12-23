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
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

// TenantPlacementTopology obtains one bounded operator observation for
// checking all families. Never combine range and voter lists from separate
// requests. A truncated response cannot be used to prove exclusivity.
func (c *AntflyClient) TenantPlacementTopology(ctx context.Context) (oapi.ClusterDataStatus, error) {
	var observation oapi.ClusterTopology
	response, err := c.client.GetCluster(ctx)
	if err != nil {
		return observation.Data, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return observation.Data, fmt.Errorf("tenant topology returned HTTP %d", response.StatusCode)
	}
	body, overflow, err := readLimitedBody(response.Body, 32<<20)
	if err != nil || overflow || json.Unmarshal(body, &observation) != nil || len(observation.Data.Ranges) == 0 {
		return oapi.ClusterDataStatus{}, errors.New("missing or invalid tenant placement topology")
	}
	return observation.Data, nil
}

// CheckTenantPlacement verifies a dedicated tenant span in one complete
// operator topology observation. Pass every participating table ID and its
// expected voter count. An empty node pool permits any eligible nodes.
// A successful observation cannot authorize requests or fence later moves.
func CheckTenantPlacement(data oapi.ClusterDataStatus, tenant string, tables map[uint64]uint32, pool []uint64) error {
	return CheckTenantFamily(data, tenant, tables, nil, pool, false)
}

// CheckTenantFamily checks all physical members sharing one reserved pool
// against a single topology. Spans include tenant-keyed SQL and optional
// knowledge pages. Whole tables include exclusive relations. Pass the
// observed backend explicitly, since a missing leader alone is ambiguous.
func CheckTenantFamily(data oapi.ClusterDataStatus, tenant string, spans, whole map[uint64]uint32, pool []uint64, quepaxa bool) error {
	tables := make(map[uint64]uint32, len(spans)+len(whole))
	for id, n := range spans {
		tables[id] = n
	}
	for id, n := range whole {
		if _, ok := tables[id]; ok {
			return errors.New("duplicate tenant family member")
		}
		tables[id] = n
	}
	if !tenantKeyValid(tenant) || len(tables) == 0 {
		return errors.New("missing tenant placement scope")
	}
	prefix := "t/" + base64.RawURLEncoding.EncodeToString([]byte(tenant))
	return checkTenantCoverage(data, tables, pool, prefix+"/", prefix+"0", quepaxa, whole)
}

// CheckTenantPartitions verifies the complete keyspace of every physical
// partition sharing a pool. Include all tables using that exclusive pool.
// Without a pool, only the table coverage and group health are checked.
func CheckTenantPartitions(data oapi.ClusterDataStatus, tables map[uint64]uint32, pool []uint64) error {
	return checkPartitions(data, tables, pool, false)
}

// CheckQuePaxaTenantPartitions verifies an operator-confirmed QuePaxa roster.
// The public topology does not identify the backend. Never infer it from
// an absent leader. Antfly checks the private voter fingerprint at cutover.
func CheckQuePaxaTenantPartitions(data oapi.ClusterDataStatus, tables map[uint64]uint32, pool []uint64) error {
	return checkPartitions(data, tables, pool, true)
}

func checkPartitions(data oapi.ClusterDataStatus, tables map[uint64]uint32, pool []uint64, quepaxa bool) error {
	if len(tables) == 0 {
		return errors.New("missing tenant partitions")
	}
	if len(pool) != 0 {
		for id, voters := range tables {
			if voters < 3 || uint64(voters) > uint64(len(pool)) || len(pool) > 256 {
				return fmt.Errorf("table %d needs at least three voters within its exclusive pool", id)
			}
		}
	}
	return checkTenantCoverage(data, tables, pool, "", "", quepaxa, tables)
}

func checkTenantCoverage(data oapi.ClusterDataStatus, tables map[uint64]uint32, pool []uint64, lower, upper string, quepaxa bool, whole map[uint64]uint32) error {
	bounds := func(table uint64) (string, string) {
		if _, ok := whole[table]; ok {
			return "", ""
		}
		return lower, upper
	}
	for _, n := range tables {
		if len(pool) > 0 && (int(n) > len(pool) || len(pool) > 256) {
			return errors.New("invalid tenant family pool size")
		}
	}
	for _, n := range whole {
		if len(pool) > 0 && n < 3 {
			return errors.New("whole tenant relations require three voters")
		}
	}
	reserved := map[uint64]bool{}
	for _, id := range pool {
		if id == 0 || reserved[id] {
			return errors.New("invalid tenant node pool")
		}
		reserved[id] = true
	}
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
		start, end := bounds(r.TableId)
		if end != "" && r.StartKey >= end || r.EndKey != "" && r.EndKey <= start {
			continue
		}
		ready := r.State == "healthy" && r.LeaderDataId != 0
		if quepaxa {
			// The current range projection labels all leaderless groups
			// unknown. Require the full three-voter reports and peers below.
			ready = (r.State == "unknown" || r.State == "healthy") && r.VoterCount == 3 && r.LeaderDataId == 0
		}
		if r.GroupId == 0 || !ready || r.VoterCount != tables[r.TableId] {
			return fmt.Errorf("group %d has no unique healthy placement", r.GroupId)
		}
		ranges[r.TableId] = append(ranges[r.TableId], r)
		groups[r.GroupId] = r
	}
	for table, n := range tables {
		if table == 0 || n == 0 {
			return errors.New("invalid placement target")
		}
		start, end := bounds(table)
		parts := ranges[table]
		slices.SortFunc(parts, func(a, b oapi.ClusterDataRangeStatus) int { return strings.Compare(a.StartKey, b.StartKey) })
		cursor := start
		for i, r := range parts {
			if r.StartKey != cursor || (r.EndKey == "" && (end != "" || i != len(parts)-1)) || (end != "" && r.EndKey > end) {
				return fmt.Errorf("table %d has a shared or discontinuous range", table)
			}
			cursor = r.EndKey
		}
		if len(parts) == 0 || cursor != end {
			return fmt.Errorf("table %d lacks complete tenant coverage", table)
		}
	}
	healthy := map[uint64]bool{}
	for _, g := range data.Groups {
		r, ok := groups[g.GroupId]
		if !ok {
			continue
		}
		if healthy[g.GroupId] || g.LeaderKnown != !quepaxa || g.LeaderDataId != r.LeaderDataId || !g.VoterCountKnown || g.VoterCount != r.VoterCount || g.HealthyVoterReports != r.VoterCount || g.JointConsensus || g.TransitionPending || g.ReplayRequired && !g.ReplayCaughtUp ||
			whole[r.TableId] != 0 && (g.ReplayRequired || g.CutoverReady || g.ReadsReadyAfterCutover) {
			return fmt.Errorf("group %d has unsettled voter evidence", g.GroupId)
		}
		healthy[g.GroupId] = true
	}
	// The merged health count also includes draining voters. Bind each
	// replica to a live, eligible store in this same observation.
	nodes := make(map[uint64]*oapi.ClusterDataNodeStatus, len(data.Nodes))
	for i := range data.Nodes {
		n := &data.Nodes[i]
		if _, ok := nodes[n.DataId]; ok {
			return fmt.Errorf("duplicate data store %d", n.DataId)
		}
		nodes[n.DataId] = n
	}
	rosters := map[uint64]map[uint64]uint64{}
	replicaIDs := map[uint64]map[uint64]bool{}
	leaders := map[uint64]bool{}
	for _, replica := range data.Replicas {
		r, owned := groups[replica.GroupId]
		if len(pool) > 0 && owned != reserved[replica.NodeId] {
			return fmt.Errorf("group %d crosses the node pool boundary", replica.GroupId)
		}
		node := nodes[replica.DataId]
		if !owned {
			if len(reserved) > 0 {
				if node != nil && reserved[node.NodeId] {
					return fmt.Errorf("group %d occupies a reserved store", replica.GroupId)
				}
				for _, members := range [][]uint64{replica.PeerNodeIds, replica.LearnerNodeIds} {
					for _, peer := range members {
						if reserved[peer] {
							return fmt.Errorf("group %d includes a reserved peer", replica.GroupId)
						}
					}
				}
			}
			continue
		}
		if len(replica.LearnerNodeIds) != 0 {
			return fmt.Errorf("group %d has pending learners", replica.GroupId)
		}
		if node == nil || node.NodeId != replica.NodeId || !node.Live || node.DrainRequested || node.HealthClass != "healthy" {
			return fmt.Errorf("group %d has no eligible store %d on node %d", replica.GroupId, replica.DataId, replica.NodeId)
		}
		roster := rosters[r.GroupId]
		if roster == nil {
			roster = make(map[uint64]uint64)
			rosters[r.GroupId] = roster
			if !quepaxa {
				replicaIDs[r.GroupId] = map[uint64]bool{}
			}
		}
		// Each store maps to a single node above. A unique node therefore
		// also proves a unique store, but two nodes in a relocation can
		// still represent a single logical replica.
		if replica.NodeId == 0 || replica.DataId == 0 || replica.ReplicaId == 0 || roster[replica.NodeId] != 0 || replicaIDs[r.GroupId][replica.ReplicaId] {
			return fmt.Errorf("group %d has an invalid replica", r.GroupId)
		}
		roster[replica.NodeId] = replica.ReplicaId
		if !quepaxa {
			replicaIDs[r.GroupId][replica.ReplicaId] = true
		}
		if replica.DataId == r.LeaderDataId {
			leaders[r.GroupId] = true
		}
	}
	for id, r := range groups {
		if !healthy[id] || (!quepaxa && !leaders[id]) || len(rosters[id]) != int(r.VoterCount) {
			return fmt.Errorf("group %d is missing voter evidence", id)
		}
	}
	for _, replica := range data.Replicas {
		roster := rosters[replica.GroupId]
		if roster == nil {
			continue
		}
		if len(replica.PeerNodeIds) != len(roster) {
			return fmt.Errorf("group %d has incomplete peer lists", replica.GroupId)
		}
		peers := map[uint64]bool{}
		for i, id := range replica.PeerNodeIds {
			if quepaxa {
				// Each genesis ordinal must refer to its local node in
				// every intent. This also proves the peers are distinct.
				if roster[id] != uint64(i+1) {
					return fmt.Errorf("group %d has inconsistent QuePaxa replica ordinals", replica.GroupId)
				}
				continue
			}
			if roster[id] == 0 || peers[id] {
				return fmt.Errorf("group %d has inconsistent peer lists", replica.GroupId)
			}
			peers[id] = true
		}
	}
	return nil
}
