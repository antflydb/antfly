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
	"encoding/json"
	"testing"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func TestCheckTenantPlacement(t *testing.T) {
	fixture := func() oapi.ClusterDataStatus {
		d := oapi.ClusterDataStatus{}
		for _, id := range []uint64{1, 2, 3} {
			d.Nodes = append(d.Nodes, oapi.ClusterDataNodeStatus{NodeId: id, DataId: id * 10, Live: true, HealthClass: "healthy"})
		}
		for _, r := range []oapi.ClusterDataRangeStatus{
			{GroupId: 2, TableId: 7, StartKey: "t/YQ/key", EndKey: "t/YQ0"},
			{GroupId: 1, TableId: 7, StartKey: "t/YQ/", EndKey: "t/YQ/key"},
		} {
			r.State = "healthy"
			r.VoterCount = 2
			r.LeaderDataId = 10
			d.Ranges = append(d.Ranges, r)
			d.Groups = append(d.Groups, oapi.ClusterDataGroupStatus{GroupId: r.GroupId, LeaderKnown: true, LeaderDataId: 10, VoterCount: 2, VoterCountKnown: true, HealthyVoterReports: 2})
			for _, id := range []uint64{1, 2} {
				d.Replicas = append(d.Replicas, oapi.ClusterDataReplicaStatus{GroupId: r.GroupId, NodeId: id, DataId: id * 10, ReplicaId: id, PeerNodeIds: []uint64{1, 2}})
			}
		}
		return d
	}
	check := func(d oapi.ClusterDataStatus) error {
		return CheckTenantPlacement(d, "a", map[uint64]uint32{7: 2}, []uint64{1, 2, 3})
	}
	if err := check(fixture()); err != nil {
		t.Fatal(err)
	}
	t.Run("learners in topology responses", func(t *testing.T) {
		d := fixture()
		var foreign oapi.ClusterDataReplicaStatus
		if err := json.Unmarshal([]byte(`{"group_id":99,"node_id":4,"data_id":40,"replica_id":1,"peer_node_ids":[4],"learner_node_ids":[3]}`), &foreign); err != nil {
			t.Fatal(err)
		}
		d.Replicas = append(d.Replicas, foreign)
		if check(d) == nil {
			t.Fatal("accepted a foreign learner on a reserved node")
		}
		d = fixture()
		if err := json.Unmarshal([]byte(`{"learner_node_ids":[3]}`), &d.Replicas[0]); err != nil {
			t.Fatal(err)
		}
		if check(d) == nil {
			t.Fatal("accepted a tenant group with an unfinished learner")
		}
	})
	t.Run("mixed family shares one topology cut", func(t *testing.T) {
		d := fixture()
		pool := []uint64{1, 2, 3}
		d.Ranges = append(d.Ranges, oapi.ClusterDataRangeStatus{TableId: 8, GroupId: 3, State: "healthy", VoterCount: 3, LeaderDataId: 10})
		d.Groups = append(d.Groups, oapi.ClusterDataGroupStatus{GroupId: 3, LeaderKnown: true, LeaderDataId: 10, VoterCount: 3, VoterCountKnown: true, HealthyVoterReports: 3})
		for _, id := range pool {
			d.Replicas = append(d.Replicas, oapi.ClusterDataReplicaStatus{GroupId: 3, NodeId: id, DataId: id * 10, ReplicaId: id, PeerNodeIds: pool})
		}
		probe := func() error {
			return CheckTenantFamily(d, "a", map[uint64]uint32{7: 2}, map[uint64]uint32{8: 3}, pool, false)
		}
		if err := probe(); err != nil {
			t.Fatal(err)
		}
		d.Ranges[2].StartKey = "t/YQ/"
		if probe() == nil {
			t.Fatal("accepted a partial SQL relation")
		}
		d.Ranges[2].StartKey = ""
		d.Groups[2].TransitionPending = true
		if probe() == nil {
			t.Fatal("accepted a moving group")
		}
	})
	t.Run("whole table coverage", func(t *testing.T) {
		d := fixture()
		pool := []uint64{1, 2, 3}
		d.Ranges[1].StartKey, d.Ranges[0].EndKey = "", ""
		if err := CheckTenantPartitions(d, map[uint64]uint32{7: 2}, nil); err != nil {
			t.Fatal(err)
		}
		if err := CheckTenantPartitions(d, map[uint64]uint32{7: 2}, pool); err == nil {
			t.Fatal("accepted two voters in an exclusive pool")
		}
		d = fixture()
		for i := range d.Ranges {
			d.Ranges[i].VoterCount = 3
			d.Groups[i].VoterCount = 3
			d.Groups[i].HealthyVoterReports = 3
			d.Replicas = append(d.Replicas, oapi.ClusterDataReplicaStatus{GroupId: d.Ranges[i].GroupId, NodeId: 3, DataId: 30, ReplicaId: 1000})
		}
		for i := range d.Replicas {
			d.Replicas[i].PeerNodeIds = pool
		}
		inspect := func() error {
			return CheckTenantPartitions(d, map[uint64]uint32{7: 3}, pool)
		}
		if inspect() == nil {
			t.Fatal("accepted a tenant prefix as an entire table")
		}
		d.Ranges[1].StartKey, d.Ranges[0].EndKey = "", ""
		if err := inspect(); err != nil {
			t.Fatal(err)
		}
		checkQuePaxa := func() error {
			return CheckQuePaxaTenantPartitions(d, map[uint64]uint32{7: 3}, pool)
		}
		if checkQuePaxa() == nil {
			t.Fatal("accepted a Raft leader as a QuePaxa roster")
		}
		for i := range d.Ranges {
			d.Ranges[i].State = "unknown"
			d.Ranges[i].LeaderDataId = 0
			d.Groups[i].LeaderKnown = false
			d.Groups[i].LeaderDataId = 0
		}
		if inspect() == nil {
			t.Fatal("accepted a leaderless Raft roster")
		}
		if checkQuePaxa() == nil {
			t.Fatal("accepted a Raft replica ID outside the QuePaxa genesis")
		}
		// Each group can choose its own order. The ID in every intent
		// must be the local node's one-based position in that order.
		for i := range d.Replicas {
			r := &d.Replicas[i]
			r.ReplicaId = r.NodeId
			if r.GroupId == 2 {
				r.PeerNodeIds = []uint64{2, 3, 1}
				r.ReplicaId = (r.NodeId+1)%3 + 1
			}
		}
		if err := checkQuePaxa(); err != nil {
			t.Fatal(err)
		}
		d.Replicas[0].PeerNodeIds = []uint64{3, 2, 1}
		if checkQuePaxa() == nil {
			t.Fatal("accepted a divergent peer order with the same local ordinal")
		}
		d.Replicas[0].PeerNodeIds = []uint64{2, 3, 1}
		d.Replicas[0].ReplicaId, d.Replicas[1].ReplicaId = d.Replicas[1].ReplicaId, d.Replicas[0].ReplicaId
		if checkQuePaxa() == nil {
			t.Fatal("accepted swapped replica ordinals")
		}
		d.Replicas[0].ReplicaId, d.Replicas[1].ReplicaId = d.Replicas[1].ReplicaId, d.Replicas[0].ReplicaId
		d.Groups[0].HealthyVoterReports--
		if checkQuePaxa() == nil {
			t.Fatal("accepted a missing QuePaxa voter")
		}
		d.Groups[0].HealthyVoterReports++
		d.Ranges[1].EndKey = ""
		if checkQuePaxa() == nil {
			t.Fatal("accepted overlapping open ranges")
		}
		d.Ranges = nil
		if checkQuePaxa() == nil {
			t.Fatal("accepted an empty inventory")
		}
	})
	for name, edit := range map[string]func(*oapi.ClusterDataStatus){
		"gap":                  func(d *oapi.ClusterDataStatus) { d.Ranges[0].StartKey += "z" },
		"overlap":              func(d *oapi.ClusterDataStatus) { d.Ranges[1].EndKey += "z" },
		"unbounded":            func(d *oapi.ClusterDataStatus) { d.Ranges[0].EndKey = "" },
		"missing proof":        func(d *oapi.ClusterDataStatus) { d.Groups = d.Groups[:1] },
		"repair":               func(d *oapi.ClusterDataStatus) { d.Groups[0].JointConsensus = true },
		"move":                 func(d *oapi.ClusterDataStatus) { d.Groups[0].TransitionPending = true },
		"stale roster":         func(d *oapi.ClusterDataStatus) { d.Replicas[0].PeerNodeIds[1] = 3 },
		"missing replica ID":   func(d *oapi.ClusterDataStatus) { d.Replicas[0].ReplicaId = 0 },
		"duplicate replica ID": func(d *oapi.ClusterDataStatus) { d.Replicas[1].ReplicaId = d.Replicas[0].ReplicaId },
		"duplicate store":      func(d *oapi.ClusterDataStatus) { d.Replicas[1].DataId = 10 },
		"missing voter":        func(d *oapi.ClusterDataStatus) { d.Replicas = d.Replicas[1:] },
		"foreign pool":         func(d *oapi.ClusterDataStatus) { d.Replicas[0].NodeId = 4 },
		"unknown store":        func(d *oapi.ClusterDataStatus) { d.Nodes = d.Nodes[1:] },
		"draining":             func(d *oapi.ClusterDataStatus) { d.Nodes[1].DrainRequested = true },
		"dead":                 func(d *oapi.ClusterDataStatus) { d.Nodes[0].Live = false },
		"unhealthy":            func(d *oapi.ClusterDataStatus) { d.Nodes[1].HealthClass = "unhealthy" },
		"mismatched node":      func(d *oapi.ClusterDataStatus) { d.Nodes[1].NodeId = 6 },
		"foreign peer": func(d *oapi.ClusterDataStatus) {
			d.Replicas = append(d.Replicas, oapi.ClusterDataReplicaStatus{GroupId: 99, NodeId: 4, PeerNodeIds: []uint64{4, 3}})
		},
		"duplicate node record": func(d *oapi.ClusterDataStatus) { d.Nodes = append(d.Nodes, d.Nodes[1]) },
		"foreign store": func(d *oapi.ClusterDataStatus) {
			d.Replicas = append(d.Replicas, oapi.ClusterDataReplicaStatus{GroupId: 99, NodeId: 4, DataId: 30})
		},
		"reserved node in use": func(d *oapi.ClusterDataStatus) {
			d.Replicas = append(d.Replicas, oapi.ClusterDataReplicaStatus{GroupId: 99, NodeId: 3})
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := fixture()
			edit(&d)
			if check(d) == nil {
				t.Fatal("accepted partial placement")
			}
		})
	}
}
