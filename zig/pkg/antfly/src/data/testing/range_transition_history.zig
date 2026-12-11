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

//! Three-owner split and merge recovery scenario. The fixture supplies
//! operation routing, ownership transfers, fault injection and observations.
pub fn run(fixture: anytype, comptime coordinated: bool) !void {
    fixture.stage = 1;
    try fixture.handoffGroupOwner(171, 1);
    try fixture.handoffGroupOwner(172, 2);
    try fixture.exerciseReadSafetyBarriers();
    var ops = fixture.localOperations(1);
    fixture.stage = 10;
    try fixture.executeIdempotent(&ops, .{ .accept_merge_receiver = .{
        .transition_id = fixture.merge_record.transition_id,
        .donor_group_id = fixture.merge_record.donor_group_id,
        .receiver_group_id = fixture.merge_record.receiver_group_id,
        .allow_doc_identity_reassignment = fixture.merge_record.allow_doc_identity_reassignment,
        .table_contract = fixture.merge_record.table_contract,
    } });
    fixture.stage = 11;
    try fixture.executeIdempotent(&ops, .{ .catch_up_merge_receiver = .{
        .transition_id = fixture.merge_record.transition_id,
        .donor_group_id = fixture.merge_record.donor_group_id,
        .receiver_group_id = fixture.merge_record.receiver_group_id,
        .allow_doc_identity_reassignment = fixture.merge_record.allow_doc_identity_reassignment,
        .table_contract = fixture.merge_record.table_contract,
    } });

    // Move both structural owners before cutover. The finalize command
    // is routed to a different donor owner, which forwards receiver
    // proposals to a third owner through the public API.
    fixture.stage = 3;
    try fixture.handoffGroupOwner(171, 2);
    try fixture.handoffGroupOwner(172, 3);
    ops = fixture.localOperations(2);
    fixture.stage = 30;
    try fixture.executeIdempotent(&ops, .{ .finalize_merge = .{
        .transition_id = fixture.merge_record.transition_id,
        .donor_group_id = fixture.merge_record.donor_group_id,
        .receiver_group_id = fixture.merge_record.receiver_group_id,
        .allow_doc_identity_reassignment = fixture.merge_record.allow_doc_identity_reassignment,
        .table_contract = fixture.merge_record.table_contract,
    } });
    try fixture.waitForFinalizedEverywhere();

    // Move both groups once more and prove the merge terminal through
    // the network-routed adapter. The physical restart comes after
    // the subsequent split so one recovery validates the composed
    // durable history instead of invalidating a live peer endpoint
    // between the two protocols.
    fixture.stage = 4;
    try fixture.handoffGroupOwner(171, 3);
    try fixture.handoffGroupOwner(172, 3);
    ops = fixture.routedOperations();
    fixture.stage = 40;
    try fixture.executeIdempotent(&ops, .{ .finalize_merge = .{
        .transition_id = fixture.merge_record.transition_id,
        .donor_group_id = fixture.merge_record.donor_group_id,
        .receiver_group_id = fixture.merge_record.receiver_group_id,
        .allow_doc_identity_reassignment = fixture.merge_record.allow_doc_identity_reassignment,
        .table_contract = fixture.merge_record.table_contract,
    } });
    fixture.observation = try ops.observeMerge(fixture.merge_record);
    try fixture.waitForFinalizedEverywhere();
    try fixture.verifyDocumentsEverywhere();
    try fixture.waitForDurableWatermarkConvergence(&.{ 171, 172 });

    // Admit a fresh destination generation only after the merge has
    // converged. The next protocol therefore consumes the output of
    // the first transition instead of relying on independently seeded
    // fixture state.
    fixture.stage = 5;
    try fixture.exerciseRetiredReadSafetyBarrier();
    fixture.stage = 42;
    try fixture.activateSplitTopology();
    fixture.stage = 43;
    try fixture.handoffGroupOwner(fixture.split_record.source_group_id, 1);
    fixture.stage = 44;
    try fixture.handoffGroupOwner(fixture.split_record.destination_group_id, 1);
    ops = fixture.localOperations(1);
    fixture.stage = 50;
    try fixture.executeIdempotent(&ops, .{ .prepare_split_source = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .split_key = fixture.split_record.split_key.?,
        .source_range_end = fixture.split_record.source_range_end,
        .table_contract = fixture.split_record.table_contract,
    } });
    try fixture.executeIdempotent(&ops, .{ .start_split_source = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .table_contract = fixture.split_record.table_contract,
    } });
    fixture.stage = 51;
    try fixture.executeIdempotent(&ops, .{ .bootstrap_split_destination = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .table_contract = fixture.split_record.table_contract,
    } });
    try fixture.waitForSplitProgress(.bootstrapped);
    try fixture.handoffGroupOwner(fixture.split_record.source_group_id, 1);

    // This ordinary public write lands after the base snapshot. It
    // must be captured in the source delta log and replayed to the new
    // owner before cutover.
    fixture.stage = 52;
    try fixture.writeSplitDelta(coordinated);
    try fixture.handoffGroupOwner(fixture.split_record.source_group_id, 2);
    try fixture.handoffGroupOwner(fixture.split_record.destination_group_id, 2);
    ops = fixture.localOperations(2);
    fixture.stage = 53;
    try fixture.executeIdempotent(&ops, .{ .catch_up_split_destination = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .table_contract = fixture.split_record.table_contract,
    } });
    try fixture.waitForSplitProgress(.caught_up);
    try fixture.handoffGroupOwner(fixture.split_record.destination_group_id, 3);
    fixture.stage = 54;
    try fixture.executeIdempotent(&ops, .{ .finalize_split_source = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .table_contract = fixture.split_record.table_contract,
    } });
    try fixture.waitForSplitFinalizedEverywhere();
    fixture.stage = 64;
    try fixture.publishFinalizedSplitTopology();
    fixture.stage = 65;
    if (coordinated) try fixture.writeSplitDelta(false);

    // Restart a physical owner after cutover, return both resulting groups
    // to it using its durable images, then prove the terminal command
    // remains exactly idempotent through the routed adapter.
    fixture.stage = 6;
    try fixture.restartOwner(2);
    fixture.stage = 55;
    try fixture.waitForSplitFinalizedEverywhere();
    fixture.stage = 56;
    try fixture.handoffGroupOwner(fixture.split_record.source_group_id, 2);
    fixture.stage = 57;
    try fixture.handoffGroupOwner(fixture.split_record.destination_group_id, 2);
    fixture.stage = 59;
    var restarted_ops = fixture.localOperations(2);
    try fixture.executeIdempotent(&restarted_ops, .{ .finalize_split_source = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .table_contract = fixture.split_record.table_contract,
    } });
    ops = fixture.routedOperations();
    fixture.stage = 60;
    try fixture.executeIdempotent(&ops, .{ .finalize_split_source = .{
        .transition_id = fixture.split_record.transition_id,
        .attempt_epoch = fixture.split_record.attempt_epoch,
        .source_group_id = fixture.split_record.source_group_id,
        .destination_group_id = fixture.split_record.destination_group_id,
        .table_contract = fixture.split_record.table_contract,
    } });
    fixture.stage = 61;
    fixture.split_observation = try ops.observeSplit(fixture.split_record);
    fixture.stage = 62;
    try fixture.waitForSplitFinalizedEverywhere();
    try fixture.verifySplitDocumentsEverywhere();
    try fixture.waitForDurableWatermarkConvergence(&.{ 172, 173 });
    fixture.stage = 63;
    try fixture.exerciseDerivedStateReadBarrier();
}
