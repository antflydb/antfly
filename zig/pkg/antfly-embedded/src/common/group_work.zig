// SPDX-License-Identifier: Apache-2.0

/// Identifies one assignment even when a different engine or restored group
/// repeats a node ID and term. The destination compares every field.
pub const Token = extern struct {
    group: u64,
    node: u64,
    generation: u64,
    incarnation: [32]u8,
    engine: enum(u64) { raft = 1, quepaxa = 2, _ },
};
