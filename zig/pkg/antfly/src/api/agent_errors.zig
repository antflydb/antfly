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

const httpx = @import("httpx");

/// Classify only errors returned by a model call, after chain retries and
/// fallback. A disconnect can follow submission, so transport classification
/// alone never authorizes replay. Durable jobs distinguish a refused connect.
pub fn generationError(err: anyerror) anyerror {
    return switch (err) {
        error.Timeout => err,
        error.ConnectionRefused => error.GeneratorConnectionRefused,
        error.ConnectionFailed,
        error.HttpConnectionClosing,
        error.SocketUnconnected,
        error.UpstreamResponseTruncated,
        error.NetworkUnreachable,
        error.HostUnreachable,
        error.UnknownHostName,
        error.HostLacksNetworkAddresses,
        error.TemporaryNameServerFailure,
        error.TlsTransportReadFailed,
        error.InferenceTransportUnavailable,
        error.ResourceTemporarilyUnavailable,
        // AgentGeneration already classified proven pre-send refusals.
        // A bare concurrency error carries no such guarantee.
        error.ConcurrencyUnavailable,
        => error.GeneratorTransportFailure,
        else => if (httpx.isRetryableTransportError(err)) error.GeneratorTransportFailure else err,
    };
}

pub const ErrorPayload = struct {
    @"error": []const u8,
    code: []const u8,
    message: []const u8,
    retryable: bool = false,
};
pub const Failure = struct {
    status: u16,
    dependency_code: ?[]const u8 = null,
    message: []const u8,
    retryable: bool = false,
    /// Streams require an error field even when the JSON response uses
    /// the more restrictive QueryDependencyError envelope.
    pub fn payload(self: @This(), err: anyerror) ErrorPayload {
        const code = self.dependency_code orelse @errorName(err);
        return .{ .@"error" = code, .code = code, .message = self.message, .retryable = self.retryable };
    }
};
pub fn failure(err: anyerror) ?Failure {
    return switch (err) {
        error.GeneratorOutboundOverloaded => .{
            .status = 503,
            .dependency_code = "generator_outbound_overloaded",
            .message = "local outbound HTTP workers are busy, retry in one second",
            .retryable = true,
        },
        error.GeneratorConnectionRefused, error.GeneratorTransportFailure => .{
            .status = 502,
            .dependency_code = "generator_transport_failure",
            .message = "connection to the generator failed",
        },
        error.InvalidContextRequest => .{ .status = 400, .message = "context_management requires positive, bounded input/output budgets within the destination and summarizer context windows" },
        error.ContextOutputReservationTooSmall => .{ .status = 400, .message = "increase context_management.reserved_output_tokens to cover every destination generator output limit" },
        error.UnsupportedContextMedia, error.UnsupportedContextHistoryMetadata => .{ .status = 400, .message = "agent context management requires text-only public history; opaque provider metadata cannot be imported through this agent API" },
        error.AgentContextBudgetExceeded, error.InsufficientContextReduction, error.MemoryLimitExceeded => .{ .status = 413, .message = "protected context and validated memory exceed target_input_tokens; increase the destination budget or reduce evidence/history" },
        error.CompactionUnitTooLarge => .{ .status = 413, .message = "one complete exchange plus memory, instructions and schema exceeds the summarizer input budget; increase summarizer_context_window_tokens or reduce tool output" },
        error.ContextCompactionBatchLimitExceeded => .{ .status = 422, .message = "max_summary_batches exhausted before context fit; increase the bounded limit or reduce history" },
        error.InvalidContextSummary, error.ContextSummaryMissingCitation, error.ContextSummaryTruncated => .{ .status = 502, .message = "summarizer returned invalid, incomplete or unattributed memory; authoritative history was preserved; select a suitable summarizer or increase summary_output_tokens" },
        else => null,
    };
}
