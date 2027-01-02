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

const std = @import("std");
const record_reader = @import("antfly-json").records;

/// Wire capability required to decode atomic table-topology transitions.
/// Version 2 replaces the unbounded explicit range-id list in table drops
/// with a fixed-size membership contract. Version 3 fences create against the
/// replicated transition generation so recreated tables receive fresh data
/// group identities and stale drop cleanup cannot delete their storage.
/// Version 4 decodes and enforces the distinct extension-lifecycle-v2 command
/// carrying table compare-and-set preconditions.
/// Version 5 adds conditional restore admission; ordinary job updates retain
/// their existing wire format.
/// Version 6 adds digest-conditional restore expiry.
/// Versions 7–10 add system catalog publication, sparse store reports,
/// membership-bound protocol activation, and resumable store inventories.
/// Version 11 additionally requires relational topology, coordinated
/// backup/restore/retirement, Scope-v2 sources, staged rewrite final cuts, and
/// table storage metadata. Main's v10 decoders do not understand these commands.
/// Version 12 decodes the durable SQL setting catalog transition. Version 13
/// decodes inert native row-policy definitions; RLS activation is separate.
/// Version 14 decodes the durable row-policy publication/owner-ACK transition.
/// Version 15 decodes the durable fenced FK generation publication transition.
/// Version 16 decodes initial FK creation. Version 17 decodes the physical
/// store-root UUID extension in store registration records. Version 18 adds
/// the exact physical-root Ed25519 verifier. Version 19 adds administrator
/// enrollment, root-authenticated retirement ACKs, immutable artifact
/// inventory bindings for online merge admission, and typed FK table locks
/// distinguishing ordinary generation cuts from initial support reservation.
/// Version 20 admits ordered direct-vector artifact merges. The entire ordered
/// artifact workflow requires this capability, so a partial rolling upgrade
/// cannot certify a source whose later pages an older voter cannot execute.
/// Version 21 applies catalog-qualified DROP and physical topology removal in
/// one command. Earlier voters understand the union but reject its DROP arm.
/// Version 22 pins and persists native external-lake index generations in table
/// records and query definitions; earlier decoders reject the extension.
/// Version 23 moves lake artifact declarations into verified durable directories.
/// Version 24 adds independent native lake reader/retirement authority.
/// Version 25 admits paged aggregate contribution directories and reduction trees.
/// Version 26 admits keyed contribution trees and partitioned aggregate roots.
/// Version 27 persists reduction ownership for exact contribution retention.
/// Version 28 maintains immutable ownership counts and publication root sets.
/// Version 29 admits seekable native text corpora and their durable GC frontier.
/// Version 31 decodes bounded relation source-adoption and reconciliation-job
/// controls and independently prepared page advances. Serving/root activation and pending reservation sources remain
/// separate capabilities, never implied by this decoder floor.
/// Version 32 decodes independently verified live relation-root publication
/// and adopts every native namespace writer in the same durable transaction.
/// Version 33 decodes name-sensitive table replacements carrying an exact
/// relation-owner, logical-binding and metadata-incarnation mutation fence.
/// Version 36 decodes constraint-membership reconciliation and immutable
/// generated-name admission predicates for catalog, FK and rewrite workflows.
/// Version 37 binds regular FK publication to owner-identical CHECK coverage.
/// The explicit plan/command marker preserves predecessor log interpretation.
/// Version 38 decodes private UNIQUE publication admission, including durable
/// pending namespace sources and fixed-size owner progress. It does not imply
/// native owner build/install capability or enable a public SQL producer.
/// Version 39 decodes dedicated schema-reader store capabilities and their
/// versioned sparse/baseline envelopes. This is decoder support, not an ACK
/// that any particular schema has been installed on a data owner.
/// Version 40 decodes the durable independent semantic/ASCH reader floor and
/// enforces it on store registration and report-root publication. A schema
/// publication producer must separately bind this floor to its mutation.
/// Version 41 decodes definition-bound semantic/ASCH requirements in table
/// records (storage extension v3), including nested FK/restore/catalog plans.
/// This does not itself activate a floor or acknowledge an installed schema.
/// Version 42 decodes AIPH v2 compact index-publication heads binding separate
/// semantic/physical reader requirements to the admitted owner cohort.
/// AIPO v3 retains accepted physical-proof commitments; bounded signed proof
/// records and latest-stage re-attestation share this unreleased decoder gate.
/// Admission and planless ACKs require durable activation of this decoder.
/// Version 43 binds source-delivery and expected-inventory records to AIPO v4
/// owner directories, persists compact complete-delivery provenance, and
/// decodes ordered delivery acceptance. This does not enable native consumption.
/// Version 44 decodes AIPH v3 completion counters, AIPO v5 source seals and
/// final consumed-EOF acknowledgments. It does not imply index installation.
/// Version 45 freezes target expectations from completed sources and decodes
/// AIDA v3's fixed EOF-header prefix. This is not native validation capability.
/// Version 46 decodes bounded physical-generation progress. It does not enable
/// the authenticated native validation/install/release publication protocol.
/// Version 47 decodes the AICV v3 bidirectional claim-inventory audit with an
/// explicitly tagged native/Raft position. Earlier draft encodings are unsupported.
/// This is physical progress, not authenticated native publication capability.
/// Version 48 decodes bounded root-local audit progress on native validation
/// replies. This still grants no authenticated publication/install capability.
/// Version 49 decodes authenticated complete-audit witnesses. These are not
/// logical validation ACKs and do not enable installation or publication.
/// Version 50 decodes paired durable validation cuts and physical witnesses.
/// It does not advertise the complete native install/release protocol.
/// Version 51 requires retained physical evidence for native validation ACKs.
/// Complete native install/release activation remains a separate barrier.
/// Version 52 decodes metadata-revision hints on signed validation replies.
/// This enables validation ACK scheduling, not full native install/release.
/// Version 53 decodes the atomic index publication decision. It consumes the
/// pending namespace source and installs the admitted metadata descriptor;
/// native installation/release and public producer activation remain separate.
/// Version 54 requires retained, paired physical witnesses for native installed
/// ACKs and verifies them against the successor catalog and durable decision.
/// Version 55 derives native release permission from the complete installed
/// owner cohort and exact retained cut. This does not enable public DDL or
/// authorize adoption of a different physical root.
/// Version 56 adds incarnation/plan-bound SQL cancellation and its explicit
/// command guard encoding. Earlier private cancellation bytes are not accepted.
/// Version 57 decodes stored-view lifecycle commands and delegated read proofs
/// separating caller, policy-selection, and credential-settings principals.
/// Version 58 atomically publishes edits to enabled row-policy definitions,
/// including empty default-deny epochs and implicit USING write checks.
/// Version 60 carries purpose-bound SQL RLS read/normalization capabilities
/// and per-mutation command provenance through private prepare/journal bytes.
/// Version 61 admits a nullable column and its FK in one owner-fenced schema
/// publication. Older validators permit only FK edits to an existing layout.
/// Version 62 adds immutable column-transform IR to restore/rewrite intents.
/// Version 63 includes main's curation provenance, cascade dispositions,
/// proposal queues and proposal-owned source-correction fences. Main's v37
/// resolver floor cannot be reused: this branch already assigned that profile
/// to earlier SQL catalog support that does not decode these resolver fields.
/// Version 69 includes main's native service ownership and complete resolver
/// authority/projection decoder. Its published v38/v42 profiles overlap this
/// branch's earlier SQL work, so require this combined decoder explicitly.
/// Version 70 binds owned sequence defaults and table creation in one catalog transaction.
/// Version 71 preserves exact SQL view temporal domains and dependency identities.
/// Version 72 retains SQL DROP intent through native source/parent generation barriers.
/// Version 73 combines durable document jobs and SQL index publication.
/// Main owns command tag 79; the unreleased SQL index ACK moves to tag 89.
/// Re-fence the complete index cohort so every admitted job can finish.
/// Version 74 decodes query-population captures and sealed typed-row delivery.
/// It does not authorize replaying a lost request-owned query evaluation.
/// Private SQL capability floors are shifted above main's published v62 on
/// integration. Historical versions 36–76 above describe development stages;
/// their qualified floors are now 63–103. Main v62 must not admit SQL stages
/// whose earlier development numbers happened to overlap its resolver protocol.
/// Version 104 additionally combines main's indexed resolver replay and published
/// tag 80; the private SQL delivery command uses the unallocated tag 90.
/// Version 105 admits typed callable overloads and shared catalog outcomes.
/// Version 107 decodes identity-fenced callable annotations on the retained
/// catalog outcome lane without advancing executable generations.
/// Version 108 decodes identity-bound operators and their derived dependency directory.
/// Version 110 publishes database-owned casts and tags callable dependency owners.
/// Version 111 decodes immutable namespace-owned named types.
/// Version 112 combines main's resolver v63-v68: dependency-scoped repair,
/// deletable summaries, scoped native paths, canonical routing proofs, legacy
/// qualification, and bounded edits during resumable qualification. Earlier
/// SQL readers must not admit these records using their overlapping numbers.
/// Version 113 admits immutable SQL roles, provenance-preserving ACLs, and
/// creator-bound table ACL initialization in the catalog transaction.
/// Version 114 decodes identity-fenced named-type annotations on the shared
/// outcome lane; presentation edits preserve executable type generations.
/// Version 115 binds multi-table named-type epoch publications and their
/// compact dependency reservations to the common schema validation ledger.
/// Version 117 decodes builtin-based immutable domain definitions. Native
/// dependent-column activation remains independently capability-gated.
// CREATE copies native column annotations inside its guarded transaction.
// Earlier creation-source readers must not silently discard these intents.
// Main publishes completion capability floors 69, 71, and 78. The combined
// unreleased SQL profile reserves floors above 78; historical notes above
// describe its development sequence before this rebasing. Published transition
// tag 81 remains SQL completion references; private SQL tags begin at 82.
pub const sql_extension_version: u16 = 216;
/// Main's published v83 owns durable query-artifact stores and their
/// restartable cleanup frontier, including the composed-cursor row. This
/// branch's earlier v83 and complete v178 SQL decoder do not decode that work.
/// Require the unified v179 profile before admitting either ownership cut.
/// The combined SQL and published graph cohort preserves main transition tag82,
/// moves the unreleased index-completion tag, and admits both catalog families.
/// This build combines the already-published pinned restore decoder with
/// the independent SQL decoder lineage.
pub const pinned_restore_job_version: u16 = 94;
pub const restore_reservation_outcome_version: u16 = 232;
pub const sql_security_labels_version: u16 = 233;
pub const sql_collation_catalog_version: u16 = 234;
pub const sql_document_view_indexes_version: u16 = 235;
pub const sql_partition_membership_version: u16 = 236;
pub const sql_replication_catalog_version: u16 = 237;
pub const sql_publication_capture_version: u16 = 238;
pub const sql_publication_terminal_version: u16 = 239;
pub const sql_publication_decision_journal_version: u16 = 240;
pub const sql_publication_abort_fence_version: u16 = 241;
pub const sql_publication_collection_version: u16 = 242;
pub const sql_publication_slot_version: u16 = 243;
pub const sql_publication_slot_control_version: u16 = 244;
pub const sql_subscription_apply_version: u16 = 245;
pub const sql_catalog_completion_version: u16 = 246;
pub const sql_catalog_reservation_version: u16 = 247;
pub const sql_catalog_progress_version: u16 = 248;
pub const sql_catalog_atomic_admission_version: u16 = 249;
// 250 was reserved for pre-release SELinux approvals.
pub const sql_idle_session_reenrollment_version: u16 = 251;

/// Immutable, pre-executed statement trigger receipts/results on SQL TRUNCATE.
pub const sql_truncate_preparation_version: u16 = 215;
/// Atomically acknowledged trigger-schema and active row-policy pairs.
pub const coupled_schema_policy_version: u16 = 213;
/// Native TEMP/UNLOGGED process ownership and authenticated boot recovery.
pub const sql_relation_persistence_version: u16 = 211;
/// Reserved until all table-trigger receiver and recovery paths qualify.
pub const sql_table_triggers_version: u16 = 212;
pub const sql_population_coordinator_version: u16 = 207;
/// SQL GIN operator classes bind to typed algebraic sidecars under catalog custody.
pub const sql_gin_index_version: u16 = 203;
/// Immutable ancestor reservation custody and body-bound native outcomes.
/// Scope reservations first appeared at 164. Child registrations extend their
/// atomic membership and compact work feed; 167 additionally captures and fences
/// external callable dependencies. Version 168 binds whole-type survivor
/// evolution and column-specific view closure. Version 170 binds connection
/// admission fences and independently verified native drainage receipts.
/// Old decoders cannot participate.
pub const sql_scope_retirement_version: u16 = 210;
/// Database defaults and managed-role snapshots preserve credential policy,
/// existing login baselines and definition identities.
pub const sql_database_defaults_version: u16 = 201;
/// Transaction-bound notification intents and visibility-gated ordered delivery.
pub const sql_notifications_version: u16 = 200;
/// Native SQL lock custody is part of the admitted 2PC manifest.
pub const sql_native_lock_custody_version: u16 = 199;
/// Ordinary catalog DDL binds a prepared command to a retained native outcome.
pub const sql_catalog_journal_version: u16 = 196;
pub const sql_prepared_lock_handoff_version: u16 = 198;
/// The unreleased combined catalog profile also decodes trigger-return contracts.
/// Keep new declarations above the older scalar-only routine capability floor.
pub const sql_trigger_function_version: u16 = 189;
/// SQL namespace ownership of native indexes and exact shared-journal outcomes.
pub const sql_native_index_namespace_version: u16 = 189;
/// Private session decisions and standalone ownership share native recovery.
pub const sql_connection_transactions_version: u16 = 190;
/// Native lock scopes bind command authority and external-decision admission.
// Exact effects and command hashes bind the configured metadata group.
pub const sql_lock_authority_version: u16 = 198;
/// Guarded catalog/counter identities retain outcomes before checking command liveness.
pub const sql_command_fence_version: u16 = 198;
/// Public catalog-operation recovery binds an immutable logical target label.
pub const table_retirement_public_version: u16 = 189;
/// Exact whole-table publication after physical barriers with no survivors.
pub const table_retirement_direct_version: u16 = 188;
/// Root-bound all-survivor schema publication under the owning retirement.
pub const table_retirement_survivors_version: u16 = 187;
/// Root-bound source and parent plans with sparse, durable owner ACKs.
pub const table_retirement_physical_version: u16 = 186;
/// Durable table-retirement reservations, dependency leases and recovery proof.
pub const table_retirement_version: u16 = 185;
/// Transactional incoming-FK indexing and bounded complete-coverage adoption.
pub const foreign_key_directory_version: u16 = 184;
/// Hidden FK CREATE carries guarded LIKE inputs and immutable annotation effects.
pub const initial_fk_creation_copy_version: u16 = 183;
/// Hidden initial-FK plans reserve counter effects and publish them with the child.
pub const initial_fk_column_sequences_version: u16 = 182;
pub const sql_object_annotations_version: u16 = 181;
pub const sql_attribute_handoffs_version: u16 = 180;
/// Column allocation attests the complete persisted default binding, including mode.
pub const sql_column_default_proof_version: u16 = 176;
pub const sql_creation_sources_version: u16 = 175;
pub const sql_prepared_transactions_version: u16 = 173;
pub const sql_domain_epoch_version: u16 = 172;
pub const sql_domain_version: u16 = 171;
pub const sql_type_retirement_version: u16 = 170;
pub const sql_type_epoch_version: u16 = 169;
pub const sql_type_comment_version: u16 = 168;
pub const sql_authorization_version: u16 = 167;
pub const sql_type_version: u16 = 165;
pub const sql_cast_version: u16 = 164;
pub const sql_routine_version: u16 = 164;
pub const sql_materialized_refresh_version: u16 = 157;
pub const sql_materialized_view_version: u16 = 156;
pub const sql_population_version: u16 = 155;
pub const job_state_version: u16 = 158;
pub const sql_drop_generation_version: u16 = 153;
pub const sql_view_domains_version: u16 = 152;
// Owned defaults include the atomic attribute-reference directory.
pub const sql_column_sequences_version: u16 = 179;
pub const sql_sequence_retirement_version: u16 = 179;
pub const native_service_tables_version: u16 = 150;
pub const resolver_records_version: u16 = 158;
/// Stable database/namespace annotations, without physical schema publication.
pub const sql_resource_comments_version: u16 = 149;
pub const fk_historical_references_version: u16 = 147;
/// Version 65 retains presentation metadata on stable column identities.
pub const sql_column_comments_version: u16 = 146;
/// Role-default patches share this branch's qualified SQL reader cohort.
/// Earlier main readers reject empty/global role scopes; never admit one
/// using only the original v12 setting-catalog floor.
pub const sql_role_defaults_version: u16 = 144;
/// Sequence records retain their original SQL reader cohort.
pub const sql_sequence_catalog_version: u16 = 144;
/// Version 64 binds validation-only publication to signed physical owner cuts,
/// durable all-owner installation/publication/release barriers and recovery.
pub const schema_validation_publication_version: u16 = 145;
/// AFNOWN1 is also used by standalone schema validation and reporter recovery.
/// Its format does not imply the stronger complete index-delivery workflow.
pub const native_owner_binding_version: u16 = 145;
pub const sql_column_transform_version: u16 = 143;
pub const fk_generation_column_addition_version: u16 = 142;
/// The first mainline cohort with the SQL catalog lifecycle decoders
/// advertised 250. Their wire revisions overlap unrelated released
/// protocols through 100 and cannot serve as voter capability evidence.
pub const sql_catalog_lifecycle_decoder_version: u16 = 250;
pub const sql_row_policy_intent_version: u16 = 141;
pub const sql_deferred_check_validation_version: u16 = 140;
pub const initial_fk_checks_catalog_version: u16 = 140;
pub const sql_row_policy_mutation_version: u16 = 139;
pub const sql_view_catalog_version: u16 = 100;
pub const index_publication_release_version: u16 = 154;
// One coordinated floor for this unreleased protocol. A cohort capable only
// of an earlier partial stage must not admit work that it cannot finish.
pub const index_publication_installation_version: u16 = 154;
pub const index_publication_decision_version: u16 = 154;
pub const index_publication_head_version: u16 = 154;
pub const index_delivery_version: u16 = 218;
/// Metadata replicas must validate ASCH/reader profile 34 before admitting it.
pub const clock_defaults_reader_version: u16 = 148;
/// Raise new registrations, publications and active reader floors to
/// the same SQL reader cohort used by current heartbeat reports. Released
/// v100 catalogs do not understand ASCH, even the earlier profiles. Keep
/// the historical activation thresholds for reading committed metadata.
pub const schema_reader_admission_version: u16 = clock_defaults_reader_version;
pub const schema_reader_publication_version: u16 = 84;
pub const schema_reader_floor_version: u16 = 83;
pub const schema_reader_capability_version: u16 = 82;
pub const index_publication_admission_version: u16 = 154;
pub const checks_catalog_identity_version: u16 = 80;
/// Fixed AFRI01 occupancy proof revision, also used to replay existing entries.
pub const constraint_occupancy_version: u16 = 79;
/// New proposals need the actual occupancy decoder on every protected voter.
pub const constraint_occupancy_decoder_version: u16 = sql_catalog_lifecycle_decoder_version;
pub const resolver_namespaces_version: u16 = 166;
/// Published SQL completion ownership from main; do not renumber these floors.
pub const index_aliases_version: u16 = 90;
pub const index_alias_lifecycle_version: u16 = 91;
/// Catalog apply checks the physical identity captured by pgwire Bind.
pub const bound_ddl_version: u16 = 95;
/// Bound catalog and policy commands carry guards verified by every applying replica.
pub const bound_catalog_incarnation_version: u16 = 96;
/// Version 97 versions FK witness-schema reconstruction and fences policy publication begin.
pub const guarded_publication_version: u16 = 97;
/// Generation plans can bind a catalog incarnation and policy creates can enforce capacity at apply.
pub const guarded_generation_admission_version: u16 = 98;
/// Catalog CREATE can require the destination namespace or database observed at Bind.
pub const bound_create_parent_version: u16 = 99;
/// Every prospective metadata session owner can recover incarnation-bound staged work.
pub const bound_session_version: u16 = 100;

pub fn restoreAdmissionDecoderVersion(ranges: anytype, fallback: u16) u16 {
    const empty: [32]u8 = @splat(0);
    for (ranges) |range| {
        if (!std.mem.eql(u8, &range.restore_admission_fingerprint, &empty)) return pinned_restore_job_version;
    }
    return fallback;
}

pub fn indexAliasDecoderVersion(a: std.mem.Allocator, bytes: []const u8, envelope: bool) std.mem.Allocator.Error!u16 {
    const aliases = @import("antfly_local_sources").api_index_metadata.aliases;
    const required = if (envelope) try aliases.requiredEnvelopeStoreProtocol(a, bytes) else try aliases.requiredStoreProtocol(a, bytes);
    return if (required >= 4) index_alias_lifecycle_version else if (required >= 3) index_aliases_version else 0;
}
pub fn usesIndexAliases(a: std.mem.Allocator, indexes_json: []const u8) !bool {
    return @import("antfly_local_sources").api_index_metadata.aliases.uses(a, indexes_json);
}

/// Version 101 adds source-control reservations and separate accepted/committed frontiers.
/// Version 103 binds private provider continuations to outbound delivery/ACK cursors.
/// Version 104 adds fenced logical-slot sessions and atomic LSN/feed confirmation.
/// Version 105 retains fenced slot spool reservations and cleanup accounting.
/// Version 106 persists slot spool cleanup checkpoints before capacity release.
/// Version 107 freezes preflight wire identity and single-use spool build grants.
/// Version 108 binds publication sets and atomically renews confirmed slot feedback.
/// Version 109 retains exact pending root-control attempts and their receipts.
/// Version 110 atomically settles accepted root controls with their metadata effects.
/// Version 111 reconciles monotonic root effects without inventing command receipts.
/// Version 112 records distinct retirement-fence attempts for unresolved controls.
/// Version 113 reserves and seals quota for recoverable source-plan artifacts.
/// Version 114 binds source checkpoint authority before reservation and retirement.
/// Version 116 retains frozen source recovery manifests through reclamation.
/// Version 117 persists the allocated initial position for logical slots.
/// Version 118 atomically seals the feed cut and initializes its logical slot.
/// Version 119 fences logical slot drop against an active stream lease.
/// Version 120 advances empty slot projections without allocating LSNs.
/// Version 121 coordinates durable PostgreSQL publication changes.
/// Version 122 binds feed bootstrap completion to the acknowledged snapshot cut.
/// Version 124 moves a qualified exported PostgreSQL slot to streaming.
/// Version 125 coordinates catalog history and publication feeds.
/// Version 126 persists physical owners in retained history plans.
/// Version 127 plans distinct feed roots for ranges sharing a storage namespace.
pub const compact_session_compare_version: u16 = 128;
pub const spliced_session_record_version: u16 = 129;
/// Version 130 certifies the initial scoped native PostgreSQL checkpoint.
pub const iceberg_acceptance_status_version: u16 = 132;
/// Version 135 persists bounded native history collection progress after ACK.
/// Version 136 retires absent public feed roots with catalog authority.
/// Version 137 transfers a qualified legacy checkpoint into fenced source control.
/// Version 138 persists scoped PostgreSQL stream health within the actor revision.
/// Versions 252–254 track scoped completion wait, stall, and failure provenance.
/// Version 255 binds route-independent payload retention to a source reservation.
/// Version 256 adopts an installed checkpoint on a topology successor.
/// Version 257 pins successor ranges against retirement until adoption.
/// Version 258 tracks shared spool prewrites through recovery.
pub const source_successor_retirement_guard_version: u16 = 257;
pub const source_restore_guard_version: u16 = 261;
/// The prepared transaction identity can retain an independently routed
/// history completion plan before data enlistment.
pub const sql_external_completion_version: u16 = 262;
/// Durable external decisions for graph mutations without SQL sessions.
pub const graph_external_commit_version: u16 = 263;
/// Inactive `documents/` rows can be removed after retirement.
pub const job_state_delete_version: u16 = 264;
/// Initial FK publication authenticates the submitting SQL command, and ordinary
/// CREATE records backing-index name collisions before topology effects.
pub const fenced_initial_create_version: u16 = 265;
/// Source metadata can commit an immutable external agent placement and fence job writes.
pub const agent_placement_version: u16 = 266;
/// Hosts require the destination's committed source binding before dispatch.
pub const bound_agent_placement_version: u16 = 267;
/// Reserves one physical successor plan per QuePaxa predecessor epoch.
pub const quepaxa_successor_plan_version: u16 = 270;
// QuePaxa's restore admission uses decoder versions 271 through 273.
pub const quepaxa_successor_readiness_version: u16 = 274;
pub const quepaxa_successor_activation_version: u16 = 275;
pub const quepaxa_successor_lineage_version: u16 = 276;
/// Records support for successor operations before using a surviving majority.
pub const quepaxa_successor_quorum_version: u16 = 277;
/// Private placement carries the exact unpublished split attempt.
pub const quepaxa_split_placement_version: u16 = 278;
pub const quepaxa_split_cutover_version: u16 = 279;
/// Split certificates bind the source configuration epoch after replacement.
pub const quepaxa_split_successor_cutover_version: u16 = 280;
/// Online merge catalog mutations may carry a committed QuePaxa worker token.
pub const quepaxa_online_merge_work_version: u16 = 281;
/// Decode initial restore placement and enrollment for a five-voter QuePaxa shard.
pub const quepaxa_five_voter_restore_version: u16 = 282;
/// Five-voter split placement and cutover certificates.
pub const quepaxa_five_voter_split_version: u16 = 283;
/// A catalog worker can drive five-voter replacement and recover its reservation.
pub const quepaxa_five_voter_successor_version: u16 = 284;
/// QuePaxa metadata can place a reserved restore shard on Raft voters.
pub const quepaxa_raft_restore_placement_version: u16 = 285;
pub const quepaxa_graph_registry_version: u16 = 286;
pub const quepaxa_unpublished_fk_cancel_version: u16 = 287;
/// Binds public graph request identities and retains outcomes after handoff.
pub const graph_request_receipt_version: u16 = 288;
/// A retired DAG can reject a shard-reserved request before catalog admission.
pub const graph_unadmitted_abort_version: u16 = 289;
/// QuePaxa metadata can place hidden initial foreign-key owners on Raft.
pub const quepaxa_raft_fk_placement_version: u16 = 290;
/// Schema-owner receipts can bind a signed QuePaxa configuration and prefix.
pub const quepaxa_schema_prefix_version: u16 = 291;
pub const quepaxa_schema_replay_version: u16 = 292;
/// Index publication receipts retain a root-signed QuePaxa completed prefix.
pub const quepaxa_index_receipt_version: u16 = 293;
/// Authenticate the completed QuePaxa prefix on source, target and consumption proofs.
pub const quepaxa_index_delivery_version: u16 = 294;
pub const fenced_fk_generation_version: u16 = 295;
pub const native_schema_migration_version: u16 = 296;
pub const native_fk_loss_version: u16 = 297;
pub const native_initial_fk_receipt_version: u16 = 298;
pub const native_initial_fk_cancel_version: u16 = 299;
pub const native_initial_fk_adoption_version: u16 = 300;
pub const native_initial_fk_provision_recovery_version: u16 = 301;
pub const native_initial_fk_forward_recovery_version: u16 = 302;
pub const native_initial_fk_image_replacement_version: u16 = 303;
pub const store_root_replacement_version: u16 = 304;
/// Online merge state carries a durable active DAG authority enrollment.
pub const dag_merge_enrollment_version: u16 = 305;
pub const dag_merge_external_authority_version: u16 = 306;
pub const dag_merge_handoff_cutover_version: u16 = 307;
pub const dag_merge_producer_progress_version: u16 = 308;
pub const dag_donor_merge_admission_version: u16 = 309;
pub const quepaxa_logical_publication_version: u16 = 310;
pub const replicated_subscription_version: u16 = 311;
pub const subscription_credential_issuer_version: u16 = 312;
pub const graph_history_completion_version: u16 = 313;
/// Retrying a relational retirement changes its catalog compare generation.
pub const relational_retirement_retry_version: u16 = 314;
/// Durable tenant writer barriers in row-policy definitions.
pub const tenant_writer_version: u16 = relational_retirement_retry_version + 1;
/// Catalog changes take the index of the Raft entry that produced them.
/// All metadata voters must agree before a later command can use that fence.
pub const entry_catalog_revision_version: u16 = 316;
/// Per-replica file reservations and root-attested installed receipts.
pub const managed_table_file_version: u16 = 317;
pub const managed_table_birth_version: u16 = 318;
/// Hidden managed table ranges pin an authoritative storage placement policy.
pub const managed_table_placement_version: u16 = 319;
/// Managed table birth owns every provisional range before placement.
pub const managed_table_range_reservation_version: u16 = 320;
/// Store-root-signed initial encrypted replica selections.
pub const managed_replica_cohort_version: u16 = 321;
/// File receipts can authorize the committed pending replica cohort.
pub const managed_cohort_file_version: u16 = 322;
/// Enrolled stores can resume an exact file reservation under a fresh reporter.
pub const managed_file_provision_ticket_version: u16 = 323;
/// Stores can discover their retained file reservations by bounded signed page.
pub const managed_file_work_page_version: u16 = 324;
/// Multi-range managed cohorts sign the shard count used to derive row bounds.
pub const managed_cohort_row_bounds_version: u16 = 325;
/// Commit the verified initial file enrollments as one managed catalog decision.
pub const managed_table_seal_version: u16 = 326;
/// Allow an installed managed table to advance its row-grant revision.
pub const managed_table_grant_revision_version: u16 = 327;
pub const managed_table_publish_version: u16 = 328;
pub const managed_sql_reservation_version: u16 = 329;
pub const managed_document_paths_version: u16 = 330;
pub const managed_relational_columns_version: u16 = 331;
pub const managed_field_roles_version: u16 = 332;
/// Cluster restore plans can bind artifact sources across a verified cut.
pub const restore_audience_bindings_version: u16 = 333;
/// Generated DAG cohorts persist the journal choice for recovery.
pub const graph_publication_journal_version: u16 = 334;
/// Store-root enrollment can retain a verifier for post-quantum proofs.
pub const pq_store_root_version: u16 = 335;
/// Retained checkpoint proof floors and voter approvals.
pub const managed_checkpoint_pq_version: u16 = 336;
/// The managed table enrollment can pin the Lite file cipher in its policy.
pub const managed_table_file_cipher_version: u16 = 337;
/// An authenticated cohort restore can bind the one selected table.
pub const restore_single_audience_binding_version: u16 = 338;
/// Native empty-target acceptance can carry an enrolled ML-DSA-87 proof.
pub const native_restore_mldsa87_version: u16 = 339;
/// Logical subscription bootstrap and page proofs can require ML-DSA-87.
pub const replication_bootstrap_mldsa87_version: u16 = 340;
/// Raft can durably admit the signed readiness of an encrypted native primary.
pub const native_primary_readiness_version: u16 = 341;
/// Private native encrypted table and range reservations.
pub const native_primary_birth_version: u16 = 342;
/// Metadata Raft persists verified mounted-range evidence for publication.
pub const native_primary_mount_version: u16 = 343;
/// Metadata Raft can publish the native encrypted serving routes together.
pub const native_primary_publication_version: u16 = 344;
/// Public catalog mutations and native encrypted reservations share the default namespace.
pub const native_primary_public_create_version: u16 = 345;
/// Durable retirement intents withdraw published native primary routes.
pub const native_primary_retirement_version: u16 = 346;
/// Metadata Raft records a range fence only after all voters attest apply.
pub const native_primary_fenced_range_version: u16 = 347;
/// Every metadata responder suppresses these native owners after fencing.
pub const native_primary_drain_version: u16 = 348;
/// Metadata Raft stores verified acknowledgements for closed native owners.
pub const native_primary_drain_receipt_version: u16 = 349;
/// Completed encrypted retirements release names and reserve a fresh identity.
pub const native_primary_name_release_version: u16 = 350;
/// Private native encrypted table reservations can bind a backup manifest.
pub const native_primary_restore_reservation_version: u16 = 351;
pub const native_primary_restore_verification_version: u16 = 352;
/// Canceled restores retain hidden owner cleanup identity in metadata Raft.
pub const native_primary_restore_cleanup_version: u16 = 353;
/// Signed restore jobs persist the verifier identities alongside the archive.
pub const signed_native_backup_restore_version: u16 = 354;
/// Hosted initial FK child receipts can require an enrolled ML-DSA-87 verifier.
pub const initial_child_mldsa87_version: u16 = 355;
/// Once a signed native restore is admitted, fresh native restores require signatures.
pub const native_restore_manifest_required_version: u16 = 356;
/// A managed table enrollment can pin both initial wrapping key IDs.
pub const managed_initial_wrapping_keys_version: u16 = 357;
/// A managed replica can reserve a successor wrapping-key rotation.
pub const managed_file_rotation_version: u16 = 358;
/// Version 359 is reserved. Managed cutover decisions require an
/// enrolled ML-DSA-87 countersignature.
pub const managed_file_rotation_cutover_pq_version: u16 = 360;
/// A fenced rotation can submit its decision after restarting the same root.
pub const managed_file_rotation_resumable_version: u16 = 361;
/// A managed replica can attest that its successor is durably selected.
pub const managed_file_rotation_selection_version: u16 = 362;
/// A selected managed replica rotation can authorize another rotation.
pub const managed_file_successive_rotation_version: u16 = 363;
/// Mounted storage owners discover and service authorized rotation work.
pub const managed_file_live_rotation_version: u16 = 364;
/// A recipient can resolve explicit successor wrapping IDs from an authorized checkpoint reservation.
pub const managed_file_received_rotation_version: u16 = 365;
/// The operator can reserve a checkpoint durably captured on the target.
pub const managed_file_local_rotation_version: u16 = 366;
/// A cancelled rotation can release its slot after authenticated recovery.
pub const managed_file_rotation_cancel_recovery_version: u16 = 367;
/// Store installation acknowledgments can carry the enrolled ML-DSA-87 countersignature.
pub const managed_file_installation_pq_version: u16 = 368;
/// Enrolled retirement workers must countersign fresh physical unlink ACKs.
pub const initial_fk_retirement_pq_version: u16 = 369;
/// SQL relation boot requests can carry an ML-DSA-87 binding countersignature.
pub const sql_binding_pq_version: u16 = 370;
/// Enrolled native and Raft index owners countersign fresh publication ACKs,
/// standalone physical audits, source batches, target claims, source closures
/// and consumption receipts.
pub const index_ack_pq_version: u16 = 371;
/// Source stage and physical acknowledgment countersignatures. Older bootstrap
/// enrollments alone do not require upgraded participant receipts.
pub const replication_receipts_mldsa87_version: u16 = 372;
/// Native parent and source receipts for FK generation and retirement.
pub const fk_generation_pq_version: u16 = 373;
// Terminal native FK receipts can retire the transient read layout.
pub const native_fk_finalization_version: u16 = 374;
// Registry-owned relational activation pages may include native participants.
pub const relational_activation_commit_version: u16 = 375;
/// Boot-bound SQL images for hidden unlogged FK creation.
pub const native_initial_child_version: u16 = 376;
// Atomic cancellation of a private unlogged FK plan after a signed owner loss.
pub const lost_initial_child_version: u16 = 377;
/// Enrolled Raft owners countersign logical publication collection receipts.
pub const logical_collection_pq_version: u16 = 378;
/// Publication installation and transaction capture share one owner roster.
pub const logical_capture_pq_version: u16 = 379;
/// Enrolled schema owners countersign validation and bootstrap evidence.
pub const schema_validation_pq_version: u16 = 380;
/// Schema admission checks the originating SQL statement before staging work.
pub const fenced_schema_validation_version: u16 = 381;
/// Managed SQL routes bind signed grants to the same catalog cut as role closure.
pub const managed_sql_grant_cut_version: u16 = 382;
pub const managed_document_confirmation_version: u16 = 383;
/// Native reporter admission requires the enrolled ML-DSA verifier.
pub const native_reporter_pq_version: u16 = 384;
/// Surviving FK parents must attest retirement before a lost private child is removed.
pub const remote_parent_loss_version: u16 = 385;
/// A registered unclean parent boot can fence its own unlogged FK work.
pub const parent_boot_loss_version: u16 = 386;
/// Split publication, successor readiness, QuePaxa schema replay and native
/// Raft return require an enrolled ML-DSA-87 proof alongside the classical
/// root signature.
pub const consensus_proof_version: u16 = 387;
/// SELinux authority updates and approvals carry mandatory ML-DSA-87
/// verifiers and signatures, including reenrollment after withdrawal.
pub const sql_selinux_approval_version: u16 = 388;
/// QuePaxa successor plans retain the authenticated initial placement
/// proof of a published relation after its private reservation is released.
pub const quepaxa_generation_successor_version: u16 = 389;
/// Signed successor intents and archived proof chains are mutually
/// dependent. Older voters cannot decode the transition or its snapshot.
pub const managed_checkpoint_successor_version: u16 = 390;
/// The receiver validates the source and locally publishes a transferred
/// vector candidate only after applying its owning document.
pub const split_vector_bootstrap_version: u16 = 391;
/// Version 2 merge records seal base vector producers before snapshotting.
pub const guarded_vector_merge_version: u16 = 392;
/// SQL index publication and retirement retain the originating command
/// fence in the plan or catalog journal and record its effect at admission.
/// TEMP and UNLOGGED owner proofs also require the initialized physical
/// image verifier, including UNLOGGED work admitted without a SQL fence.
pub const index_command_fence_version: u16 = 393;
/// A superseding native boot can record lost native work before its old
/// owner is retired. Every metadata voter must understand the loss record.
pub const lost_native_settlement_version: u16 = 394;
/// New native returns require every voter to understand the protected cut
/// and its retained receipt. Historical clear entries keep their decoder.
pub const native_return_cutover_version: u16 = 400;
/// Private UNLOGGED foreign keys register the child's initial binding in
/// the boot lifetime directory before acquiring parent generations.
pub const native_fk_lifetime_version: u16 = 401;
/// Require every new statement voter to understand dual-pin proofs and
/// their paged witnesses, including the two-parent publication decision.
pub const statement_version: u16 = 402;
/// Scoped CDC checkpoints retain the provider commit time and the
/// observation of destination completion in the same catalog transition.
pub const stream_progress_version: u16 = @import("source_control.zig").stream_progress_protocol_version;
/// Stateless prepared decisions spanning activated and ordinary ranges.
pub const mixed_statement_version: u16 = 404;
/// A graph definition may carry Datalog rules. A voter that predates this
/// rejects the field when it parses the definition.
pub const graph_rules_version: u16 = 405;
pub const current_version: u16 = graph_rules_version;

/// Decoder floor of a stored graph definition. A match on the field name
/// alone can only raise the floor. An escaped key could spell the field
/// without matching, so any escape raises it too.
pub fn graphDefinitionDecoder(source_json: []const u8) u16 {
    const carries_rules = std.mem.indexOf(u8, source_json, "\"rules") != null or std.mem.indexOf(u8, source_json, "\\u") != null;
    return if (carries_rules) graph_rules_version else graph_definition_version;
}

test "graph definitions with rules need the rules decoder" {
    try std.testing.expectEqual(graph_definition_version, graphDefinitionDecoder("{\"labels\":[]}"));
    try std.testing.expectEqual(graph_rules_version, graphDefinitionDecoder("{\"labels\":[],\"rules\":\"p(X) :- q(X).\"}"));
    try std.testing.expectEqual(graph_rules_version, graphDefinitionDecoder("{\"labels\":[],\"rules_key_property\":\"id\"}"));
    try std.testing.expectEqual(graph_rules_version, graphDefinitionDecoder("{\"labels\":[],\"\\u0072ules\":\"\"}"));
}

pub fn indexPublicationBeginVersion(scoped: bool) u16 {
    return if (scoped) index_command_fence_version else index_publication_head_version;
}

pub const activation_prefix = "\x00\x00__metadata__:topology_activation_v1:";

pub fn activationKey(buf: []u8, group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, activation_prefix ++ "{d}", .{group_id});
}
pub const pg_publication_version: u16 = @import("pg_publication.zig").protocol_version;
pub const changefeed_control_version: u16 = @import("changefeed_control.zig").protocol_version;
pub const source_control_version: u16 = @import("source_control.zig").protocol_version;
pub const sql_completion_admission_version: u16 = 78;
pub const sql_completion_owner_version: u16 = 71;
pub const sql_completion_reference_version: u16 = 69;

/// Main's privacy v82 meaning is new relative to this branch's reader v82.
/// The merged serving profile admits it only through coordinated floor176.
pub const privacy_version: u16 = 214;
pub fn usesPrivacy(indexes_json: []const u8) bool {
    return std.mem.indexOf(u8, indexes_json, "\"_privacy\"") != null or std.mem.indexOf(u8, indexes_json, "_privacy_document") != null;
}
/// Conservative admission over canonical stored JSON, shared by catalog and
/// direct table writers so neither entry path can bypass the decoder floor.
pub fn usesResolverRecords(indexes_json: []const u8) bool {
    return std.mem.indexOf(u8, indexes_json, "_resolver_record_store") != null or std.mem.indexOf(u8, indexes_json, "projection_only") != null or std.mem.indexOf(u8, indexes_json, "authority_table_id") != null;
}
pub fn usesResolverNamespaces(indexes_json: []const u8) bool {
    return std.mem.indexOf(u8, indexes_json, "_resolver_namespaces") != null or std.mem.indexOf(u8, indexes_json, "namespace_owned") != null or std.mem.indexOf(u8, indexes_json, "resolvers") != null or std.mem.indexOf(u8, indexes_json, "_resolver_curation") != null or std.mem.indexOf(u8, indexes_json, "_curation_proposals") != null;
}

/// The combined v180 decoder adds graph definitions and main's transaction
/// sessions alongside SQL controls, preserving published main tags 0..82.
pub const transaction_sessions_version: u16 = 218;
pub const graph_definition_version: u16 = 218;
pub const relation_mutation_version: u16 = 33;
pub const relation_publication_version: u16 = 32;
pub const relation_reconciliation_version: u16 = 31;
pub const object_table_engine_version: u16 = 30;
/// Unified main-v83 query-artifact ownership/cleanup plus complete SQL profile.
pub const lake_index_catalog_version: u16 = 217;
pub const durable_activation_version: u16 = 9;
pub const store_report_update_version: u16 = 8;
// Preflight and final append require the same complete decoder capability.
pub const relational_integrity_topology_version: u16 = coordinated_lifecycle_version;
pub const coordinated_lifecycle_version: u16 = 11;
pub const table_storage_metadata_version: u16 = 11;
pub const source_scope_version: u16 = 11;
pub const restore_job_admission_version: u16 = 5;
pub const restore_job_expiry_version: u16 = 6;
pub const system_catalog_version: u16 = 7;
pub const system_catalog_drop_version: u16 = 21;
pub const sql_setting_catalog_version: u16 = 12;
pub const sql_row_policy_catalog_version: u16 = 13;
pub const sql_row_policy_publication_version: u16 = 14;
// Generation table locks carry a typed owner discriminant from v19 onward;
// an older metadata voter would persist the former untyped lock and permit
// schema finalization through an active immutable publication cut.
pub const fk_generation_publication_version: u16 = 19;
pub const fk_initial_create_version: u16 = 19;
pub const store_root_uuid_decoder_version: u16 = 17;
pub const store_root_signing_decoder_version: u16 = 18;
pub const store_root_enrollment_version: u16 = 19;
pub const ordered_merge_artifact_version: u16 = 20;
/// Minimum decoder capability required by the atomic create/drop wire format.
/// Later, unrelated metadata features must not unnecessarily stop table DDL
/// when a membership change temporarily includes a lower-capability peer.
pub const atomic_table_topology_version: u16 = 3;
/// Decoder capability required only when lifecycle entries carry table CAS
/// preconditions.
pub const extension_lifecycle_table_cas_version: u16 = 4;

/// Creating thousands of Raft groups is an operational workflow, not one
/// catalog request. Keep one create bounded in CPU, memory, and log growth.
pub const max_initial_ranges: u32 = 1024;

/// Canonical table definitions are copied into the Raft log and replication
/// messages. A small explicit ceiling prevents one request from monopolizing
/// the metadata runtime while retaining ample room for schemas and indexes.
pub const max_create_definition_bytes: usize = 2 * 1024 * 1024;

/// Defense in depth on the final encoded Raft command. This includes the
/// definition, generated range records, and codec overhead.
pub const max_transition_command_bytes: usize = 3 * 1024 * 1024;
pub const max_native_snapshot_page_bytes: usize = max_transition_command_bytes - 128 * 1024;
/// Multi-command catalog workflows emit legacy primitive entries as one
/// locally atomic Raft batch. Encoded bytes, rather than an arbitrary entry
/// count, are the resource and replication bound: compact removals for a valid
/// high-shard table must not fail solely because they cross a count threshold.
pub const max_legacy_reconciliation_batch_bytes: usize = max_transition_command_bytes;
/// Every legacy transition frame contains a one-byte tag and at least one
/// u64 identity. Combine the wire-derived maximum with an explicit in-memory
/// materialization ceiling: the compatibility path temporarily owns both
/// command unions and encoded frames. 64K retains ample headroom above the
/// largest supported initial topology while preventing a damaged catalog
/// from creating a disproportionately large transient allocation.
pub const min_legacy_transition_command_bytes: usize = @sizeOf(u8) + @sizeOf(u64);
pub const max_legacy_reconciliation_commands: usize =
    @min(64 * 1024, max_legacy_reconciliation_batch_bytes / min_legacy_transition_command_bytes);
/// Largest legacy v1 membership vector that could fit in a command accepted
/// by the topology proposal path. The decoder checks this before allocating,
/// so a corrupt persisted frame cannot turn a compact metadata entry into an
/// unbounded second allocation during apply.
pub const max_legacy_drop_range_count: usize = max_transition_command_bytes / @sizeOf(u64);

/// Physical creates advance the table transition fence. A scoped CREATE
/// returns the committed system catalog revision in its mutation result.
pub const CreationFence = union(enum) {
    transition: u64,
    catalog: u64,
};

pub const CreateReceipt = struct {
    table_id: u64,
    fence: CreationFence,

    pub fn dropTarget(self: CreateReceipt, name: []const u8) DropTarget {
        return .{ .name = name, .expected_table_id = self.table_id, .creation_fence = self.fence };
    }
};

/// Physical binding captured by public name resolution before forwarding.
pub const DropTarget = struct {
    name: []const u8,
    expected_table_id: ?u64 = null,
    creation_fence: ?CreationFence = null,

    pub fn check(self: DropTarget, actual: u64) !void {
        if (self.creation_fence != null and self.expected_table_id == null) return error.TableGenerationChanged;
        if (self.expected_table_id) |expected| {
            if (expected == 0 or expected != actual) return error.TableGenerationChanged;
        }
    }

    /// A legacy physical name can yield the same table ID after recreation.
    /// Never compensate a create on the strength of that ID alone.
    pub fn checkCreation(self: DropTarget, transition: u64, catalog: ?u64) !void {
        const fence = self.creation_fence orelse return;
        switch (fence) {
            .transition => |expected| if (expected == 0 or expected != transition) return error.TableDropBindingChanged,
            .catalog => |expected| if (expected == 0 or expected != catalog) return error.TableDropBindingChanged,
        }
    }
};

/// Exact post-commit cleanup contract returned by an in-process leader. Across
/// HTTP the receipt is deliberately O(1), and `group_ids` is empty: every Raft
/// replica owner independently stages a durable group-retirement intent at
/// replica-catalog removal. Older leaders' vectors are skipped without
/// materializing them, retaining wire compatibility with bounded memory.
pub const DropResult = struct {
    table_id: u64,
    expected_transition_generation: u64,
    group_ids: []u64,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.group_ids);
        self.* = undefined;
    }

    pub fn cleanupContract(self: @This()) DropCleanupContract {
        return .{
            .table_id = self.table_id,
            .expected_transition_generation = self.expected_transition_generation,
            .group_ids = self.group_ids,
        };
    }
};

/// Borrowed storage-cleanup view of a committed drop. Keeping ownership out of
/// the callback ABI lets request handlers retain and free the routed result.
pub const DropCleanupContract = @import("antfly_local_sources").api_table_drop_contract.DropCleanupContract;

pub const range_membership_digest_len = std.crypto.hash.sha2.Sha256.digest_length;

/// Fixed-size proof of the exact range ids owned by a table at admission.
/// The generation fence detects legitimate concurrent membership changes;
/// this digest additionally detects a missing or corrupt derived index.
pub const RangeMembership = struct {
    count: u64,
    digest: [range_membership_digest_len]u8,

    pub fn eql(lhs: RangeMembership, rhs: RangeMembership) bool {
        return lhs.count == rhs.count and
            std.crypto.timing_safe.eql(@TypeOf(lhs.digest), lhs.digest, rhs.digest);
    }
};

pub const RangeMembershipAccumulator = struct {
    count: u64 = 0,
    xor_digest: [range_membership_digest_len]u8 = @as([range_membership_digest_len]u8, @splat(0)),

    pub fn add(self: *@This(), range_group_id: u64) !void {
        if (self.count == std.math.maxInt(u64)) return error.RangeMembershipOverflow;
        self.toggle(range_group_id);
        self.count += 1;
    }

    pub fn remove(self: *@This(), range_group_id: u64) !void {
        if (self.count == 0) return error.RangeMembershipUnderflow;
        self.toggle(range_group_id);
        self.count -= 1;
    }

    fn toggle(self: *@This(), range_group_id: u64) void {
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update("antfly-table-range-membership-entry-v1");
        var encoded: [@sizeOf(u64)]u8 = undefined;
        std.mem.writeInt(u64, &encoded, range_group_id, .little);
        hasher.update(&encoded);
        const contribution = hasher.finalResult();
        for (&self.xor_digest, contribution) |*byte, value| byte.* ^= value;
    }

    pub fn finish(self: @This(), table_id: u64) RangeMembership {
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update("antfly-table-range-membership-v1");
        var encoded: [@sizeOf(u64)]u8 = undefined;
        std.mem.writeInt(u64, &encoded, table_id, .little);
        hasher.update(&encoded);
        std.mem.writeInt(u64, &encoded, self.count, .little);
        hasher.update(&encoded);
        hasher.update(&self.xor_digest);
        return .{ .count = self.count, .digest = hasher.finalResult() };
    }
};

test "range membership is order independent and table scoped" {
    var lhs: RangeMembershipAccumulator = .{};
    try lhs.add(301);
    try lhs.add(302);
    var rhs: RangeMembershipAccumulator = .{};
    try rhs.add(302);
    try rhs.add(301);
    try std.testing.expect(lhs.finish(7).eql(rhs.finish(7)));
    try std.testing.expect(!lhs.finish(7).eql(rhs.finish(8)));
    try rhs.add(303);
    try std.testing.expect(!lhs.finish(7).eql(rhs.finish(7)));
}

/// One bound for producer admission, command framing and durable projection.
pub const max_activation_bytes: usize = 1024;

/// Replicated proof that this exact incarnation and membership can decode a
/// protocol. Terms are deliberately excluded: elections do not undo activation.
pub const Activation = struct {
    version: u16,
    incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    member_count: u32,
    membership_fingerprint: @import("reallocation_request.zig").MembershipFingerprint,

    // The complete statement decoder requires an all-member observation.
    // Raft checks the versioned header and QuePaxa its own enrollment.
    statement_decoder_v1: bool = false,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (.{ "version", "incarnation", "member_count", "membership_fingerprint" }) |key| {
            try writer.objectField(key);
            try writer.write(@field(self, key));
        }
        if (self.statement_decoder_v1) {
            try writer.objectField("statement_decoder_v1");
            try writer.write(true);
        }
        try writer.endObject();
    }

    pub fn validStatementVotes(self: @This()) bool {
        return !self.statement_decoder_v1 or self.version >= statement_version;
    }

    pub fn satisfies(self: @This(), required: @This()) bool {
        if (!self.validStatementVotes() or !required.validStatementVotes()) return false;
        return (!required.statement_decoder_v1 or self.statement_decoder_v1) and
            self.version >= required.version and self.member_count == required.member_count and
            std.meta.eql(self.incarnation, required.incarnation) and
            std.meta.eql(self.membership_fingerprint, required.membership_fingerprint);
    }
};

test "metadata raft apply store statement frontier mounted split requires statement decoder proof for the exact roster" {
    const a = std.testing.allocator;
    const statement = Activation{
        .version = statement_version,
        .incarnation = "0123456789abcdef0123456789abcdef".*,
        .member_count = 3,
        .membership_fingerprint = @splat(7),
        .statement_decoder_v1 = true,
    };
    const old = try std.json.Stringify.valueAlloc(a, .{
        .version = statement.version,
        .incarnation = statement.incarnation,
        .member_count = statement.member_count,
        .membership_fingerprint = statement.membership_fingerprint,
        .statement_split_v5 = true,
    }, .{});
    defer a.free(old);
    try std.testing.expectError(error.InvalidProofActivation, decodeActivation(a, old));
    // A named vote from a pre-proof decoder is not reusable, even if
    // every voter and the numeric floor for another feature match.
    for ([_]u16{ 399, native_return_cutover_version, native_fk_lifetime_version }) |former| {
        var legacy = statement;
        legacy.version = former;
        try std.testing.expect(!legacy.satisfies(statement));
        try std.testing.expect(!legacy.validStatementVotes());
    }
    var obsolete = statement;
    obsolete.version = statement_version - 1;
    try std.testing.expect(!obsolete.satisfies(obsolete));
    try std.testing.expect(!obsolete.satisfies(statement));
    try std.testing.expect(!statement.satisfies(obsolete));
    const stale = try std.json.Stringify.valueAlloc(a, obsolete, .{});
    defer a.free(stale);
    try std.testing.expectError(error.InvalidProofActivation, decodeActivation(a, stale));
    {
        const activation = statement;
        const bytes = try std.json.Stringify.valueAlloc(a, activation, .{});
        defer a.free(bytes);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "statement_decoder_v1") != null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, "mounted_split_v1") == null);
        const parsed = try std.json.parseFromSlice(Activation, a, bytes, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.satisfies(statement));
    }
    var other = statement;
    other.membership_fingerprint[0] ^= 1;
    try std.testing.expect(!other.satisfies(statement));
    other = statement;
    other.incarnation[0] = 'a';
    try std.testing.expect(!other.satisfies(statement));
    other = statement;
    other.statement_decoder_v1 = false;
    try std.testing.expect(!other.satisfies(statement));
    other.version = stream_progress_version;
    try std.testing.expect(!other.satisfies(statement));
    other.statement_decoder_v1 = true;
    try std.testing.expect(other.satisfies(statement));
    try std.testing.expect(!statement.satisfies(other));
    other = statement;
    other.version = statement_version - 1;
    try std.testing.expect(!other.satisfies(statement));
}

pub fn decodeActivation(alloc: std.mem.Allocator, raw: []const u8) !Activation {
    if (raw.len > max_activation_bytes) return error.InvalidProofActivation;
    const parsed = record_reader.parseFromSlice(Activation, alloc, raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidProofActivation,
    };
    defer parsed.deinit();
    const value = parsed.value;
    if (!value.validStatementVotes() or value.version == 0 or value.version > current_version or value.member_count == 0 or
        (value.version >= entry_catalog_revision_version and std.mem.allEqual(u8, &value.membership_fingerprint, 0)) or
        !@import("antfly_local_sources").metadata_incarnation.isValid(value.incarnation))
        return error.InvalidProofActivation;
    return value;
}

/// Preserve the first PQ enrollment decoder and every subsequent floor.
/// Incremental replay may update the activation without touching the rows
/// whose proofs depend on it, including native restores and checkpoint grants.
/// A new voter set may re-activate the same protocol in this incarnation.
pub fn requireRetainedProofActivation(alloc: std.mem.Allocator, before: ?[]const u8, after: ?[]const u8) !void {
    const next = if (after) |bytes| try decodeActivation(alloc, bytes) else null;
    const prior = try decodeActivation(alloc, before orelse return);
    if (prior.version < pq_store_root_version) return;
    const replacement = next orelse return error.InvalidProofActivation;
    if (replacement.version < prior.version or !std.meta.eql(prior.incarnation, replacement.incarnation))
        return error.InvalidProofActivation;
}

test "metadata table topology protocol preserves ML-DSA activation from the first enrollment decoder" {
    const a = std.testing.allocator;
    var activation: Activation = .{
        .version = entry_catalog_revision_version - 1,
        .incarnation = "11111111111111111111111111111111".*,
        .member_count = 3,
        .membership_fingerprint = @splat(0),
    };
    const legacy = try std.json.Stringify.valueAlloc(a, activation, .{});
    defer a.free(legacy);
    try requireRetainedProofActivation(a, null, legacy);
    activation.version = entry_catalog_revision_version;
    const missing = try std.json.Stringify.valueAlloc(a, activation, .{});
    defer a.free(missing);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, legacy, missing));

    activation.membership_fingerprint = @splat(7);
    activation.version = pq_store_root_version - 1;
    var previous = try std.json.Stringify.valueAlloc(a, activation, .{});
    defer a.free(previous);
    try requireRetainedProofActivation(a, previous, null);
    while (activation.version < current_version) {
        activation.version += 1;
        const active = try std.json.Stringify.valueAlloc(a, activation, .{});
        errdefer a.free(active);
        try requireRetainedProofActivation(a, previous, active);
        try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, active, previous));
        try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, active, null));
        a.free(previous);
        previous = active;
    }
}

test "metadata table topology protocol preserves ML-DSA proof requirements across replay" {
    const a = std.testing.allocator;
    var value: Activation = .{
        .version = managed_file_installation_pq_version - 1,
        .incarnation = "11111111111111111111111111111111".*,
        .member_count = 3,
        .membership_fingerprint = @splat(7),
    };
    const historic = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(historic);
    value.version = managed_file_installation_pq_version;
    const installation = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(installation);
    value.version = initial_fk_retirement_pq_version;
    const retirement = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(retirement);
    value.version = sql_binding_pq_version;
    const binding = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(binding);
    value.version = index_ack_pq_version;
    const index_ack = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(index_ack);
    value.version = replication_receipts_mldsa87_version;
    const receipts = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(receipts);
    value.version = lost_initial_child_version;
    const before_collection = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(before_collection);
    value.version = logical_collection_pq_version;
    const collection = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(collection);
    value.version = logical_capture_pq_version;
    const capture = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(capture);
    value.version = schema_validation_pq_version;
    const schema = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(schema);
    try requireRetainedProofActivation(a, capture, schema);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, schema, capture));
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, schema, null));
    try requireRetainedProofActivation(a, collection, capture);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, capture, collection));
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, capture, null));
    try requireRetainedProofActivation(a, before_collection, collection);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, collection, before_collection));
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, collection, null));
    try requireRetainedProofActivation(a, index_ack, receipts);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, receipts, index_ack));
    try requireRetainedProofActivation(a, binding, index_ack);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, index_ack, binding));
    try requireRetainedProofActivation(a, retirement, binding);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, binding, retirement));
    try requireRetainedProofActivation(a, null, historic);
    try requireRetainedProofActivation(a, historic, installation);
    try requireRetainedProofActivation(a, installation, retirement);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, installation, historic));
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, retirement, installation));
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, retirement, null));
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, retirement, "{}"));
    value.member_count = 5;
    value.membership_fingerprint = @splat(9);
    const expanded = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(expanded);
    try requireRetainedProofActivation(a, index_ack, expanded);
    value.incarnation[0] = '2';
    const foreign = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(foreign);
    try std.testing.expectError(error.InvalidProofActivation, requireRetainedProofActivation(a, expanded, foreign));
}

/// Resumable report generations and bounded retired-page collection.
pub const store_report_baseline_version: u16 = 10;

/// Atomic, bounded acknowledgements for local schema migration readiness.
pub const schema_progress_batch_version: u16 = 10;

test "metadata table topology protocol keeps resolver qualification beyond named types" {
    try std.testing.expect(resolver_namespaces_version > sql_type_version);
    try std.testing.expect(current_version >= resolver_namespaces_version);
}
