# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Keep retained key identities inside the storage owner and its verifier."""

import unittest

from test_zig_scratch_policy import ROOT, function_flow

SERVER = ROOT / "antfly/src"
RAFT = SERVER / "raft/storage"
STANDBY = SERVER / "storage/hot_standby"


class RetainedReceipts(unittest.TestCase):
    def test_snapshot_keys_follow_file_authentication_without_an_audit(self):
        encryption = (RAFT / "snapshot_payload_encryption.zig").read_text()
        opening = function_flow(encryption, "initWrapped")
        order = [
            opening.index("crypto.unlock("),
            opening.index("cipher.openAt(crypto.header_domain"),
            opening.index("return.{.file=file"),
            opening.index(".envelope=tryFileReceipt.authenticated(key.dependency)"),
        ]
        self.assertEqual(order, sorted(order))
        self.assertIn(
            ".envelope=opened.envelope", function_flow(encryption, "finishAudit")
        )
        writing = function_flow(encryption, "writeFile")
        self.assertLess(
            writing.index("trysealReceipt("),
            writing.index("tryFileReceipt.authenticated(issued.dependency)"),
        )
        for operation in (opening, writing):
            self.assertNotIn("common_secret_record.decode(", operation)
        codec = (
            ROOT / "antfly-embedded/src/storage/raft_snapshot_cipher.zig"
        ).read_text()
        self.assertIn(".wrapTracked(", function_flow(codec, "wrap"))
        self.assertIn("constdependency=trykeyEnvelope(", function_flow(codec, "unlock"))

        storage = (RAFT / "snapshot_payload_store.zig").read_text()
        publish = function_flow(storage, "stageArtifactImpl")
        self.assertIn("envelope=sealed.envelope", publish)
        collision = publish[publish.index("error.PathAlreadyExists=>") :]
        self.assertLess(
            collision.index("existing.receipt,published"),
            collision.index("envelope=existing.envelope"),
        )
        for method in ("openManagedBody", "readVerified", "finishWithContext"):
            self.assertIn("tryself.retained.enroll(", function_flow(storage, method))
        logical = storage.split("pub const PayloadReceipt = struct {", 1)[1].split(
            "\n};", 1
        )[0]
        self.assertNotIn("FileReceipt", logical)

    def test_raft_writers_keep_private_stages_until_the_installed_file_is_bound(self):
        storage = (RAFT / "snapshot_payload_store.zig").read_text()
        rotation = (RAFT / "snapshot_rotation.zig").read_text()
        for source, method in (
            (storage, "stageArtifactImpl"),
            (storage, "publishCopy"),
            (rotation, "run"),
        ):
            with self.subTest(method=method):
                flow = function_flow(source, method)
                self.assertIn("snapshot_files.discardStaging(", flow)
                self.assertNotIn("snapshot_files.discardFile(", flow)
                operations = [
                    flow.index("snapshot_files.pinStaging("),
                    flow.index("candidate.requireCurrent("),
                    flow.index("Dir.rename"),
                    flow.index("snapshot_files.rebindStaging("),
                ]
                self.assertEqual(operations, sorted(operations))
        stage = function_flow(storage, "stageArtifactImpl")
        self.assertIn("verifyTransferFile(alloc,.{.staged=candidate}", stage)
        rollback = function_flow(storage, "discard")
        self.assertIn("if(!self.installed)return;", rollback)
        self.assertIn("self.version)", rollback)
        delete = function_flow(storage, "deleteVersion")
        self.assertLess(
            delete.index("snapshot_files.sameVersion(installed,current)"),
            delete.index("snapshot_files.discardFile("),
        )

    def test_backup_handles_register_their_actual_envelopes_by_construction(self):
        codec = (ROOT / "antfly-embedded/src/storage/encrypted_backup.zig").read_text()
        header = codec.split("const Header = struct {", 1)[1]
        reading = function_flow(header, "read")
        self.assertLess(
            reading.index("owner.unlock("), reading.index("dependency.register(alloc)")
        )
        self.assertNotIn("initScopedWithKeyId", codec)
        self.assertIn("self.registration.deinit()", function_flow(header, "deinit"))
        writing = function_flow(codec, "initWithOptions")
        self.assertLess(
            writing.index("wrapTracked("), writing.index("wrapped.dependency.register(")
        )
        projection = function_flow(codec, "fromVerified")
        self.assertIn("header.registration.value.register(alloc)", projection)
        self.assertIn(
            "actual.identity.eql(expected)", function_flow(codec, "verifiedFor")
        )
        files = (ROOT / "antfly-embedded/src/common/backup_files.zig").read_text()
        self.assertIn("self.archive.verifiedFor(", function_flow(files, "reportJson"))
        self.assertIn(
            "scanned.archive.verifiedFor(", function_flow(files, "verifyAuthSeed")
        )
        staged = function_flow(files, "writeArchive")
        for operation in (
            "sealWithCipherControlled",
            "rekeyWithCipherControlled",
            "rewrapControlled",
        ):
            self.assertRegex(staged, rf"trycodec\.{operation}\([^;]*,cancellation\)")
            transform = function_flow(codec, operation)
            self.assertLess(
                transform.rindex("trycancellation.check();"),
                transform.index(".register(alloc)"),
            )
        self.assertLess(
            staged.index("deferdestination_key.deinit()"),
            staged.index("trystaged.publishChecked(io,cancellation,null);"),
        )
        runtime = (SERVER / "metadata/runtime.zig").read_text()
        self.assertIn(
            "self.publication=self.server.writeAgentBackup(",
            function_flow(runtime, "writeBackup"),
        )
        self.assertLess(
            runtime.index("activation_tasks.cancel("),
            runtime.index("if (activation.publication)"),
        )
        opener = codec.split("pub const Opener = struct {", 1)[1]
        for method in ("init", "initScoped"):
            self.assertIn("Header.read(", function_flow(opener, method))
        indexed = codec.split("pub const IndexedFile = struct {", 1)[1]
        self.assertIn("Header.read(", function_flow(indexed, "scan"))
        self.assertIn(
            "self.header.registration.value", function_flow(indexed, "dependency")
        )
        self.assertNotIn("capture_key_evidence", indexed)
        staging = (
            ROOT / "antfly-embedded/src/storage/lite/restore_staging.zig"
        ).read_text()
        self.assertIn(
            "opened.dependency().dupe(", function_flow(staging, "inspectInput")
        )

    def test_portable_restore_borrows_one_budget_until_verified_publication(self):
        root = ROOT / "antfly-embedded/src"
        publish = function_flow(
            (root / "cmd/lite.zig").read_text(), "publishRestoreFromSourceFileLocked"
        )
        encrypted = "importEncryptedPortableFileIntoUnpublishedEmptyWithCancellation"
        for operation in (
            "validateLiteRestoreArchive",
            encrypted,
            "finalizeRestoredLiteDbControlled",
            "populateUnpublishedLiteDbFromPortableFileControlled",
        ):
            self.assertRegex(publish, rf"\.{operation}\([^;]*,budget\.token\(\),?\)")
        # The captured receipt outlives the staged writer. A retry or deadline
        # releases it without bypassing verification of the closed generation.
        order = [
            publish.index("deferif(dependency)"),
            publish.index("trystore.captureGenerationKey("),
            publish.index("dependency=key.registration"),
            publish.rindex("tryverifyClosedRestore("),
            publish.rindex("trycheckRestoreSourceUnchanged("),
            publish.rindex("trybudget.check();"),
            publish.rindex("tryrenameFilePath("),
        ]
        self.assertEqual(order, sorted(order))
        db = (root / "storage/db/db.zig").read_text()
        opening = function_flow(db, encrypted)
        self.assertIn(".cancellation=cancellation", opening)
        self.assertLess(
            opening.index("defersource.deinit();"),
            opening.index(",cancellation,&reader,context_producers)"),
        )
        self.assertIn("trysource.checkUnchanged();", opening)
        files = (root / "common/backup_files.zig").read_text()
        self.assertIn(
            "options.expected,options.cancellation)",
            function_flow(files, "openIndexed"),
        )
        codec = (root / "storage/encrypted_backup.zig").read_text()
        indexed = codec.split("pub const IndexedFile = struct {", 1)[1]
        lock = function_flow(indexed, "initLocked")
        self.assertLess(
            lock.index("errdeferfile.unlock(io);"),
            lock.index(
                "tryscan(alloc,io,file,provider,max_wire,max_plain,cancellation,"
            ),
        )
        self.assertIn("result.import_cancellation=cancellation;", lock)
        for method in ("readAt", "checkUnchanged"):
            self.assertIn(
                "tryself.import_cancellation.check();", function_flow(indexed, method)
            )

    def test_seed_dependencies_require_the_verified_terminator_and_digest(self):
        topology = (STANDBY / "seed_topology.zig").read_text()
        metadata = (STANDBY / "metadata_checkpoint.zig").read_text()
        for source, method in ((topology, "openAuthArtifact"), (metadata, "scan")):
            with self.subTest(method=method):
                opening = function_flow(source, method)
                self.assertIn("Opener.initScoped(", opening)
                self.assertLess(
                    opening.index("completedVerification("),
                    opening.index("Receipt.verified("),
                )
        self.assertIn(
            "checked.receipt.envelope.dependency()", function_flow(metadata, "verify")
        )
        retained = function_flow(topology, "openRetainedSeeds")
        self.assertIn(
            "retained.metadata=trymetadata_checkpoint.openRetained(", retained
        )
        self.assertIn("retained.auth=seed.receipt", retained)
        materialization = (STANDBY / "seed_materialization.zig").read_text()
        for method in ("materialize", "loadPublishedEvidence"):
            self.assertIn(".retained=retained", function_flow(materialization, method))
        self.assertIn(
            "tryseed_topology.openRetainedSeeds(",
            function_flow(materialization, "loadPublishedEvidence"),
        )
        wire = materialization.split("pub const MaterializedReceipt = struct {", 1)[
            1
        ].split("\n};", 1)[0]
        self.assertNotIn("RetainedSeeds", wire)

    def test_standby_activation_reattaches_the_same_seed_on_retry_restart_and_gc(self):
        activation = (STANDBY / "seed_activation.zig").read_text()
        for route, use in (
            ("pruneActivatedGenerations", ".verify_archives"),
            ("validateMaterializedActive", ".verify_archives"),
            ("validateActivatedGeneration", ".restart"),
        ):
            with self.subTest(route=route):
                flow = function_flow(activation, route)
                self.assertIn(use, flow[flow.index("openActiveMaterialization(") :])
        opened = function_flow(activation, "openActiveMaterialization")
        self.assertLess(
            opened.index("validatePublishedRawGeneration("),
            opened.index("validateRuntimeIdentity("),
        )
        self.assertIn(
            "seed_artifact.verifyStagedWithAuthority(",
            function_flow(activation, "validatePublishedRawGeneration"),
        )
        materialization = (STANDBY / "seed_materialization.zig").read_text()
        for route in (
            "loadPublishedEvidence",
            "validateRuntimeIdentityWithMetadataKeyring",
        ):
            with self.subTest(route=route):
                flow = function_flow(materialization, route)
                self.assertLess(
                    flow.index("installation.require("),
                    flow.index("seed_topology.openRetainedSeeds("),
                )

    def test_standby_promotion_keeps_the_store_and_pending_artifact_authority(self):
        protocol = SERVER / "replication/hot_standby"
        standby = (protocol / "standby.zig").read_text()
        handoff = function_flow(standby, "promotedPrimaryHandoff")
        self.assertLess(
            handoff.index("requireNoPendingArtifactJournal("),
            handoff.index("truncateAfter("),
        )
        self.assertIn(".receive_store_id=self.receive_log.directory_store_id", handoff)
        primary = (protocol / "primary.zig").read_text()
        for route in ("openOwned", "adoptPromotedStandby"):
            flow = function_flow(primary, route)
            self.assertLess(
                flow.index("validatePromotedLog("), flow.index("SlotStore.open(")
            )
        self.assertIn(
            "handoff.requireLog(", function_flow(primary, "validatePromotedLog")
        )
        for gate in (protocol / "write_gate.zig", STANDBY / "owner_job_gate.zig"):
            self.assertIn(
                "handoff.requireLog(&primary.log)",
                function_flow(gate.read_text(), "evaluatePromotedPrimary"),
            )
        for adapter in ("http_admin.zig", "admin_exec.zig"):
            self.assertNotIn(
                "receive_store_id",
                function_flow((STANDBY / adapter).read_text(), "adminPromotionHandoff"),
            )

    def test_adoption_seals_the_original_cut_before_transferring_the_log(self):
        protocol = SERVER / "replication/hot_standby"
        standby = (protocol / "standby.zig").read_text()
        primary = (protocol / "primary.zig").read_text()
        transfer = function_flow(primary, "adoptPromotedStandby")
        steps = [
            transfer.index("validatePromotedLog("),
            transfer.index("SlotStore.open("),
            transfer.index("sealAdoptionLocked(handoff,slots.directory_store_id)"),
            transfer.index("consumePromotedReceiveLogLocked("),
        ]
        self.assertEqual(steps, sorted(steps))
        self.assertIn("ring.create_if_missing=false", transfer)
        seal = function_flow(standby, "sealAdoptionLocked")
        self.assertIn("handoff.requireLog(", seal)
        self.assertIn("switchDigest(", seal)
        steps = [
            seal.index("receive_log.wal.sync(true)"),
            seal.index("adoption_uncertain=true"),
            seal.index("progress_wal.appendSynced("),
            seal.index("adoption_uncertain=false"),
        ]
        self.assertEqual(steps, sorted(steps))
        opening = function_flow(standby, "open")
        self.assertLess(
            opening.index("standby.switchDigest("),
            opening.index("standby.progress_state.received_lsn=durable_received_lsn"),
        )
        self.assertIn("error.PromotionRecoveryRequired", opening)
        self.assertIn("visitRecords(", function_flow(standby, "validateReceivedLog"))
        for method in (
            "receiveLocked",
            "bootstrapCheckpoint",
            "applyAvailableLockedWithOptions",
            "promote",
        ):
            with self.subTest(method=method):
                self.assertIn("tryself.checkReceiver()", function_flow(standby, method))

    def test_quepaxa_snapshot_donors_retain_a_scoped_encrypted_offer(self):
        peer = (SERVER / "quepaxa/peer.zig").read_text()
        for method in (
            "handleLearnerSnapshot",
            "retainedSnapshot",
            "handoffArchive",
            "openVoterSnapshot",
        ):
            with self.subTest(method=method):
                flow = function_flow(peer, method)
                self.assertIn("self.native_policy.openTransfer(", flow)
                self.assertNotIn(".openFile(", flow)
        self.assertIn(
            "held.requireTrailer(", function_flow(peer, "encodeSnapshotChunk")
        )
        self.assertIn(
            "held.requireImage(", function_flow(peer, "handleHandoffSnapshot")
        )
        for path, owner in (
            ("quepaxa_replica.zig", "self"),
            ("quepaxa_history_archives.zig", "archive"),
        ):
            self.assertIn(
                f".native_policy = {owner}.native_policy,",
                (SERVER / "data" / path).read_text(),
            )
        snapshots = (SERVER / "quepaxa/application_snapshot.zig").read_text()
        offered = function_flow(snapshots, "inspectTransfer")
        self.assertLess(
            offered.index("self.check("), offered.index("PendingTransfer.offered(")
        )

    def test_catalog_transfers_hold_the_authenticated_file_across_reselection(self):
        catalog = (SERVER / "metadata/quepaxa_snapshot.zig").read_text()
        opening = function_flow(catalog, "openGeneration")
        self.assertLess(
            opening.index("snapshot.index!=index"),
            opening.index("SnapshotFile.verified(a,io,file,opened.envelope)"),
        )
        host = (SERVER / "metadata/quepaxa_replica_host.zig").read_text()
        for method in ("recoverCatalogCheckpoint", "recoverDiskFullCatalog"):
            restore = function_flow(host, method)
            self.assertLess(
                restore.index("confirmCompactedApplication("),
                restore.index("selectCatalogSnapshot("),
            )
        publish = function_flow(host, "publishLiveGenerationLocked")
        self.assertLess(
            publish.index("exchangeVoterHistory("),
            publish.index("selectCatalogSnapshot(dir,source)"),
        )
        compact = function_flow(host, "compactLiveCatalog")
        self.assertLess(
            compact.index("verified.source.retain()"),
            compact.index("verified.deinit()"),
        )
        donor = function_flow(host, "installLiveDonor")
        self.assertLess(
            donor.index(".snapshot=image.verified_stat"),
            donor.index("generation,&files,dir,image.source,"),
        )
        self.assertIn("generation,&files,dir,source,", compact)
        self.assertLess(
            publish.index("selectLiveGenerationLocked(publishing,generation,files,"),
            publish.index("exchangeVoterHistory("),
        )
        select = function_flow(host, "selectLiveGenerationLocked")
        self.assertIn(
            "generation.publishTracked(self.genesis.io,self.genesis.dir,files,", select
        )
        inventory = function_flow(host, "catalogSnapshotEnvelopes")
        self.assertIn("receipts[0]=file.envelope", inventory)
        self.assertIn("receipts[i]=file.envelope", inventory)
        self.assertIn("error.CatalogWalSelectionUncertain", inventory)
        peer = (SERVER / "quepaxa/peer.zig").read_text()
        opened = function_flow(peer, "openVoterSnapshot")
        self.assertIn(".catalog=image.retain()", opened)
        closing = function_flow(
            peer.split("const VoterSnapshotTransfer =", 1)[1], "close"
        )
        self.assertIn(".catalog=>|source|source.release()", closing)
        self.assertIn(
            "transfer.close(", function_flow(peer, "pruneVoterSnapshotTransfers")
        )

    def test_quepaxa_publication_rechecks_the_original_wal_and_snapshot_pair(self):
        data = (SERVER / "data/quepaxa_replica.zig").read_text()
        host = (SERVER / "metadata/quepaxa_replica_host.zig").read_text()
        for source, method, pin in (
            (data, "compactOfflineWithImage", "files"),
            (data, "stageMountedCompaction", "stage.files"),
            (data, "prepareSnapshotCatchUp", "candidate.files"),
            (host, "compactLiveCatalog", "files"),
            (host, "installLiveDonor", "files"),
            (host, "writeCatalogGeneration", "files"),
        ):
            with self.subTest(method=method):
                stage = function_flow(source, method)
                self.assertIn("replica_wal.openStaged(", stage)
                self.assertIn(f"&{pin}.journal)", stage)
                if source is data:
                    self.assertIn(f"{pin}.snapshot=", stage)
                else:
                    self.assertIn(".verified_stat", stage)
        wal = (SERVER / "quepaxa/voter_wal.zig").read_text()
        publish = function_flow(wal, "publishTracked")
        recheck = publish.index("tryfiles.requireCurrent(io,selected)")
        self.assertLess(publish.rindex("syncDirectoryHandlePortable("), recheck)
        self.assertLess(recheck, publish.index("snapshot_files.replaceControl("))
        self.assertNotIn("JournalPin.capture(", publish)

    def test_native_repository_registers_only_authenticated_streams(self):
        codec = (ROOT / "antfly-embedded/src/storage/encrypted_backup.zig").read_text()
        claim = codec.split("pub const TransferClaim = struct {", 1)[1].split(
            "\n};", 1
        )[0]
        for forbidden in (
            ".register(",
            ".describe(",
            "fromAuthenticated(",
            "wrapping_key_id",
        ):
            self.assertNotIn(forbidden, claim)
        checked = function_flow(claim, "requireAuthenticated")
        for binding in (
            "self.payload_cipher!=cipher",
            "self.envelope_cipher!=dependency.cipher",
            "dependency.identity.eql(keyIdentity(&self.stream_id))",
            "self.claimed_key_id,dependency.key_id",
        ):
            self.assertIn(binding, checked)

        api = SERVER / "api"
        writer = (api / "native_backup_repository.zig").read_text()
        download = function_flow(writer, "download")
        self.assertLess(
            download.index("transfer_client.fetch("), download.index("readShardClaim(")
        )
        for forbidden in ("Keyring", ".provider(", ".register("):
            self.assertNotIn(forbidden, download)
        self.assertNotIn("encryption_key_id", function_flow(writer, "blobInventory"))
        catalog = function_flow(writer, "writeCatalog")
        self.assertLess(
            catalog.index("sealer.finish("),
            catalog.index("sealer.completedDependency("),
        )
        self.assertIn("sealer.plaintextSize()>max_catalog_bytes", catalog)
        self.assertIn("writer.logicalPos()>max_catalog_wire", catalog)
        publish = function_flow(writer, "publish")
        self.assertLess(
            publish.index("sealed.registration.deinit("),
            publish.index("defertransfer.removeScratch("),
        )
        self.assertLess(
            publish.index("streams.add("), publish.index("repository.beginPublication(")
        )

        recovery = (api / "native_backup_recovery.zig").read_text()
        catalog = function_flow(recovery, "openCatalog")
        self.assertIn("max_catalog_bytes = native.max_catalog_bytes", recovery)
        self.assertIn("max_catalog_wire = native.max_catalog_wire", recovery)
        self.assertLess(
            catalog.index("&digest,object.content_sha256"),
            catalog.index("opener.completedDependency("),
        )
        shard = function_flow(recovery, "verifyShard")
        order = [
            shard.index("readShardClaim("),
            shard.index("initVerifiedCiphertextUnderSharedLock("),
            shard.index(
                "claim.requireAuthenticated(view.dependency(),view.payloadCipher())"
            ),
            shard.index("inspectEncryptedPortableBlocks("),
            shard.index("view.dependency().register("),
        ]
        self.assertEqual(order, sorted(order))
        replay = function_flow(recovery, "visitReplayBatches")
        self.assertLess(
            replay.index("view.dependency().eql(tryself.shardDependency(ordinal))"),
            replay.index("visitVerifiedEncryptedPortableDocuments("),
        )
        release = function_flow(recovery, "deinit")
        for member in ("self.catalog_registration", "self.shard_registrations"):
            self.assertLess(
                release.index("transfer.removeScratch("), release.index(member)
            )

    def test_native_backup_deadlines_cover_recovery_and_publication(self):
        api = SERVER / "api"
        host = (api / "http_server.zig").read_text()
        for method in (
            "publishNativeBackupToRepository",
            "prepareNativeBackupSource",
            "executeStoredNativeBackupRestore",
        ):
            self.assertIn(
                ".cancellation=context.deadlineCancellation()",
                function_flow(host, method),
            )
        admission = function_flow(host, "handlePublicNativeBackupRestore")
        self.assertIn("self.restoreAdmissionControl(bounded)", admission)
        self.assertIn(".cancellation=bounded.deadlineCancellation()", admission)
        worker = function_flow(host, "executeStoredNativeBackupRestore")
        self.assertIn(".restore_work=restore.owner", worker)
        self.assertIn("varcontext=observation", worker)
        self.assertEqual(worker.count("state.job_id,pin,observation)"), 2)
        owner = (api / "native_point_client.zig").read_text()
        for method in ("writeToOwners", "restoreRead"):
            self.assertIn(
                "fromToken(context.deadlineCancellation())",
                function_flow(owner, method),
            )
        writer = (api / "native_backup_repository.zig").read_text()
        self.assertIn(
            "directory,context.deadlineCancellation()", function_flow(writer, "publish")
        )
        transfer = (api / "native_backup_transfer.zig").read_text()
        self.assertIn(
            "fromToken(context.deadlineCancellation())",
            function_flow(transfer, "fetch"),
        )
        recovery = (api / "native_backup_recovery.zig").read_text()
        for method in ("verifyShard", "visitReplayBatches"):
            step = function_flow(recovery, method)
            # Both the authenticated scan and the subsequent traversal can
            # process a multi-gigabyte shard.
            self.assertIn("max_portable_bytes,context.deadlineCancellation()", step)
            self.assertGreaterEqual(step.count("context.deadlineCancellation()"), 2)
            self.assertNotIn("context.cancellation", step)
        adapter = (api / "backups.zig").read_text()
        self.assertIn(
            "sha256,self.cancellation,", function_flow(adapter, "materializeBlobToFile")
        )
        copy = function_flow(adapter, "copyFileToBackupRootIfAbsentLocked")
        self.assertLess(
            copy.index("verifyOpenFileContents(io,source,source_stat,atomic_file.file"),
            copy.rindex("cancellation.check("),
        )
        self.assertLess(
            copy.rindex("cancellation.check("), copy.index("Publication.commit(")
        )

    def test_native_repository_deadlines_stop_at_durable_commit_boundaries(self):
        source = (SERVER / "api/backups.zig").read_text()
        adapter = source.split("pub const RepositoryLocationBackend = struct {", 1)[1]
        for method in ("readAlloc", "putImmutable", "contains"):
            with self.subTest(method=method):
                flow = function_flow(adapter, method)
                self.assertIn("self.cancellation.check()", flow)
                self.assertIn("self.cancellation)", flow)
        for method in (
            "readStableRepositoryEpoch",
            "activateRepositoryLease",
            "renewRepositoryLease",
            "finalizeRepositoryPublication",
        ):
            with self.subTest(method=method):
                flow = function_flow(adapter, method)
                self.assertIn(
                    "lockFileExclusiveWithCancellation(self.io,lock,self.cancellation)",
                    flow,
                )
                self.assertIn(
                    "acquireRemoteRepositoryCoordinator(self.alloc,store,self.cancellation)",
                    flow,
                )
                self.assertNotIn("lock.lock(", flow)
        local = function_flow(adapter, "publishRef")
        self.assertIn("lockFileExclusiveWithCancellation(", local)
        self.assertIn("encoded,null,self.cancellation)", local)
        sweep = function_flow(adapter, "deleteIfOlderThan")
        self.assertEqual(sweep.count("lockFileExclusiveWithCancellation("), 2)
        self.assertLess(
            sweep.rindex("self.cancellation.check()"),
            sweep.index("deleteFileDurablyFromBackupRoot("),
        )
        release = function_flow(adapter, "releaseRepositoryLease")
        self.assertIn("lock.tryLock(", release)
        self.assertNotIn("self.cancellation", release)
        owner = source.split("const RemoteRepositoryCoordinator = struct {", 1)[1]
        authorize = function_flow(owner, "authorize")
        self.assertLess(
            authorize.index("self.replace(encoded)"),
            authorize.index("self.control=repositoryControl(.none)"),
        )
        remote = function_flow(source, "publishRemoteRef")
        self.assertLess(
            remote.index("owner.authorize(publication)"),
            remote.index("store.client.compareAndPut("),
        )
        self.assertIn("objectCancellationToken(control.token())", remote)

    def test_transfer_progress_is_never_a_verified_key_reference(self):
        shared = (SERVER / "storage/retained_receipt.zig").read_text()
        pending = shared.split("pub const PendingTransfer = struct {", 1)[1].split(
            "\n};", 1
        )[0]
        for forbidden in ("key_id", "key_reference", "KeyDependency", ".describe("):
            self.assertNotIn(forbidden, pending)
        self.assertIn(".confirmed=null", function_flow(pending, "sparse"))
        raft = (RAFT / "file_snapshot_store.zig").read_text()
        header = function_flow(raft, "readArtifactHeader")
        self.assertIn("PendingTransfer.sparse(", header)
        self.assertIn(".protected_native,.signed_cohort=>", header)
        self.assertIn("header.pending!=null", function_flow(raft, "putSnapshotChunk"))
        inspection = function_flow(raft, "retainedTransfer")
        self.assertIn("requireGeneration(generation,header.generation)", inspection)
        self.assertIn("required!=header.payload", inspection)
        handoff = (SERVER / "quepaxa/handoff_client.zig").read_text()
        self.assertIn("state.enroll(length)", function_flow(handoff, "downloadChunks"))
        self.assertIn(
            "spool_state.retainedTransfer(io,file)",
            function_flow(handoff, "downloadChunks"),
        )
        saving = function_flow(handoff, "save")
        self.assertLess(
            saving.index("state.enroll("),
            saving.index("snapshot_files.replaceControl("),
        )
        inventory = function_flow(handoff, "retainedTransfer")
        self.assertIn("length!=state.offset", inventory)
        package = (SERVER / "quepaxa/application_snapshot.zig").read_text()
        opened = function_flow(package, "openNativeFile")
        self.assertLess(
            opened.index("authenticateFile("),
            opened.index("PendingTransfer.contiguous("),
        )


if __name__ == "__main__":
    unittest.main()
