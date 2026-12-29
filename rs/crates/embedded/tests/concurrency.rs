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

//! Concurrency behavior over a single shared handle: writes queue rather
//! than fail with `Busy`, close waits for in-flight calls, and independent
//! writable Lite connections observe each other's publications. Mirrors
//! `go/pkg/embedded/concurrency_cgo_test.go`. Requires linking against the real
//! library (`--features libantfly`).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use antfly_embedded::{Database, Error, OpenOptions};

fn tmp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "antfly-embedded-concurrency-{tag}-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn no_sync_opts() -> OpenOptions {
    OpenOptions::new().no_sync(true)
}

/// Spawns with exactly `MIN_THREAD_STACK_SIZE`, the documented minimum for
/// threads calling libantfly (see `ANTFLY_MIN_THREAD_STACK_SIZE` in
/// antfly.h). Rust's default spawned-thread stack (2 MiB) and the test
/// harness's are too small; running at the minimum also turns any stack
/// growth in libantfly into a test failure.
fn spawn_with_stack<F, T>(f: F) -> std::thread::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    std::thread::Builder::new()
        .stack_size(antfly_embedded::MIN_THREAD_STACK_SIZE)
        .spawn(f)
        .expect("spawn thread")
}

/// Runs `f` on a large-stack thread and joins it, so that the `#[test]`
/// function's own (small, harness-provided) stack is never the one under
/// pressure. See [`spawn_with_stack`].
fn run_with_stack<F: FnOnce() + Send + 'static>(f: F) {
    spawn_with_stack(f)
        .join()
        .unwrap_or_else(|payload| std::panic::resume_unwind(payload));
}

#[test]
fn database_is_send_and_sync_compile_time() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Database>();
}

#[test]
fn threading_mode_and_capabilities_report_serialized() {
    run_with_stack(|| {
        assert_eq!(
            antfly_embedded::threading_mode(),
            antfly_embedded::THREADING_SERIALIZED
        );

        let dir = tmp_dir("threading");
        let db = Database::create(dir.join("threading.aflite"), &no_sync_opts()).expect("create");
        let caps = db.capabilities().expect("capabilities");
        assert_eq!(caps.threading, "serialized");
        db.close().expect("close");
    });
}

/// One handle shared by threads doing writes, reads, drains, and exclusive
/// schema calls at once. Writes must queue rather than fail with `Busy`,
/// and every write must be visible afterwards.
#[test]
fn concurrent_calls_on_one_handle() {
    run_with_stack(concurrent_calls_on_one_handle_inner);
}

fn concurrent_calls_on_one_handle_inner() {
    let dir = tmp_dir("concurrent");
    let db =
        Arc::new(Database::create(dir.join("concurrent.aflite"), &no_sync_opts()).expect("create"));

    const WRITERS: usize = 4;
    const WRITES_PER_WRITER: usize = 25;
    const READERS: usize = 4;

    let timestamp = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();

    for w in 0..WRITERS {
        let db = Arc::clone(&db);
        let timestamp = Arc::clone(&timestamp);
        handles.push(spawn_with_stack(move || {
            for i in 0..WRITES_PER_WRITER {
                let key = format!("doc:w{w}:{i}");
                let value = format!(r#"{{"body":"concurrent writer {w} item {i}"}}"#);
                let ts = timestamp.fetch_add(1, Ordering::SeqCst) + 1;
                db.batch(&[antfly_embedded::WriteIntent::put(key, value)], ts)
                    .unwrap_or_else(|e| panic!("batch: {e}"));
            }
        }));
    }

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let search_request =
        br#"{"full_text_search":{"match":{"field":"body","text":"concurrent writer"}},"limit":5}"#;
    let scan_request = br#"{"from":"doc:w","to":"doc:x","include_documents":true,"limit":20}"#;

    let mut reader_handles = Vec::new();
    for _ in 0..READERS {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        reader_handles.push(spawn_with_stack(move || {
            while !stop.load(Ordering::SeqCst) {
                db.search_json(search_request)
                    .unwrap_or_else(|e| panic!("search: {e}"));
                db.stats_json().unwrap_or_else(|e| panic!("stats: {e}"));
                db.scan_json(scan_request)
                    .unwrap_or_else(|e| panic!("scan: {e}"));
                match db.lookup_json("doc:w0:0") {
                    Ok(_) | Err(Error::NotFound) => {}
                    Err(e) => panic!("lookup: {e}"),
                }
            }
        }));
    }

    {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        reader_handles.push(spawn_with_stack(move || {
            while !stop.load(Ordering::SeqCst) {
                db.run_until_idle()
                    .unwrap_or_else(|e| panic!("run until idle: {e}"));
                db.delete_index("no_such_index")
                    .unwrap_or_else(|e| panic!("delete missing index: {e}"));
            }
        }));
    }

    for h in handles {
        h.join().expect("writer thread panicked");
    }
    stop.store(true, Ordering::SeqCst);
    for h in reader_handles {
        h.join().expect("reader thread panicked");
    }

    db.run_until_idle().expect("final run until idle");
    for w in 0..WRITERS {
        for i in 0..WRITES_PER_WRITER {
            let key = format!("doc:w{w}:{i}");
            let got = db
                .lookup_json(&key)
                .unwrap_or_else(|e| panic!("lookup {key} after concurrent writes: {e}"));
            let got = String::from_utf8_lossy(&got);
            assert!(got.contains(&format!("item {i}")), "lookup {key} = {got}");
        }
    }

    db.close().expect("close");
}

/// Close must wait for in-flight calls, and calls racing or following it
/// must fail cleanly rather than touch a freed handle. `close` takes
/// `&self` precisely so this works through a shared `Arc<Database>`, like
/// the Go binding calling `Close` concurrently on a shared `*DB`.
#[test]
fn close_races_in_flight_calls() {
    run_with_stack(close_races_in_flight_calls_inner);
}

fn close_races_in_flight_calls_inner() {
    let dir = tmp_dir("close-race");
    let db = Database::create(dir.join("close-race.aflite"), &no_sync_opts()).expect("create");
    db.batch(
        &[antfly_embedded::WriteIntent::put(
            "doc:close",
            r#"{"body":"close race"}"#,
        )],
        1,
    )
    .expect("batch");
    let db = Arc::new(db);

    let closed_seen = Arc::new(AtomicU64::new(0));
    let mut readers = Vec::new();
    for _ in 0..8 {
        let db = Arc::clone(&db);
        let closed_seen = Arc::clone(&closed_seen);
        readers.push(spawn_with_stack(move || {
            loop {
                match db.lookup_json("doc:close") {
                    Ok(_) => {}
                    Err(Error::InvalidArgument) => {
                        closed_seen.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    Err(e) => panic!("lookup during close: {e}"),
                }
            }
        }));
    }

    std::thread::sleep(Duration::from_millis(20));

    let mut closers = Vec::new();
    for _ in 0..3 {
        let db = Arc::clone(&db);
        closers.push(spawn_with_stack(move || db.close().expect("close")));
    }
    for h in closers {
        h.join().expect("closer thread panicked");
    }
    for h in readers {
        h.join().expect("reader thread panicked");
    }
    assert_eq!(closed_seen.load(Ordering::SeqCst), 8);
    assert!(matches!(db.status_json(), Err(Error::InvalidArgument)));
}

#[test]
fn independent_writable_connections_observe_commits_and_close_independently() {
    run_with_stack(|| {
        let dir = tmp_dir("connections");
        let path = dir.join("connections.aflite");
        let first = Database::create(&path, &no_sync_opts()).unwrap();
        let second =
            Database::open(&path, &no_sync_opts().busy_timeout(Duration::from_secs(1))).unwrap();
        first
            .batch_json(r#"{"inserts":{"first":{"body":"first"}}}"#)
            .unwrap();
        assert!(second.lookup_json("first").is_ok());
        second
            .batch_json(r#"{"inserts":{"second":{"body":"second"}}}"#)
            .unwrap();
        assert!(first.lookup_json("second").is_ok());
        first.close().unwrap();
        second
            .batch_json(r#"{"inserts":{"after":{"body":"still open"}}}"#)
            .unwrap();
        assert!(second.lookup_json("first").is_ok());
        second.close().unwrap();
    });
}

#[test]
fn encrypted_lite_requires_credentials_for_each_connection() {
    run_with_stack(|| {
        let dir = tmp_dir("encrypted");
        let path = dir.join("db.aflite");
        let ring = dir.join("ring.afb");
        let fixture = format!(
            r#"{{"active":"k","keys":[{{"id":"k","key":"{}"}}]}}"#,
            "ab".repeat(32)
        );
        std::fs::write(&ring, &fixture).unwrap();
        let keyed = OpenOptions::new().file_keyring(&ring);
        let db = Database::create(&path, &keyed).unwrap();
        assert_eq!(db.backup_to_file(&ring), Err(Error::InvalidArgument));
        assert_eq!(std::fs::read_to_string(&ring).unwrap(), fixture);
        assert!(Database::open(&path, &OpenOptions::new()).is_err());
        let peer = Database::open(&path, &keyed).unwrap();
        drop(peer);
        db.batch_json(r#"{"inserts":{"record":{"title":"encrypted archive"}}}"#)
            .unwrap();
        let portable = dir.join("portable.afb");
        db.backup_to_file(&portable).unwrap();
        db.backup_to_file_json(&portable, r#"{"tables":["default"]}"#)
            .unwrap();
        assert!(
            db.backup_to_file_json(&portable, r#"{"tables":["missing"]}"#)
                .is_err()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(portable.metadata().unwrap().permissions().mode() & 0o077, 0);
        }
        let restored = dir.join("portable-copy.aflite");
        let opts = antfly_embedded::RestoreOptions::default();
        assert!(
            antfly_embedded::restore_file(&restored, dir.join("portable.afb\0suffix.afb"), &opts)
                .is_err()
        );
        assert!(
            antfly_embedded::restore_file(
                dir.join("portable-copy.aflite\0suffix.aflite"),
                &portable,
                &opts
            )
            .is_err()
        );
        antfly_embedded::restore_file(&restored, &portable, &opts).unwrap();
        let reopened = Database::open(&restored, &OpenOptions::new()).unwrap();
        assert!(reopened.lookup_json("record").is_ok());
        drop(reopened);
        use sha2::{Digest, Sha256};
        let portable_bytes = std::fs::read(&portable).unwrap();
        let pin = format!("{:x}", Sha256::digest(&portable_bytes));
        let expected = db.lookup_json("record").unwrap();
        let mounted_path = dir.join("mounted.aflite");
        let mounted = Database::create(&mounted_path, &keyed).unwrap();
        for bad in ["portable.afe", "portable.afb\0suffix.afb"] {
            assert_eq!(
                mounted.import_backup_file(dir.join(bad), None),
                Err(Error::InvalidArgument)
            );
        }
        for invalid in ["", &pin[..63], &"x".repeat(64), &"0".repeat(64)] {
            assert_eq!(
                mounted.import_backup_file(&portable, Some(invalid)),
                Err(Error::InvalidArgument)
            );
        }
        assert_eq!(mounted.lookup_json("record"), Err(Error::NotFound));
        mounted.import_backup_file(&portable, Some(&pin)).unwrap();
        drop(mounted);
        assert!(Database::open(&mounted_path, &OpenOptions::new()).is_err());
        let reopened = Database::open(&mounted_path, &keyed).unwrap();
        assert_eq!(reopened.lookup_json("record").unwrap(), expected);
        drop(reopened);
        let unpinned = Database::create(dir.join("unpinned.aflite"), &keyed).unwrap();
        unpinned.import_backup_file(&portable, None).unwrap();
        assert_eq!(unpinned.lookup_json("record").unwrap(), expected);
        drop(unpinned);
        let from_file = Database::create(dir.join("file.aflite"), &keyed).unwrap();
        from_file.import_backup(portable_bytes).unwrap();
        assert!(
            String::from_utf8(from_file.lookup_json("record").unwrap())
                .unwrap()
                .contains("encrypted archive")
        );
        drop(from_file);
        for (name, bytes) in [
            ("full", db.backup().unwrap()),
            (
                "scoped",
                db.backup_json(r#"{"tables":["default"]}"#).unwrap(),
            ),
        ] {
            let target = dir.join(format!("{name}.aflite"));
            let imported = Database::create(&target, &keyed).unwrap();
            imported.import_backup(&bytes).unwrap();
            drop(imported);
            drop(bytes);
            let reopened = Database::open(&target, &keyed).unwrap();
            assert!(
                String::from_utf8(reopened.lookup_json("record").unwrap())
                    .unwrap()
                    .contains("encrypted archive")
            );
        }
        let archive = dir.join("logical.afe");
        db.backup_encrypted_file(&archive, &ring, []).unwrap();

        let pin = format!("{:x}", Sha256::digest(std::fs::read(&archive).unwrap()));
        let pinned_path = dir.join("pinned.aflite");
        let pinned = Database::create(&pinned_path, &keyed).unwrap();
        for invalid in ["", &pin[..63], &"x".repeat(64), &"0".repeat(64)] {
            assert!(
                pinned
                    .import_encrypted_file_pinned(&archive, &ring, "", invalid)
                    .is_err()
            );
        }
        // A second valid archive with identical records has a different envelope.
        let other = dir.join("another.afe");
        db.backup_encrypted_file(&other, &ring, []).unwrap();
        assert!(
            pinned
                .import_encrypted_file_pinned(&other, &ring, "", &pin)
                .is_err()
        );
        drop(pinned);
        let pinned = Database::open(&pinned_path, &keyed).unwrap();
        pinned
            .import_encrypted_file_pinned(&archive, &ring, "", &pin)
            .unwrap();
        drop(pinned);
        let reopened = Database::open(&pinned_path, &keyed).unwrap();
        assert!(
            String::from_utf8(reopened.lookup_json("record").unwrap())
                .unwrap()
                .contains("encrypted archive")
        );
        drop(reopened);

        let recovered = Database::create(dir.join("restored.aflite"), &keyed).unwrap();
        recovered
            .import_encrypted_file(&archive, &ring, "")
            .unwrap();
        assert!(
            String::from_utf8(recovered.lookup_json("record").unwrap())
                .unwrap()
                .contains("encrypted archive")
        );
        drop(recovered);

        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    });
}

#[test]
fn managed_directory_keyring_reopens_named_table() {
    run_with_stack(|| {
        let dir = tmp_dir("directory-keyring");
        let path = dir.join("store");
        let ring = dir.join("ring.json");
        std::fs::write(
            &ring,
            format!(
                r#"{{"active":"a","keys":[{{"id":"a","key":"{}"}}]}}"#,
                "ab".repeat(32)
            ),
        )
        .unwrap();
        let options = OpenOptions::new().directory_keyring("store-17", &ring);
        let db = Database::open(&path, &options).unwrap();
        db.create_table_json("orders", "{}").unwrap();
        db.open_table("orders")
            .unwrap()
            .batch_json(r#"{"inserts":{"order-1":{"note":"packed"}}}"#)
            .unwrap();
        drop(db);

        assert!(
            Database::open(
                &path,
                &OpenOptions::new().storage(antfly_embedded::Storage::Directory)
            )
            .is_err()
        );
        assert!(
            Database::open(
                &path,
                &OpenOptions::new().directory_keyring("wrong-owner", &ring)
            )
            .is_err()
        );
        assert!(matches!(
            Database::open(&path, &options.clone().file_keyring(&ring)),
            Err(Error::InvalidArgument)
        ));
        let reopened = Database::open(&path, &options).unwrap();
        let orders = reopened.open_table("orders").unwrap();
        let row = orders.lookup_json("order-1").unwrap();
        assert!(String::from_utf8(row).unwrap().contains("packed"));
        drop(orders);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    });
}
