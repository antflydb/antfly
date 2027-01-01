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

//! Exercise protected tables through the public SDK with independently signed grants.

use antfly_embedded::{
    Database, Error, MIN_THREAD_STACK_SIZE, OpenOptions, Profile, Storage, WriteIntent,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write,
    fs,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const SECRET: &[u8; 32] = &[71; 32];
const SCHEMA: &[u8] = br#"{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"writer","decrypt_role":"doctor"}}"#;

fn fixture(run: fn(&Path)) {
    std::thread::Builder::new()
        .stack_size(MIN_THREAD_STACK_SIZE)
        .spawn(move || {
            let dir = tempfile::tempdir().unwrap();
            for (name, key, next) in [
                ("files", "11", "22"),
                ("fields", "33", "44"),
                ("transfer", "55", "66"),
            ] {
                let file = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
                serde_json::to_writer(file.as_file(), &json!({
                    "active":"key",
                    "keys":[{"id":"key","key":key.repeat(32)},{"id":"next","key":next.repeat(32)}]
                })).unwrap();
                file.persist(dir.path().join(name)).unwrap();
            }
            run(dir.path());
        })
        .unwrap()
        .join()
        .unwrap_or_else(|e| std::panic::resume_unwind(e));
}

fn configure(db: &Database, root: &Path) {
    let cfg = json!({
        "database":"main","issuer":"hospital","auth_revision":7,"catalog_epoch":4,
        "file_keyring":root.join("files"),"field_keyring":root.join("fields")
    });
    db.configure_protected_tables(cfg.to_string().as_bytes(), SECRET)
        .unwrap();
}

fn open(root: &Path) -> Database {
    let db = Database::open(
        root.join("db"),
        &OpenOptions::new().storage(Storage::Directory),
    )
    .unwrap();
    configure(&db, root);
    db
}

fn parse(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

// Zig serializes byte slices as strings if valid UTF-8, otherwise as arrays.
fn bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::String(s) => s.as_bytes().to_vec(),
        _ => serde_json::from_value(value.clone()).unwrap(),
    }
}

fn policy_hex(value: &Value) -> String {
    let mut encoded = String::new();
    for byte in bytes(value) {
        write!(&mut encoded, "{byte:02x}").unwrap();
    }
    encoded
}

fn finish_request(job: &Value, publish: bool) -> Value {
    assert_eq!(job["state"], "verified");
    assert_eq!(job["table"], "reports");
    json!({
        "table_id": job["table_id"], "file_id": job["file_id"], "stage_id": job["stage_id"],
        "operation_id": job["operation_id"], "source_sha256": job["source_sha256"],
        "file_sha256": job["file_sha256"], "rows": job["rows"],
        "publish": publish, "timeout_ms": 60_000,
    })
}

fn grant(
    enrollment: &Value,
    access: &str,
    roles: &[&str],
    sql: bool,
    projection: Option<u16>,
) -> Vec<u8> {
    let p = &enrollment["policy"];
    let id = bytes(&p["id"]);
    assert_eq!(id.len(), 16);
    let mut claims = json!({
        "principal":"test-user","roles":roles,"sql_roles":[],
        "auth_revision":7,"table_id":p["table_id"],"table":p["table"],
        "database":p["database"],"policy_generation":p["generation"],"catalog_epoch":p["catalog_epoch"],
        "access":access,"expires":SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()+25,
    });
    if sql {
        claims["sql_roles"] = json!(roles);
        claims["roles"] = json!(
            roles
                .iter()
                .map(|r| format!("$antfly.sql.role:{r}"))
                .collect::<Vec<_>>()
        );
    }
    if let Some(mask) = projection {
        claims["sql_projection"] = json!(mask);
    }
    let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
    let mut derived = Hmac::<Sha256>::new_from_slice(SECRET).unwrap();
    derived.update(b"antfly/row-policy-principal/key/v1");
    let mut tag = Hmac::<Sha256>::new_from_slice(&derived.finalize().into_bytes()).unwrap();
    tag.update(b"antfly/managed-policy-principal/v1\0");
    tag.update(&id);
    let binding = &p["proof_binding"];
    for part in [
        binding["namespace"].as_str().unwrap(),
        binding["physical_name"].as_str().unwrap(),
        "hospital",
    ] {
        tag.update(part.as_bytes());
        tag.update(&[0]);
    }
    tag.update(body.as_bytes());
    format!("m1:{body}:{:x}", tag.finalize().into_bytes()).into_bytes()
}

#[test]
fn document_grants_versions_and_revocation() {
    fixture(|root| {
        let db = open(root);
        db.create_table_json("reports", SCHEMA).unwrap();
        let table = db.protected_table("reports");
        let policy = parse(&table.policy_json().unwrap());
        let write = grant(&policy, "write", &["writer"], false, None);
        let read = grant(&policy, "read", &["reader"], false, None);
        let doctor = grant(&policy, "read", &["reader", "doctor"], false, None);
        let doc = br#"{"visits":3,"notes":"private"}"#;
        table.put(&write, "one", doc, &[]).unwrap();
        assert!(db.open_table("reports").is_err());
        table
            .batch(
                &write,
                &[
                    WriteIntent::put("two", doc.as_slice()),
                    WriteIntent::put("three", doc.as_slice()),
                ],
            )
            .unwrap();
        assert_eq!(
            table
                .batch(
                    &write,
                    &[
                        WriteIntent::delete("two"),
                        WriteIntent::put("invalid", r#"{"visits":2}"#)
                    ]
                )
                .unwrap_err(),
            Error::InvalidArgument
        );
        assert_eq!(
            parse(&table.get(&doctor, "two", true).unwrap().0),
            parse(doc)
        );
        table.delete(&write, "three").unwrap();
        assert_eq!(
            table.get(&read, "three", false).unwrap_err(),
            Error::NotFound
        );
        assert_eq!(
            table.get(&read, "one", true).unwrap_err(),
            Error::InvalidArgument
        );
        let mut tampered = doctor.clone();
        let last = tampered.last_mut().unwrap();
        *last = if *last == b'0' { b'1' } else { b'0' };
        assert!(table.get(&tampered, "one", true).is_err());
        let (public, version) = table.get_versioned(&read, "one", false).unwrap();
        assert_eq!(parse(&public), json!({"visits":3}));
        assert_ne!(version, 0);
        let patch=br#"[{"op":"$inc","path":"visits","value":2},{"op":"$set","path":"notes","value":"replacement"}]"#;
        assert!(table.patch(&read, "one", patch, None).is_err());
        table.patch(&write, "one", patch, Some(version)).unwrap();
        assert_eq!(
            table
                .patch(&write, "one", patch, Some(version))
                .unwrap_err(),
            Error::VersionConflict
        );
        db.close().unwrap();

        let db = Database::open(
            root.join("db"),
            &OpenOptions::new().storage(Storage::Directory),
        )
        .unwrap();
        let table = db.protected_table("reports");
        assert!(table.get(&doctor, "one", true).is_err());
        configure(&db, root);
        let (row, next) = table.get_versioned(&doctor, "one", true).unwrap();
        assert!(next > version);
        assert_eq!(parse(&row), json!({"visits":5,"notes":"replacement"}));
        db.set_protected_table_revisions(8, 4).unwrap();
        assert!(table.get(&doctor, "one", true).is_err());
        assert!(table.delete(&write, "one").is_err());
    });
}

#[test]
fn relational_grants_restrict_projections_and_predicates() {
    fixture(|root| {
        let db = open(root);
        let [reader, writer, attachment, notes] = ["1", "2", "3", "4"].map(|id| id.repeat(32));
        let policy = json!({"fields":["attachment","notes"],"read_role":reader,"write_role":writer,"decrypt_roles":[attachment,notes]});
        let statement = format!(
            "CREATE TABLE reports(visits BIGINT NOT NULL, notes BYTEA NOT NULL, attachment BYTEA NOT NULL) WITH (antfly.storage_mode='protected_relational', antfly.managed_encryption='{policy}')"
        );
        db.sql_json(json!({"statement":statement}).to_string())
            .unwrap();
        let table = db.protected_table("reports");
        let enrollment = parse(&table.policy_json().unwrap());
        let write = grant(&enrollment, "write", &[&writer], true, None);
        let read = grant(&enrollment, "read", &[&reader], true, None);
        let notes_only = grant(&enrollment, "read", &[&reader, &notes], true, None);
        let first = grant(
            &enrollment,
            "read",
            &[&reader, &attachment, &notes],
            true,
            Some(1),
        );
        let data = &[0, 255, 32];
        let public = br#"{"visits":4}"#;
        assert!(
            table
                .put_columns(&write, "item", public, &[("notes", data)])
                .is_err()
        );
        table
            .put_columns(
                &write,
                "item",
                public,
                &[("notes", data), ("attachment", &[])],
            )
            .unwrap();
        assert!(
            table
                .get_columns(&read, "item", false)
                .unwrap()
                .1
                .is_empty()
        );
        let cells = table.get_columns(&notes_only, "item", true).unwrap().1;
        assert_eq!(cells.len(), 1);
        assert_eq!(cells["notes"].as_slice(), data);
        let cells = table.get_columns(&first, "item", true).unwrap().1;
        assert_eq!(cells.len(), 1);
        assert!(cells["attachment"].is_empty());
        let star = table
            .select_json(&notes_only, "SELECT * FROM reports", b"[]")
            .unwrap();
        let text = std::str::from_utf8(&star).unwrap();
        assert!(!text.contains("notes") && !text.contains("attachment"));
        let query = "SELECT notes, octet_length(notes) FROM reports WHERE visits=$1";
        assert!(table.select_json(&notes_only, query, b"[4]").is_err());
        for proof in [&read, &first] {
            assert!(
                table
                    .select_decrypted_json(
                        proof,
                        "SELECT visits FROM reports WHERE octet_length(notes)>0",
                        b"[]"
                    )
                    .is_err()
            );
        }
        let rows = table
            .select_decrypted_json(&notes_only, query, b"[4]")
            .unwrap();
        assert_eq!(parse(&rows)["rows"], json!([[r"\x00ff20", "3"]]));
        db.set_protected_table_revisions(8, 4).unwrap();
        assert!(
            table
                .select_decrypted_json(&notes_only, query, b"[4]")
                .is_err()
        );
    });
}

#[test]
fn field_rekey_resumes_and_reclaims_only_the_pinned_predecessor() {
    fixture(|root| {
        let db = open(root);
        db.create_table_json("reports", SCHEMA).unwrap();
        let table = db.protected_table("reports");
        let write = grant(
            &parse(&table.policy_json().unwrap()),
            "write",
            &["writer"],
            false,
            None,
        );
        for key in ["a", "b", "c"] {
            table
                .put(&write, key, br#"{"notes":"protected","n":1}"#, &[])
                .unwrap();
        }
        assert!(table.key_dependencies_json(&[0; 32]).is_err());
        let before = parse(&table.key_dependencies_json(SECRET).unwrap());
        let id = before["file_id"].as_str().unwrap();
        assert!(!id.is_empty());
        let rewrap = br#"{"scope":"field","key_id":"next","timeout_ms":60000}"#;
        for changed in [true, false] {
            assert_eq!(
                parse(&table.rewrap_key_json(SECRET, rewrap).unwrap()),
                changed
            );
        }
        let predecessor = parse(&table.key_dependencies_json(SECRET).unwrap());
        assert_eq!(
            predecessor["key_dependencies"]["file"]["key_reference"],
            "key"
        );
        assert_eq!(
            predecessor["key_dependencies"]["field"]["key_reference"],
            "next"
        );
        assert!(table.retired_key_dependencies_json(SECRET, "").is_err());
        let mut request = json!({
            "operation_id":"1234567890abcdef1234567890abcdef", "expected_file_id":id,
            "file_key_id":"next","field_key_id":"next","max_rows":1,
            "stage_only":true,"after_rows":0
        });
        let advance = |db: &Database, request: &Value| {
            db.protected_table("reports")
                .rekey_field_json(SECRET, request.to_string().as_bytes())
                .map(|out| parse(&out))
        };
        request["copy_limits"] = json!({"timeout_ms":60_000, "max_batch_bytes":1});
        assert_eq!(advance(&db, &request).unwrap_err(), Error::InvalidArgument);
        assert_eq!(
            parse(&table.key_dependencies_json(SECRET).unwrap()),
            predecessor
        );
        request["copy_limits"]["max_batch_bytes"] = json!(2_097_152);
        // Discard the reply before learning which rows were durable.
        drop(advance(&db, &request).unwrap());
        let inventory = parse(&table.file_inventory_json(SECRET).unwrap());
        assert!(
            inventory["file_generations"]
                .as_array()
                .unwrap()
                .iter()
                .any(|file| file["role"] == "pending")
        );
        db.close().unwrap();

        let db = open(root);
        request["copy_limits"] = json!({"timeout_ms":45_000});
        let mut changed = request.clone();
        changed["max_rows"] = 2.into();
        assert!(advance(&db, &changed).is_err());
        let mut staged = advance(&db, &request).unwrap();
        for rows in 1..=3 {
            assert_eq!(staged["rows_copied"], rows);
            assert_eq!(staged["complete"], false);
            assert_eq!(staged["file_id"], id);
            if rows < 3 {
                assert!(staged.get("staged_file_id").is_none());
                request["after_rows"] = staged["rows_copied"].clone();
                staged = advance(&db, &request).unwrap();
            }
        }
        assert_eq!(staged["staged_file_id"].as_str().unwrap().len(), 32);
        assert_ne!(staged["staged_file_id"], id);
        db.close().unwrap();

        let db = open(root);
        let table = db.protected_table("reports");
        assert_eq!(advance(&db, &request).unwrap(), staged);
        assert_eq!(
            parse(&table.key_dependencies_json(SECRET).unwrap()),
            predecessor
        );
        request["stage_only"] = false.into();
        assert!(advance(&db, &request).is_err());
        assert_eq!(
            request.as_object_mut().unwrap().remove("after_rows"),
            Some(json!(2))
        );
        request["verified_successor"] = json!({"file_id": id, "rows_copied": 3});
        assert!(advance(&db, &request).is_err());
        request["verified_successor"] = json!({
            "file_id": staged["staged_file_id"], "rows_copied": staged["rows_copied"]
        });
        request["stage_only"] = true.into();
        assert_eq!(advance(&db, &request).unwrap(), staged);
        request["stage_only"] = false.into();
        let completed = advance(&db, &request).unwrap();
        assert_eq!(completed["complete"], true);
        assert_eq!(completed["file_id"], staged["staged_file_id"]);
        assert_eq!(advance(&db, &request).unwrap(), completed);
        assert_eq!(completed["rows_copied"], 3);
        assert_ne!(completed["file_id"].as_str().unwrap(), id);
        assert!(table.retired_key_dependencies_json(&[0; 32], "").is_err());
        assert_eq!(
            parse(&table.retired_key_dependencies_json(SECRET, "").unwrap()),
            predecessor
        );
        table.verify_retired_file(SECRET, "").unwrap();
        assert!(
            table
                .reclaim_retired_file_json(SECRET, "", &[0; 32])
                .is_err()
        );
        table.verify_retired_file(SECRET, "").unwrap();
        let enrollment = parse(&table.policy_json().unwrap());
        let files = enrollment["retired_generations"]["files"]
            .as_array()
            .unwrap();
        assert_eq!(files.len(), 1);
        let digest = bytes(&files[0]["keys"]["file_envelope_sha256"]);
        assert_eq!(digest.len(), 32);
        for removed in [true, false] {
            assert_eq!(
                parse(
                    &table
                        .reclaim_retired_file_json(SECRET, "", &digest)
                        .unwrap()
                ),
                removed
            );
            assert!(table.retired_key_dependencies_json(SECRET, "").is_err());
        }
        db.close().unwrap();

        let db = open(root);
        let table = db.protected_table("reports");
        let doctor = grant(
            &parse(&table.policy_json().unwrap()),
            "read",
            &["reader", "doctor"],
            false,
            None,
        );
        for key in ["a", "b", "c"] {
            assert_eq!(
                parse(&table.get(&doctor, key, true).unwrap().0)["notes"],
                "protected"
            );
        }
    });
}

#[test]
fn retired_dependencies_follow_the_physical_version_across_file_rewraps() {
    fixture(|root| {
        let db = open(root);
        db.create_table_json("reports", SCHEMA).unwrap();
        let table = db.protected_table("reports");
        let write = grant(
            &parse(&table.policy_json().unwrap()),
            "write",
            &["writer"],
            false,
            None,
        );
        table
            .put(&write, "item", br#"{"notes":"protected","n":1}"#, &[])
            .unwrap();
        let original = parse(&table.key_dependencies_json(SECRET).unwrap());
        let rewrap = |db: &Database, request: &Value| {
            db.protected_table("reports")
                .rewrap_key_json(SECRET, request.to_string().as_bytes())
                .map(|out| parse(&out))
        };
        let mut request = json!({
            "scope":"file", "key_id":"next", "operation_id":"b2".repeat(16),
            "stage_only":true, "max_file_bytes":67_108_864, "timeout_ms":60_000,
        });
        assert_eq!(rewrap(&db, &request).unwrap(), true);
        let enrollment = parse(&table.policy_json().unwrap());
        let stage = &enrollment["file_rewrap"];
        assert_eq!(policy_hex(&stage["operation_id"]), "b2".repeat(16));
        let claim = json!({
            "version": policy_hex(&stage["successor"]["version"]),
            "file_envelope_sha256": policy_hex(&stage["verified_envelope_sha256"]),
        });
        db.close().unwrap();

        let db = open(root);
        let table = db.protected_table("reports");
        request["verified_successor"] = claim.clone();
        assert_eq!(rewrap(&db, &request).unwrap(), true);
        assert_eq!(
            parse(&table.key_dependencies_json(SECRET).unwrap()),
            original
        );
        request["stage_only"] = false.into();
        let mut wrong = request.clone();
        wrong["operation_id"] = json!("c3".repeat(16));
        assert!(rewrap(&db, &wrong).is_err());
        wrong = request.clone();
        wrong["verified_successor"]["file_envelope_sha256"] =
            original["key_dependencies"]["file_envelope_sha256"].clone();
        assert!(rewrap(&db, &wrong).is_err());
        wrong = request.clone();
        wrong["max_file_bytes"] = 1.into();
        assert!(rewrap(&db, &wrong).is_err());
        assert_eq!(
            parse(&table.key_dependencies_json(SECRET).unwrap()),
            original
        );
        assert_eq!(rewrap(&db, &request).unwrap(), true);
        assert_eq!(rewrap(&db, &request).unwrap(), false);
        let next = parse(&table.key_dependencies_json(SECRET).unwrap());
        assert_eq!(
            next["key_dependencies"]["file_envelope_sha256"],
            claim["file_envelope_sha256"]
        );
        assert_eq!(original["file_id"], next["file_id"]);
        assert_ne!(
            original["file_wrapping_key_id"],
            next["file_wrapping_key_id"]
        );
        let inventory = parse(&table.file_inventory_json(SECRET).unwrap());
        let active = inventory["file_generations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["role"] == "active")
            .unwrap();
        let version = active["version"].as_str().unwrap();
        assert_eq!(claim["version"], version);
        assert!(
            table
                .retired_key_dependencies_json(SECRET, version)
                .is_err()
        );
        table
            .rewrap_key_json(SECRET, br#"{"scope":"file","key_id":"key"}"#)
            .unwrap();
        db.close().unwrap();

        let db = open(root);
        let table = db.protected_table("reports");
        let current = parse(&table.key_dependencies_json(SECRET).unwrap());
        assert_eq!(current["file_id"], original["file_id"]);
        let before = &original["key_dependencies"];
        let after = &current["key_dependencies"];
        assert_eq!(before["file"], after["file"]);
        assert_ne!(
            before["file_envelope_sha256"],
            after["file_envelope_sha256"]
        );
        assert_eq!(
            before["field_envelope_sha256"],
            after["field_envelope_sha256"]
        );
        let bounded = |request: &Value| {
            table
                .retired_file_json(SECRET, request.to_string().as_bytes())
                .map(|out| parse(&out))
        };
        assert_eq!(
            table.retired_file_json(SECRET, b"").unwrap_err(),
            Error::InvalidArgument
        );
        assert!(bounded(&json!({"action":"verify","version":null,"timeout_ms":0})).is_err());
        for (suffix, expected) in [("", original), (version, next)] {
            assert_eq!(
                parse(&table.retired_key_dependencies_json(SECRET, suffix).unwrap()),
                expected
            );
            let mut action = json!({
                "action":"verify", "version":(!suffix.is_empty()).then_some(suffix), "timeout_ms":60_000
            });
            assert_eq!(bounded(&action).unwrap(), true);
            action["action"] = "dependencies".into();
            assert_eq!(bounded(&action).unwrap(), expected);
            action["envelope_sha256"] =
                expected["key_dependencies"]["file_envelope_sha256"].clone();
            assert!(bounded(&action).is_err());
            action["action"] = "reclaim".into();
            let mut wrong = action.clone();
            wrong["envelope_sha256"] = current["key_dependencies"]["file_envelope_sha256"].clone();
            assert!(bounded(&wrong).is_err());
            assert_eq!(bounded(&action).unwrap(), true);
            assert_eq!(bounded(&action).unwrap(), false);
            assert!(table.retired_key_dependencies_json(SECRET, suffix).is_err());
        }
        assert!(
            table
                .retired_key_dependencies_json(SECRET, "invalid")
                .is_err()
        );
    });
}

#[test]
fn bounded_plaintext_staging_retries_the_acknowledged_window_after_reopen() {
    fixture(|root| {
        let source = root.join("source.aflite");
        let input = Database::create(&source, &OpenOptions::new()).unwrap();
        input
            .batch(
                &[
                    WriteIntent::put("a", r#"{"notes":"first","n":1}"#),
                    WriteIntent::put("b", r#"{"notes":"second","n":2}"#),
                    WriteIntent::put("c", r#"{"notes":"last","n":3}"#),
                ],
                1,
            )
            .unwrap();
        input.close().unwrap();
        let pin = format!("{:x}", Sha256::digest(fs::read(&source).unwrap()));
        let operation = "1234567890abcdef1234567890abcdef";
        let copy_page = |db: &Database, id: &str, after: u64, limit: u32, budget: u32| {
            let window = json!({
                "operation_id":id, "after_rows":after, "max_rows":limit,
                "copy_limits":{"max_batch_bytes":budget,"timeout_ms":60_000}
            });
            db.protected_table("reports")
                .stage_plaintext_page_json(
                    SECRET,
                    SCHEMA,
                    &source,
                    &pin,
                    window.to_string().as_bytes(),
                )
                .map(|out| parse(&out))
        };
        let page = |db: &Database, id: &str, after: u64, limit: u32| {
            copy_page(db, id, after, limit, 2_097_152)
        };
        let db = open(root);
        assert!(page(&db, &operation.to_uppercase(), 0, 1).is_err());
        assert!(page(&db, &"0".repeat(32), 0, 1).is_err());
        assert!(page(&db, operation, 0, 0).is_err());
        assert!(page(&db, operation, 0, 257).is_err());
        assert!(page(&db, operation, 1, 1).is_err());
        assert_eq!(
            copy_page(&db, operation, 0, 1, 1).unwrap_err(),
            Error::InvalidArgument
        );
        let first = page(&db, operation, 0, 1).unwrap();
        let id = first["file_id"].as_str().unwrap();
        assert_eq!(first["source_sha256"], pin);
        assert_eq!(first["rows"], 1);
        assert_eq!(first["resumed_rows"], 0);
        assert_eq!(first["verified"], false);
        db.close().unwrap();

        let db = open(root);
        let table = db.protected_table("reports");
        let jobs = parse(&db.pending_protected_migrations_json(SECRET).unwrap());
        assert_eq!(jobs[0]["state"], "copying");
        assert_eq!(jobs[0]["operation_id"], operation);
        assert_eq!(jobs[0]["file_id"], id);
        assert!(
            table
                .migrate_plaintext_json(SECRET, SCHEMA, &source, &pin)
                .is_err()
        );
        assert!(page(&db, &"f".repeat(32), 1, 1).is_err());
        let replay = page(&db, operation, 0, 1).unwrap();
        assert_eq!(replay["rows"], 1);
        assert_eq!(replay["resumed_rows"], 1);
        assert_eq!(replay["file_id"], id);
        assert_eq!(replay["verified"], false);
        let verified = page(&db, operation, 1, 2).unwrap();
        assert_eq!(verified["rows"], 3);
        assert_eq!(verified["resumed_rows"], 1);
        assert_eq!(verified["file_id"], id);
        assert_eq!(verified["verified"], true);
        fs::remove_file(&source).unwrap();
        assert_eq!(page(&db, operation, 1, 2).unwrap(), verified);
        let jobs = parse(&db.pending_protected_migrations_json(SECRET).unwrap());
        let mut request = finish_request(&jobs[0], false);
        assert_eq!(request["file_id"], id);
        assert_eq!(request["operation_id"], operation);
        let finish = |db: &Database, request: &Value| {
            db.protected_table("reports")
                .finish_plaintext_json(SECRET, SCHEMA, request.to_string().as_bytes())
                .map(|out| parse(&out))
        };
        assert_eq!(
            table
                .finish_plaintext_json(SECRET, SCHEMA, b"")
                .unwrap_err(),
            Error::InvalidArgument
        );
        let checked = finish(&db, &request).unwrap();
        assert!(checked.get("verified").is_none());
        assert!(table.policy_json().is_err());
        db.close().unwrap();

        let db = open(root);
        let table = db.protected_table("reports");
        assert_eq!(finish(&db, &request).unwrap(), checked);
        request["publish"] = true.into();
        for (field, value) in [
            ("table_id", json!(0)),
            ("stage_id", json!("cc".repeat(16))),
            ("file_id", json!("dd".repeat(16))),
            ("operation_id", Value::Null),
            ("source_sha256", json!("aa".repeat(32))),
            ("file_sha256", json!("bb".repeat(32))),
            ("rows", json!(2)),
            ("timeout_ms", json!(0)),
        ] {
            let mut wrong = request.clone();
            wrong[field] = value;
            assert!(finish(&db, &wrong).is_err(), "accepted changed {field}");
        }
        assert_eq!(
            parse(&db.pending_protected_migrations_json(SECRET).unwrap()),
            jobs
        );
        let published = finish(&db, &request).unwrap();
        assert_eq!(published, checked);
        assert!(!source.exists());
        assert_eq!(published["file_id"], id);
        assert_eq!(published["rows"], 3);
        let doctor = grant(
            &parse(&table.policy_json().unwrap()),
            "read",
            &["reader", "doctor"],
            false,
            None,
        );
        for (key, expected) in [("a", "first"), ("b", "second"), ("c", "last")] {
            assert_eq!(
                parse(&table.get(&doctor, key, true).unwrap().0)["notes"],
                expected
            );
        }
        assert_eq!(
            parse(&db.pending_protected_migrations_json(SECRET).unwrap()),
            json!([])
        );
    });
}

#[test]
fn migrate_released_plaintext_and_restore_a_pinned_hosted_backup() {
    fixture(|root| {
        const RELEASED: &[u8] =
            include_bytes!("../../../../go/pkg/embedded/testdata/field-v0.3.12.afb");
        const PIN: &str = "60b03b18c4df37878f4fd0b4e22d08147c457eb5cadbb0878df980c741195718";
        let wrong = "0".repeat(64);
        let source = root.join("released.afb");
        fs::write(&source, RELEASED).unwrap();
        let hosted = |name: &str| {
            Database::open(
                root.join(name),
                &OpenOptions::new()
                    .storage(Storage::Directory)
                    .profile(Profile::Hosted),
            )
            .unwrap()
        };
        let db = hosted("original");
        configure(&db, root);
        let table = db.protected_table("reports");
        assert!(
            table
                .stage_plaintext_json(SECRET, SCHEMA, &source, &wrong)
                .is_err()
        );
        let receipt = table
            .stage_plaintext_json(SECRET, SCHEMA, &source, PIN)
            .unwrap();
        let staged = parse(&receipt);
        let id = staged["file_id"].as_str().unwrap();
        assert!(!id.is_empty());
        let reserved = parse(&db.pending_protected_migrations_json(SECRET).unwrap());
        let stage = reserved[0]["stage_id"].as_str().unwrap();
        assert_eq!(stage.len(), 32);
        for byte in stage.bytes() {
            assert!(matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
        }
        db.close().unwrap();
        fs::remove_file(&source).unwrap();

        let db = hosted("original");
        configure(&db, root);
        let pending = parse(&db.pending_protected_migrations_json(SECRET).unwrap());
        assert_eq!(pending.as_array().unwrap().len(), 1);
        assert_eq!(pending[0]["file_id"], id);
        assert_eq!(pending[0]["stage_id"], stage);
        assert_eq!(pending[0]["source_sha256"], PIN);
        assert_eq!(pending[0]["state"], "verified");
        let table = db.protected_table("reports");
        assert!(table.cancel_plaintext_copy(SECRET, id).is_err());
        let verification = finish_request(&pending[0], false);
        assert!(verification["operation_id"].is_null());
        assert_eq!(
            table
                .finish_plaintext_json(SECRET, SCHEMA, verification.to_string().as_bytes())
                .unwrap(),
            receipt
        );
        assert!(
            table
                .migrate_plaintext_json(SECRET, SCHEMA, &source, &wrong)
                .is_err()
        );
        assert_eq!(
            table
                .migrate_plaintext_json(SECRET, SCHEMA, &source, PIN)
                .unwrap(),
            receipt
        );
        let archive = root.join("backup.afe");
        let transfer = root.join("transfer");
        db.backup_encrypted_file(&archive, &transfer, []).unwrap();
        let pin = format!("{:x}", Sha256::digest(fs::read(&archive).unwrap()));
        db.close().unwrap();
        fs::remove_dir_all(root.join("original")).unwrap();

        let db = hosted("restored");
        assert!(
            db.import_encrypted_file_pinned(&archive, &transfer, "", &pin)
                .is_err()
        );
        configure(&db, root);
        assert!(
            db.import_encrypted_file_pinned(&archive, &transfer, "", &wrong)
                .is_err()
        );
        db.import_encrypted_file_pinned(&archive, &transfer, "", &pin)
            .unwrap();
        db.close().unwrap();
        fs::remove_file(archive).unwrap();
        fs::remove_file(transfer).unwrap();

        let db = hosted("restored");
        configure(&db, root);
        let table = db.protected_table("reports");
        let policy = parse(&table.policy_json().unwrap());
        let read = grant(&policy, "read", &["reader"], false, None);
        let doctor = grant(&policy, "read", &["reader", "doctor"], false, None);
        assert_eq!(
            parse(&table.get(&read, "a", false).unwrap().0),
            json!({"count":1})
        );
        assert_eq!(
            parse(&table.get(&doctor, "a", true).unwrap().0)["notes"],
            "released-test-value"
        );
    });
}
