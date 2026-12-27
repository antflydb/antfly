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

//! Standalone consumer built from the two verified .crate archives.
use antfly_embedded::{Database, OpenMode, OpenOptions, Profile};
use serde_json::{Value, json};

fn exercise() {
    let args: Vec<_> = std::env::args().collect();
    let options = OpenOptions::new()
        .directory_keyring("rust/recovery", "directory.json")
        .profile(Profile::Hosted);
    match args[1].as_str() {
        "import" => {
            for lite in [true, false] {
                let db = if lite {
                    Database::create("rust.aflite", &OpenOptions::new().file_keyring("lite.json"))
                        .unwrap()
                } else {
                    Database::open("directory", &options).unwrap()
                };
                for (path, ring, digest) in [
                    ("input.afe", "transfer.json", "0".repeat(64)),
                    ("input.afe", "directory.json", args[2].clone()),
                    ("damaged.afe", "transfer.json", args[3].clone()),
                ] {
                    assert!(
                        db.import_encrypted_file_pinned(path, ring, "", &digest)
                            .is_err()
                    );
                    let tables: Vec<String> =
                        serde_json::from_slice(&db.list_tables_json().unwrap()).unwrap();
                    assert!(!tables.iter().any(|t| t == "orders" || t == "records"));
                }
                db.import_encrypted_file_pinned("input.afe", "transfer.json", "", &args[2])
                    .unwrap();
                db.close().unwrap();
            }
        }
        "export" => {
            let readonly = options.mode(OpenMode::Readonly);
            assert!(
                Database::open(
                    "directory",
                    &readonly
                        .clone()
                        .directory_keyring("wrong", "directory.json")
                )
                .is_err()
            );
            let lite = OpenOptions::new().mode(OpenMode::Readonly);
            assert!(Database::open("rust.aflite", &lite).is_err());
            assert!(
                Database::open("rust.aflite", &lite.clone().file_keyring("directory.json"))
                    .is_err()
            );
            let note = std::fs::read_to_string("marker").unwrap();
            let payload = std::fs::read_to_string("payload").unwrap();
            for (path, opts) in [
                ("rust.aflite", lite.file_keyring("lite.json")),
                ("directory", readonly),
            ] {
                let db = Database::open(path, &opts).unwrap();
                if path == "rust.aflite" {
                    assert!(db.check().unwrap().valid);
                }
                let record = db
                    .open_table("records")
                    .unwrap()
                    .lookup_json("doc")
                    .unwrap();
                assert!(
                    serde_json::from_slice::<Value>(&record).unwrap()
                        == json!({"note": note, "data": payload}),
                    "document mismatch in {path}"
                );
                let query = json!({"statement":"SELECT note FROM orders WHERE _id = 'item'"});
                let result = db.sql_json(query.to_string()).unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&result).unwrap()["rows"],
                    json!([[note]])
                );
                if path == "directory" {
                    db.backup_encrypted_file("output.afe", "return.json", [])
                        .unwrap();
                }
                db.close().unwrap();
            }
        }
        _ => panic!("expected import or export"),
    }
}

fn main() {
    std::thread::Builder::new()
        .stack_size(antfly_embedded::MIN_THREAD_STACK_SIZE)
        .spawn(exercise)
        .unwrap()
        .join()
        .unwrap();
}
