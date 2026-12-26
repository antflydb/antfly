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

//! Write an encrypted backup or replay restore admission in the local recovery fixture.
//! Read the complete input on stdin to avoid putting authorization in argv.

use antfly_sdk::{new_client, types};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::Deserialize;

#[derive(Deserialize)]
struct Replay {
    url: String,
    authorization: String,
    table: String,
    #[serde(flatten)]
    operation: Operation,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Operation {
    Backup {
        backup: types::BackupRequest,
    },
    Restore {
        key: types::RestoreTableIdempotencyKey,
        request: types::RestoreRequest,
    },
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: Replay = serde_json::from_reader(std::io::stdin())?;
    let mut headers = HeaderMap::new();
    let mut auth = HeaderValue::from_str(&input.authorization)?;
    auth.set_sensitive(true);
    headers.insert(AUTHORIZATION, auth);
    let http = reqwest::Client::builder()
        .default_headers(headers)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(std::time::Duration::from_secs(45))
        .build()?;
    let client = new_client(&input.url, http);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    match input.operation {
        Operation::Backup { backup } => {
            let result = runtime.block_on(client.backup_table(&input.table, &backup))?;
            serde_json::to_writer(std::io::stdout(), &*result)?;
        }
        Operation::Restore { key, request } => {
            let job = runtime.block_on(client.restore_table(&input.table, Some(&key), &request))?;
            serde_json::to_writer(std::io::stdout(), &*job)?;
        }
    }
    Ok(())
}
