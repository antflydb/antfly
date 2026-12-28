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

#![cfg(not(target_arch = "wasm32"))]

use antfly_sdk::{Client, Error, new_client, new_client_with_token};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::time::Duration;

#[test]
fn model_replacement_is_not_replayed_on_redirect() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let change = serde_json::from_value(serde_json::json!({
        "provider": "openai", "model": "next", "role": "reviewer"
    }))
    .unwrap();

    for status in [301, 302, 303, 307, 308] {
        for mode in ["plain", "token", "external"] {
            // A custom transport controls its own GET redirects. A 303
            // redirects to GET, while the others could repeat the PATCH.
            if status == 303 && mode == "external" {
                continue;
            }
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let client = match mode {
                "plain" => Client::new(&url),
                "token" => new_client_with_token(&url, "local-test").unwrap(),
                _ => new_client(&url, reqwest::Client::new()),
            };
            // Close the listener after the first delivery. A second
            // attempt would yield a transport error or a different status.
            let server = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                drop(listener);
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&socket);
                let mut head = String::new();
                while !head.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut head).unwrap() > 0);
                }
                assert!(head.starts_with("PATCH /db/v1/tables/t/artifacts/a/enrichment "));
                let length: usize = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .unwrap()
                    .1
                    .trim()
                    .parse()
                    .unwrap();
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["model"], "next");
                write!(socket, "HTTP/1.1 {status} Redirect\r\nLocation: /again\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            });
            let outcome = runtime.block_on(client.replace_artifact_model("t", "a", &change));
            match outcome {
                Err(Error::UnexpectedResponse(response)) => assert_eq!(response.status(), status),
                other => panic!("{mode} redirect {status} followed or lost: {other:?}"),
            }
            server.join().unwrap();
        }
    }
}
