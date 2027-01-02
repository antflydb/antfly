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

use antfly_sdk::{Client, types};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::time::Duration;

#[test]
fn managed_lookup_preserves_unfiltered_calls_and_forwards_each_filter_once() {
    const FILTER: &str = r#"{"term":{"ward":"A+B & C/50% #1"}}"#;
    const FIELDS: &str = "patient.*,-patient.notes";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let client = Client::new(&base);
    let server = std::thread::spawn(move || {
        for (index, key) in ["public", "filtered", "public", "filtered", "denied"]
            .into_iter()
            .enumerate()
        {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&socket);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut head).unwrap() > 0);
            }
            let target = head.split_whitespace().nth(1).unwrap();
            let url = reqwest::Url::parse(&format!("{base}{target}")).unwrap();
            let scope = if index < 2 {
                ""
            } else {
                "/databases/clinic/namespaces/care"
            };
            assert_eq!(
                url.path(),
                format!("/db/v1{scope}/tables/docs/documents/{key}")
            );
            let values = |name: &str| {
                url.query_pairs()
                    .filter(|(param, _)| param == name)
                    .map(|(_, value)| value.into_owned())
                    .collect::<Vec<_>>()
            };
            if key == "public" {
                assert!(url.query_pairs().next().is_none());
            } else {
                assert_eq!(values("filter_query"), [FILTER]);
                assert_eq!(values("fields"), [FIELDS]);
                assert_eq!(values("decrypt"), ["true"]);
            }
            let (status, body) = if key == "denied" {
                ("403 Forbidden", r#"{"error":"denied"}"#)
            } else {
                ("200 OK", r#"{"title":"A"}"#)
            };
            write!(socket, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let filter = FILTER.parse::<types::LookupKeyFilterQuery>().unwrap();
        let scoped = FILTER
            .parse::<types::LookupNamespaceTableDocumentFilterQuery>()
            .unwrap();
        let database = "clinic".parse().unwrap();
        let namespace = "care".parse().unwrap();
        let table = "docs".parse().unwrap();
        // Exercise the original positional signatures against the same client.
        client
            .lookup_key("docs", "public", None, None, None, None)
            .await
            .unwrap();
        let doc = client
            .lookup_key_with_filter_query(
                "docs",
                "filtered",
                None,
                None,
                Some(true),
                Some(FIELDS),
                Some(&filter),
            )
            .await
            .unwrap();
        assert_eq!(doc["title"], "A");
        client
            .lookup_namespace_table_document(
                &database, &namespace, &table, "public", None, None, None, None,
            )
            .await
            .unwrap();
        for key in ["filtered", "denied"] {
            let result = client
                .lookup_namespace_table_document_with_filter_query(
                    &database,
                    &namespace,
                    &table,
                    key,
                    None,
                    None,
                    Some(true),
                    Some(FIELDS),
                    Some(&scoped),
                )
                .await;
            if key == "denied" {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap()["title"], "A");
            }
        }
    });
    server.join().unwrap();
}
