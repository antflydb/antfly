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

use antfly_sdk::types::QueryTemporarilyUnavailableError;
use serde_json::json;

#[test]
fn query_refusals_distinguish_pre_submission_overload_from_delivery_failure() {
    let refusal = |code: &str| {
        json!({
            "code": code,
            "message": "temporarily unavailable",
            "retryable": true,
        })
    };
    for code in [
        "generator_outbound_overloaded",
        "decision_provider_unavailable",
        "distributed_query_unavailable",
        "reranker_temporarily_unavailable",
    ] {
        let payload = refusal(code);
        let parsed: QueryTemporarilyUnavailableError =
            serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), payload);
    }
    for code in ["generator_transport_failure", "forbidden", "57014"] {
        assert!(serde_json::from_value::<QueryTemporarilyUnavailableError>(refusal(code)).is_err());
    }
}
