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

#![allow(clippy::all)]

use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};

#[cfg(not(target_arch = "wasm32"))]
mod request_admission;
#[cfg(not(target_arch = "wasm32"))]
pub use request_admission::{
    ClientCapacityError, RequestAdmission, RequestAdmissionConfig, RequestAdmissionStats,
    client_capacity_error,
};

#[cfg(not(target_arch = "wasm32"))]
impl Client {
    /// Share a bounded request owner with this handle. Existing clones retain
    /// their previous owner; clones created afterward share the supplied owner.
    pub fn with_request_admission(mut self, admission: RequestAdmission) -> Self {
        self.admission = Some(admission);
        self
    }

    pub fn request_admission(&self) -> Option<&RequestAdmission> {
        self.admission.as_ref()
    }

    /// Reject new and queued requests across every handle sharing this owner.
    /// Active response bodies retain capacity until EOF, failure or drop.
    pub fn close(&self) {
        if let Some(owner) = &self.admission {
            owner.close();
        }
    }
}

pub const MAX_ARTIFACT_SOURCES: usize = 64;

#[test]
fn sql_catalog_recovery_preserves_unknown_receipts_and_exact_integer_strings() {
    let receipt = serde_json::json!({
        "kind": "sequence", "operation": "create", "database": "postgres",
        "namespace": "public", "name": "counter", "state": "unknown",
        "recovery_token": "retained-operation", "object_id": "18446744073709551615",
        "generation": "9007199254740993",
        "diagnostic": {"code": "40003", "message": "observe only", "retryable": false}
    });
    let value: types::SqlCatalogOperationReceipt = serde_json::from_value(receipt.clone()).unwrap();
    assert_eq!(serde_json::to_value(value).unwrap(), receipt);
    let response = serde_json::json!({
        "columns": [], "rows": [], "rows_affected": 0, "command_tag": "DDL PENDING",
        "catalog_receipt": receipt
    });
    let failure: types::SqlExecutionFailure = serde_json::from_value(response).unwrap();
    let restored = serde_json::to_value(failure).unwrap();
    assert_eq!(
        restored["catalog_receipt"]["recovery_token"],
        "retained-operation"
    );
    assert_eq!(
        restored["catalog_receipt"]["object_id"],
        "18446744073709551615"
    );
    let failure: types::SqlExecutionFailure = serde_json::from_value(serde_json::json!({
        "code": "42501", "message": "denied", "retryable": false
    }))
    .unwrap();
    assert_eq!(serde_json::to_value(failure).unwrap()["code"], "42501");
}

#[test]
fn sql_notifications_preserve_opaque_cursors_and_sender_identity() {
    let body = serde_json::json!({
        "notifications": [{"channel": "events", "payload": "updated", "sender_pid": 42}],
        "cursor": "ffffffffffffffff007f", "pending": false
    });
    let page: types::SqlNotificationPage = serde_json::from_value(body.clone()).unwrap();
    assert_eq!(serde_json::to_value(page).unwrap(), body);
}

/// A successful metadata mutation. `Committed` is not a failed write: observe
/// table/schema status instead of replaying the mutation. ResponseValue retains
/// the HTTP status and headers, including the schema ETag.
#[derive(Debug, Clone)]
pub enum MutationOutcome<T> {
    Completed(T),
    Committed(types::CommittedMutationOutcome),
}

fn valid_restore_hex(value: &str, width: usize) -> bool {
    value.len() == width
        && value
            .bytes()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

fn valid_restore_id(value: &str, width: usize) -> bool {
    valid_restore_hex(value, width) && !value.bytes().all(|c| c == b'0')
}

fn validate_restore_policy(body: &types::RestoreRequest) -> Result<(), Error<types::Error>> {
    if let Some(policy) = body.destination_primary_key_policy_id.as_deref()
        && !valid_restore_id(policy, 32)
    {
        return Err(Error::InvalidRequest(
            "invalid destination key policy".into(),
        ));
    }
    if let Some(pin) = body.table_manifest_sha256.as_deref() {
        if !valid_restore_hex(pin, 64) {
            return Err(Error::InvalidRequest(
                "invalid table manifest SHA-256".into(),
            ));
        }
        if body.destination_primary_key_policy_id.is_some() {
            return Err(Error::InvalidRequest(
                "table manifest SHA-256 cannot be combined with a destination key policy".into(),
            ));
        }
    }
    Ok(())
}

fn valid_restore_manifest(job: &types::RestoreJob) -> bool {
    job.table_manifest_sha256.as_deref().is_none_or(|pin| {
        valid_restore_hex(pin, 64)
            && matches!(job.scope, types::RestoreJobScope::Table)
            && job.destination_primary_key_policy_id.is_none()
            && job.native_manifest_sha256.is_none()
            && job.manifest_policy_generation.is_none()
            && job.manifest_repository_id.is_none()
            && job.manifest_mldsa_key_sha256.is_none()
            && job.manifest_slhdsa_key_sha256.is_none()
    })
}

// Check explicit pins only at admission. Historical jobs can omit them.
fn pinned_restore_admission(
    job: &types::RestoreJob,
    request: &types::RestoreRequest,
    idempotency_key: Option<&str>,
) -> bool {
    if job.job_id.trim().is_empty()
        || job
            .table_name
            .as_deref()
            .is_some_and(|name| name.trim().is_empty())
        || job.destination_primary_key_policy_id.as_deref()
            != request.destination_primary_key_policy_id.as_deref()
        || idempotency_key.is_some_and(|key| job.idempotency_key.as_deref() != Some(key))
    {
        return false;
    }
    request.table_manifest_sha256.is_some()
        || (job.table_name.is_some() && valid_signed_manifest(job))
}

fn valid_signed_manifest(job: &types::RestoreJob) -> bool {
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    job.manifest_policy_generation
        .is_some_and(|value| value > 0)
        && job
            .manifest_repository_id
            .as_deref()
            .is_some_and(|id| valid_restore_id(id, 64))
        && [
            job.native_manifest_sha256.as_deref(),
            job.manifest_mldsa_key_sha256.as_deref(),
            job.manifest_slhdsa_key_sha256.as_deref(),
        ]
        .into_iter()
        .all(|pin| pin.is_some_and(|value| valid_restore_id(value, 64) && value != EMPTY_SHA256))
}

async fn decode_table_restore(
    response: reqwest::Response,
    request: &types::RestoreRequest,
    idempotency_key: Option<&str>,
) -> Result<ResponseValue<types::RestoreJob>, Error<types::Error>> {
    const UNCERTAIN: &str = "Restore admission is uncertain. Reconcile the original restore using the original idempotency key before retrying.";
    let pinned = request.destination_primary_key_policy_id.is_some()
        || request.table_manifest_sha256.is_some();
    let job = match ResponseValue::<types::RestoreJob>::from_response(response).await {
        Ok(job) => job,
        Err(_) if pinned => return Err(Error::Custom(UNCERTAIN.into())),
        Err(error) => return Err(error),
    };
    if job.backup_id != *request.backup_id
        || !matches!(job.scope, types::RestoreJobScope::Table)
        || !valid_restore_manifest(&job)
        || job.table_manifest_sha256.as_deref() != request.table_manifest_sha256.as_deref()
        || (pinned && !pinned_restore_admission(&job, request, idempotency_key))
    {
        return Err(Error::Custom(format!(
            "Restore job identity, destination policy or manifest pins do not match. {UNCERTAIN}"
        )));
    }
    Ok(job)
}

fn valid_restore_progress(job: &types::RestoreJob) -> bool {
    valid_restore_manifest(job)
        && job
            .destination_primary_key_policy_id
            .as_deref()
            .is_none_or(|id| valid_restore_id(id, 32) && valid_signed_manifest(job))
}

/// Compare a poll, cancellation or replay with the original admission.
/// Worker attempts and status can change without changing the restore identity.
pub fn verify_restore_progress(
    initial: &types::RestoreJob,
    observed: &types::RestoreJob,
) -> Result<(), Error<types::Error>> {
    if !valid_restore_progress(initial)
        || !valid_restore_progress(observed)
        || initial.job_id != observed.job_id
        || initial.created_at_ms != observed.created_at_ms
        || initial.scope != observed.scope
        || initial.backup_id != observed.backup_id
        || initial.table_name != observed.table_name
        || initial.idempotency_key != observed.idempotency_key
        || initial.table_manifest_sha256 != observed.table_manifest_sha256
        || initial.destination_primary_key_policy_id != observed.destination_primary_key_policy_id
        || initial.native_manifest_sha256 != observed.native_manifest_sha256
        || initial.manifest_policy_generation != observed.manifest_policy_generation
        || initial.manifest_repository_id != observed.manifest_repository_id
        || initial.manifest_mldsa_key_sha256 != observed.manifest_mldsa_key_sha256
        || initial.manifest_slhdsa_key_sha256 != observed.manifest_slhdsa_key_sha256
    {
        return Err(Error::Custom(
            "restore job identity or manifest pins changed".into(),
        ));
    }
    Ok(())
}

impl Client {
    /// Poll once and verify the result against the original accepted job.
    pub async fn get_restore_progress(
        &self,
        initial: &types::RestoreJob,
    ) -> Result<ResponseValue<types::RestoreJob>, Error<types::Error>> {
        if !valid_restore_progress(initial) {
            return Err(Error::InvalidRequest("invalid restore admission".into()));
        }
        let id = initial
            .job_id
            .as_str()
            .parse()
            .map_err(|_| Error::InvalidRequest("invalid restore job ID".into()))?;
        let observed = self.get_restore_job(&id).await?;
        verify_restore_progress(initial, &observed)?;
        Ok(observed)
    }
}

enum RestoreReceipt<'a> {
    ById(&'a str),
    Cluster(&'a str, Option<&'a str>),
}

async fn decode_restore_receipt(
    response: reqwest::Response,
    expected: RestoreReceipt<'_>,
) -> Result<ResponseValue<types::RestoreJob>, Error<types::Error>> {
    let job = ResponseValue::<types::RestoreJob>::from_response(response).await?;
    let matches = match expected {
        RestoreReceipt::ById(id) => job.job_id.as_str() == id,
        RestoreReceipt::Cluster(backup, key) => {
            job.backup_id == backup
                && matches!(job.scope, types::RestoreJobScope::Cluster)
                && key.is_none_or(|key| job.idempotency_key.as_deref() == Some(key))
        }
    };
    if !matches || !valid_restore_manifest(&job) {
        return Err(Error::Custom(
            "restore job identity or manifest mismatch".into(),
        ));
    }
    Ok(job)
}

async fn decode_restore_list(
    response: reqwest::Response,
) -> Result<ResponseValue<types::RestoreJobList>, Error<types::Error>> {
    let page = ResponseValue::<types::RestoreJobList>::from_response(response).await?;
    if !page.jobs.iter().all(valid_restore_manifest) {
        return Err(Error::Custom("invalid restore job manifest".into()));
    }
    Ok(page)
}

// Preserve the pool, credentials and timeout of a caller-supplied
// transport. A one-shot body also prevents native reqwest cloning the
// PATCH for a redirect or retry. A redirected GET cannot acknowledge it.
fn prepare_artifact_replacement(request: &mut reqwest::Request) -> reqwest::Url {
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(body) = request.body_mut().take() {
        *request.body_mut() = Some(reqwest::Body::wrap(body));
    }
    request.url().clone()
}

async fn artifact_reply_bytes(
    response: reqwest::Response,
) -> Result<(ResponseValue<ByteStream>, Vec<u8>), Error<types::Error>> {
    // A newly queued job has no history or cursors. Retain the request
    // permit through EOF and cap chunked responses as well as fixed ones.
    const LIMIT: usize = 1 << 20;
    let mut reply = ResponseValue::stream(response);
    let mut bytes = Vec::new();
    while let Some(chunk) = std::future::poll_fn(|cx| reply.as_mut().poll_next(cx)).await {
        let chunk = chunk.map_err(Error::ResponseBodyError)?;
        if chunk.len() > LIMIT - bytes.len() {
            return Err(Error::Custom(
                "artifact replacement response too large".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((reply, bytes))
}

async fn decode_artifact_refusal(
    response: reqwest::Response,
) -> Result<ResponseValue<types::Error>, Error<types::Error>> {
    let (reply, bytes) = artifact_reply_bytes(response).await?;
    let error = serde_json::from_slice(&bytes)
        .map_err(|err| Error::InvalidResponsePayload(bytes.into(), err))?;
    reply.map(|_| error)
}

async fn decode_artifact_replacement(
    response: reqwest::Response,
) -> Result<ResponseValue<types::ReplaceArtifactModelSuccess>, Error<types::Error>> {
    use types::ReplaceArtifactModelSuccess as Outcome;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NoJob {}

    let (reply, bytes) = artifact_reply_bytes(response).await?;
    // Serde can also deserialize a struct from a positional array.
    if !bytes.trim_ascii_start().starts_with(b"{") {
        return Err(Error::Custom(
            "expected an artifact replacement object".into(),
        ));
    }
    let outcome = match reply.status() {
        reqwest::StatusCode::OK => {
            serde_json::from_slice::<NoJob>(&bytes).map(|_| Outcome::Object {})
        }
        reqwest::StatusCode::ACCEPTED => {
            serde_json::from_slice(&bytes).map(Outcome::DocumentArtifactReprocessJob)
        }
        _ => {
            return Err(Error::Custom(
                "unexpected artifact replacement status".into(),
            ));
        }
    }
    .map_err(|err| Error::InvalidResponsePayload(bytes.into(), err))?;
    if matches!(&outcome, Outcome::DocumentArtifactReprocessJob(job) if job.job_id == 0) {
        return Err(Error::Custom("invalid artifact reprocess job ID".into()));
    }
    reply.map(|_| outcome)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[test]
fn artifact_replacement_selects_a_bounded_response_by_status() {
    use types::ReplaceArtifactModelSuccess as Outcome;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let decode = |status: u16, body: &str| {
        let response = http::Response::builder()
            .status(status)
            .header("x-request-id", "change")
            .body(reqwest::Body::from(body.to_owned()))
            .unwrap();
        runtime.block_on(decode_artifact_replacement(response.into()))
    };
    let refusal = |body: String| {
        let response = http::Response::builder()
            .status(503)
            .header("retry-after", "3")
            .body(reqwest::Body::from(body))
            .unwrap();
        runtime.block_on(decode_artifact_refusal(response.into()))
    };
    let body = r#"{"error":"busy"}"#;
    let error = refusal(body.into()).unwrap();
    assert_eq!(error.status(), 503);
    assert_eq!(error.headers()["retry-after"], "3");
    assert_eq!(error.error, "busy");
    assert!(refusal(format!("{body}{}", " ".repeat(1 << 20))).is_err());
    let mut job = serde_json::json!({
        "artifact_name":"advice", "attempt_id":0, "cancel_requested":false,
        "created_at_millis":1, "expires_at_millis":2, "failed":0, "failures":[],
        "from_key":"", "job_id":23, "last_updated_at_millis":1, "limit":10,
        "pending_shards":0, "phase":"queued", "reprocess_status":"in_progress",
        "reprocessed":0, "scanned":0, "selection":"previous_model", "shard_cursors":[],
        "skipped":0, "table_name":"docs", "to_key":""
    });
    assert!(matches!(*decode(200, " { } ").unwrap(), Outcome::Object {}));
    let queued = decode(202, &job.to_string()).unwrap();
    assert_eq!(queued.status(), 202);
    assert_eq!(queued.headers()["x-request-id"], "change");
    assert!(matches!(&*queued, Outcome::DocumentArtifactReprocessJob(value) if value.job_id == 23));
    assert!(decode(200, &job.to_string()).is_err());
    job["job_id"] = 0.into();
    assert!(decode(202, &job.to_string()).is_err());
    assert!(decode(202, "{}").is_err());
    for invalid in ["null", "[]", "{} {}", "", "<html/>"] {
        assert!(decode(200, invalid).is_err());
    }
    assert!(decode(200, &format!("{}{{}}", " ".repeat(1 << 20))).is_err());
}

async fn decode_mutation_response<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    response: reqwest::Response,
    empty: Option<T>,
) -> Result<ResponseValue<MutationOutcome<T>>, Error<types::Error>> {
    match response.status() {
        reqwest::StatusCode::ACCEPTED => {
            ResponseValue::<types::CommittedMutationOutcome>::from_response(response)
                .await?
                .map(MutationOutcome::Committed)
        }
        reqwest::StatusCode::NO_CONTENT => {
            let value =
                empty.ok_or_else(|| Error::Custom("unexpected empty mutation response".into()))?;
            ResponseValue::empty(response).map(|()| MutationOutcome::Completed(value))
        }
        reqwest::StatusCode::OK | reqwest::StatusCode::CREATED => {
            ResponseValue::<T>::from_response(response)
                .await?
                .map(MutationOutcome::Completed)
        }
        _ => Err(Error::UnexpectedResponse(response)),
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[test]
fn encrypted_restore_requires_the_admitted_policy_and_source() {
    let policy = "a".repeat(32);
    let mut body = serde_json::json!({
        "backup_id": "daily", "connection": "reader", "location": "gs://bucket/backups",
        "destination_primary_key_policy_id": policy,
    });
    let request: types::RestoreRequest = serde_json::from_value(body.clone()).unwrap();
    validate_restore_policy(&request).unwrap();
    body["destination_primary_key_policy_id"] = "0".repeat(32).into();
    assert!(validate_restore_policy(&serde_json::from_value(body).unwrap()).is_err());

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let job = serde_json::json!({
        "job_id":"123", "attempt_id":1, "backup_id":"daily", "scope":"table",
        "table_name":"public.docs", "idempotency_key":"original",
        "phase":"running", "cancel_requested":false, "completed_table_count":0,
        "durability_pending_table_count":0, "published_table_count":0,
        "created_at_ms":1, "updated_at_ms":2, "destination_primary_key_policy_id":policy,
        "native_manifest_sha256":"a".repeat(64), "manifest_policy_generation":u64::MAX,
        "manifest_repository_id":"b".repeat(64), "manifest_mldsa_key_sha256":"c".repeat(64),
        "manifest_slhdsa_key_sha256":"d".repeat(64),
    });
    let decode = |job: &serde_json::Value, request: &types::RestoreRequest, key: Option<&str>| {
        let response = http::Response::builder()
            .status(202)
            .body(reqwest::Body::from(job.to_string()))
            .unwrap();
        runtime.block_on(decode_table_restore(response.into(), request, key))
    };
    for _ in 0..2 {
        let admitted = decode(&job, &request, Some("original")).unwrap();
        assert_eq!(admitted.job_id.as_str(), "123");
        assert_eq!(admitted.manifest_policy_generation, Some(u64::MAX));
    }
    let mut without_key = job.clone();
    without_key
        .as_object_mut()
        .unwrap()
        .remove("idempotency_key");
    decode(&without_key, &request, None).unwrap();

    use serde_json::{Value, json};
    let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    for (field, invalid) in [
        ("job_id", json!("")),
        ("table_name", json!("")),
        ("scope", json!("cluster")),
        ("backup_id", json!("other")),
        ("idempotency_key", json!("other")),
        ("destination_primary_key_policy_id", json!("b".repeat(32))),
        ("native_manifest_sha256", json!(empty)),
        ("manifest_policy_generation", json!(0)),
        ("manifest_policy_generation", json!(-1)),
        ("manifest_policy_generation", json!(true)),
        ("manifest_policy_generation", json!(u64::MAX as f64)), // Rounds to 2^64.
        ("manifest_repository_id", json!("0".repeat(64))),
        ("manifest_mldsa_key_sha256", json!("A".repeat(64))),
        ("manifest_mldsa_key_sha256", json!(empty)),
        ("manifest_slhdsa_key_sha256", json!(empty)),
        ("manifest_slhdsa_key_sha256", json!("a".repeat(63))),
    ] {
        let mut changed = job.clone();
        for value in [Value::Null, invalid] {
            if value.is_null() {
                changed.as_object_mut().unwrap().remove(field);
            } else {
                changed[field] = value;
            }
            let error = decode(&changed, &request, Some("original")).unwrap_err();
            assert!(
                matches!(error, Error::Custom(message) if message.contains("uncertain") && message.contains("original idempotency key")),
                "{field}"
            );
        }
    }

    let mut ordinary = request.clone();
    ordinary.destination_primary_key_policy_id = None;
    let signed: types::RestoreJob = serde_json::from_value(job.clone()).unwrap();
    verify_restore_progress(&signed, &signed).unwrap();
    for field in [
        "native_manifest_sha256",
        "manifest_mldsa_key_sha256",
        "manifest_slhdsa_key_sha256",
        "manifest_repository_id",
        "manifest_policy_generation",
        "destination_primary_key_policy_id",
    ] {
        let mut changed = job.clone();
        changed[field] = match field {
            "manifest_policy_generation" => json!(1),
            "destination_primary_key_policy_id" => json!("e".repeat(32)),
            _ => json!("e".repeat(64)),
        };
        let observed = decode(&changed, &request, Some("original"));
        // An otherwise valid replay must retain the verifier set of the first admission.
        if field != "destination_primary_key_policy_id" {
            assert!(
                verify_restore_progress(&signed, &observed.unwrap()).is_err(),
                "{field}"
            );
        } else {
            assert!(observed.is_err());
        }
        changed.as_object_mut().unwrap().remove(field);
        assert!(
            verify_restore_progress(&signed, &serde_json::from_value(changed).unwrap()).is_err()
        );
    }
    let mut unsigned = job.clone();
    unsigned.as_object_mut().unwrap().retain(|key, _| {
        !key.starts_with("manifest_")
            && key != "native_manifest_sha256"
            && key != "destination_primary_key_policy_id"
    });
    decode(&unsigned, &ordinary, Some("original")).unwrap();
    let mut conflicting = job;
    conflicting["table_manifest_sha256"] = json!("a".repeat(64));
    assert!(decode(&conflicting, &request, Some("original")).is_err());
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[test]
fn portable_restore_requires_the_independent_table_manifest_at_admission() {
    use serde_json::{Value, json};
    let pin = "0123456789abcdef".repeat(4);
    let body = json!({
        "backup_id": "daily", "connection": "reader", "location": "gs://bucket/backups",
        "table_manifest_sha256": pin,
    });
    let request: types::RestoreRequest = serde_json::from_value(body.clone()).unwrap();
    validate_restore_policy(&request).unwrap();
    assert_eq!(serde_json::to_value(&request).unwrap(), body);
    for invalid in [
        "a".repeat(63),
        "a".repeat(65),
        pin.to_uppercase(),
        "g".repeat(64),
    ] {
        let mut bad = body.clone();
        bad["table_manifest_sha256"] = invalid.into();
        if let Ok(req) = serde_json::from_value(bad) {
            assert!(validate_restore_policy(&req).is_err());
        }
    }
    let mut both = body;
    both["destination_primary_key_policy_id"] = "a".repeat(32).into();
    assert!(validate_restore_policy(&serde_json::from_value(both).unwrap()).is_err());

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let reply = |status: u16, job: &Value| {
        http::Response::builder()
            .status(status)
            .body(reqwest::Body::from(job.to_string()))
            .unwrap()
            .into()
    };
    let decode = |job: &Value| {
        runtime.block_on(decode_table_restore(
            reply(202, job),
            &request,
            Some("original"),
        ))
    };
    let job = json!({
        "job_id": "123", "attempt_id": 1, "backup_id": "daily", "scope": "table",
        "table_name": "public.docs", "idempotency_key": "original", "phase": "running",
        "cancel_requested": false, "completed_table_count": 0, "durability_pending_table_count": 0,
        "published_table_count": 0, "created_at_ms": 1, "updated_at_ms": 2, "table_manifest_sha256": pin,
    });
    let admitted = decode(&job).unwrap();
    assert_eq!(admitted.table_manifest_sha256.as_deref(), Some(&pin));
    assert_eq!(serde_json::to_value(&*admitted).unwrap(), job);
    let mut completed = (*admitted).clone();
    completed.attempt_id += 1;
    completed.updated_at_ms += 1;
    completed.phase = types::RestoreJobPhase::Succeeded;
    verify_restore_progress(&admitted, &completed).unwrap();
    for (field, changed) in [
        ("job_id", json!("124")),
        ("created_at_ms", json!(3)),
        ("backup_id", json!("other")),
        ("table_name", json!("public.other")),
        ("idempotency_key", json!("other")),
        ("table_manifest_sha256", json!("e".repeat(64))),
        ("table_manifest_sha256", Value::Null),
    ] {
        let mut different = job.clone();
        different[field] = changed;
        let observed = serde_json::from_value(different).unwrap();
        assert!(
            verify_restore_progress(&admitted, &observed).is_err(),
            "{field}"
        );
        assert!(
            verify_restore_progress(&observed, &admitted).is_err(),
            "{field}"
        );
    }
    let mut unpinned = request.clone();
    unpinned.table_manifest_sha256 = None;
    assert!(
        runtime
            .block_on(decode_table_restore(reply(202, &job), &unpinned, None))
            .is_err()
    );
    runtime
        .block_on(decode_restore_receipt(
            reply(200, &job),
            RestoreReceipt::ById("123"),
        ))
        .unwrap();
    assert!(
        runtime
            .block_on(decode_restore_receipt(
                reply(200, &job),
                RestoreReceipt::ById("124")
            ))
            .is_err()
    );
    assert!(
        runtime
            .block_on(decode_restore_receipt(
                reply(202, &job),
                RestoreReceipt::Cluster("daily", None)
            ))
            .is_err()
    );
    let mut mixed = job.clone();
    mixed["scope"] = json!("cluster");
    assert!(
        runtime
            .block_on(decode_restore_receipt(
                reply(200, &mixed),
                RestoreReceipt::ById("123")
            ))
            .is_err()
    );
    assert!(
        runtime
            .block_on(decode_restore_list(reply(200, &json!({"jobs": [mixed]}))))
            .is_err()
    );
    let mut unnamed = job.clone();
    unnamed.as_object_mut().unwrap().remove("table_name");
    decode(&unnamed).unwrap();
    for (field, value) in [
        ("table_manifest_sha256", Value::Null),
        ("table_manifest_sha256", json!("b".repeat(64))),
        ("table_manifest_sha256", json!("invalid")),
        ("destination_primary_key_policy_id", json!("a".repeat(32))),
        ("native_manifest_sha256", json!(pin)),
        ("table_name", json!("")),
        ("backup_id", json!("other")),
        ("scope", json!("cluster")),
        ("idempotency_key", json!("other")),
    ] {
        let mut changed = job.clone();
        if value.is_null() {
            changed.as_object_mut().unwrap().remove(field);
        } else {
            changed[field] = value;
        }
        assert!(
            matches!(decode(&changed), Err(Error::Custom(message))
            if message.contains("uncertain") && message.contains("original idempotency key")),
            "{field}"
        );
    }
}

#[test]
fn restore_job_round_trips_optional_manifest_pins() {
    let mut job = serde_json::json!({
        "job_id":"123", "attempt_id":1, "backup_id":"daily", "scope":"table",
        "phase":"running", "cancel_requested":false, "completed_table_count":0,
        "durability_pending_table_count":0, "published_table_count":0,
        "created_at_ms":1, "updated_at_ms":2,
    });
    let plain: types::RestoreJob = serde_json::from_value(job.clone()).unwrap();
    assert!(plain.manifest_repository_id.is_none());
    assert!(plain.manifest_mldsa_key_sha256.is_none());
    assert!(plain.manifest_slhdsa_key_sha256.is_none());

    job["manifest_policy_generation"] = 2.into();
    job["manifest_repository_id"] = "a".repeat(64).into();
    job["manifest_mldsa_key_sha256"] = "b".repeat(64).into();
    job["manifest_slhdsa_key_sha256"] = "c".repeat(64).into();
    let signed: types::RestoreJob = serde_json::from_value(job.clone()).unwrap();
    let serialized = serde_json::to_value(signed).unwrap();
    for key in [
        "manifest_policy_generation",
        "manifest_repository_id",
        "manifest_mldsa_key_sha256",
        "manifest_slhdsa_key_sha256",
    ] {
        assert_eq!(serialized[key], job[key], "{key}");
    }
}

#[test]
fn mutation_success_decoding_preserves_status_and_etag() {
    fn response(status: u16, body: &str) -> reqwest::Response {
        http::Response::builder()
            .status(status)
            .header("etag", "\"schema-7\"")
            .body(reqwest::Body::from(body.to_owned()))
            .unwrap()
            .into()
    }
    tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
        let completed = decode_mutation_response::<types::Table>(
            response(200, r#"{"name":"items","indexes":{},"shards":{}}"#), None,
        ).await.unwrap();
        assert_eq!(completed.headers()["etag"], "\"schema-7\"");
        assert!(matches!(completed.into_inner(), MutationOutcome::Completed(table) if table.name == "items"));
        let created = decode_mutation_response::<types::TableStatus>(
            response(201, r#"{"name":"items","indexes":{},"shards":{},"storage_status":{}}"#), None,
        ).await.unwrap();
        assert_eq!(created.status(), reqwest::StatusCode::CREATED);
        assert_eq!(created.headers()["etag"], "\"schema-7\"");
        assert!(matches!(created.into_inner(), MutationOutcome::Completed(table) if table.name == "items"));
        for status in ["committed_visibility_pending", "committed_superseded", "committed_repair_required", "committed_repair_unavailable"] {
            let json = format!(r#"{{"status":"{status}"}}"#);
            let accepted = decode_mutation_response::<types::Table>(response(202, &json), None).await.unwrap();
            assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
            assert_eq!(accepted.headers()["etag"], "\"schema-7\"");
            assert!(matches!(accepted.into_inner(), MutationOutcome::Committed(_)));
            let scoped = decode_mutation_response::<types::TableStatus>(response(202, &json), None).await.unwrap();
            assert!(matches!(scoped.into_inner(), MutationOutcome::Committed(_)));
            let dropped = decode_mutation_response(response(202, &json), Some(())).await.unwrap();
            assert!(matches!(dropped.into_inner(), MutationOutcome::Committed(_)));
        }
        let dropped = decode_mutation_response(response(204, ""), Some(())).await.unwrap();
        assert_eq!(dropped.status(), reqwest::StatusCode::NO_CONTENT);
        assert!(matches!(dropped.into_inner(), MutationOutcome::Completed(())));
        let malformed = decode_mutation_response::<types::Table>(response(202, r#"{"name":"wrong body"}"#), None).await.unwrap_err();
        assert!(!malformed.is_retryable());
    });
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexConfigError(pub String);

impl std::fmt::Display for IndexConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for IndexConfigError {}

fn validate_artifact_names<'a>(
    artifacts: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<&'a str>, IndexConfigError> {
    let artifacts: Vec<_> = artifacts.into_iter().collect();
    if artifacts.is_empty() {
        return Err(IndexConfigError(
            "at least one artifact source is required".into(),
        ));
    }
    if artifacts.len() > MAX_ARTIFACT_SOURCES {
        return Err(IndexConfigError(format!(
            "at most {MAX_ARTIFACT_SOURCES} artifact sources are allowed"
        )));
    }
    let mut seen = std::collections::HashSet::with_capacity(artifacts.len());
    for (index, artifact) in artifacts.iter().enumerate() {
        if artifact.is_empty() {
            return Err(IndexConfigError(format!("artifacts[{index}] is required")));
        }
        if !seen.insert(*artifact) {
            return Err(IndexConfigError(format!(
                "duplicate artifact source {artifact:?}"
            )));
        }
    }
    Ok(artifacts)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactIndexSourceSpec {
    pub artifact: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FullTextArtifactSourceSpec {
    pub artifact: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
}

pub fn artifact_index_sources<'a>(
    artifacts: impl IntoIterator<Item = &'a str>,
) -> Result<Vec<ArtifactIndexSourceSpec>, IndexConfigError> {
    Ok(validate_artifact_names(artifacts)?
        .into_iter()
        .map(|artifact| ArtifactIndexSourceSpec {
            artifact: artifact.to_owned(),
        })
        .collect())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactFullTextIndexConfigSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: ArtifactFullTextIndexKind,
    pub sources: Vec<FullTextArtifactSourceSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub mem_only: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactFullTextIndexKind {
    FullText,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArtifactFullTextIndexOptions {
    pub field: Option<String>,
    pub mem_only: bool,
}

pub fn artifact_full_text_index_config<'a>(
    name: &str,
    artifacts: impl IntoIterator<Item = &'a str>,
) -> Result<ArtifactFullTextIndexConfigSpec, IndexConfigError> {
    artifact_full_text_index_config_with_options(
        name,
        artifacts,
        ArtifactFullTextIndexOptions::default(),
    )
}

pub fn artifact_full_text_index_config_with_options<'a>(
    name: &str,
    artifacts: impl IntoIterator<Item = &'a str>,
    options: ArtifactFullTextIndexOptions,
) -> Result<ArtifactFullTextIndexConfigSpec, IndexConfigError> {
    if name.is_empty() {
        return Err(IndexConfigError("index name is required".into()));
    }
    let field_was_set = options.field.is_some();
    let field = options
        .field
        .map(|field| field.trim().to_owned())
        .filter(|field| !field.is_empty());
    if field_was_set && field.is_none() {
        return Err(IndexConfigError("field must not be empty".into()));
    }
    let sources = artifact_index_sources(artifacts)?
        .into_iter()
        .map(|source| FullTextArtifactSourceSpec {
            artifact: source.artifact,
            field: None,
        })
        .collect();
    Ok(ArtifactFullTextIndexConfigSpec {
        name: name.to_owned(),
        kind: ArtifactFullTextIndexKind::FullText,
        sources,
        field,
        mem_only: options.mem_only,
    })
}

/// Builds a full-text union whose artifact streams use different record
/// shapes. A source-local field overrides the optional shared field.
pub fn artifact_full_text_index_config_for_sources(
    name: &str,
    mut sources: Vec<FullTextArtifactSourceSpec>,
    options: ArtifactFullTextIndexOptions,
) -> Result<ArtifactFullTextIndexConfigSpec, IndexConfigError> {
    if name.is_empty() {
        return Err(IndexConfigError("index name is required".into()));
    }
    validate_artifact_names(sources.iter().map(|source| source.artifact.as_str()))?;
    for (index, source) in sources.iter_mut().enumerate() {
        if let Some(field) = source.field.take() {
            let field = field.trim().to_owned();
            if field.is_empty() {
                return Err(IndexConfigError(format!(
                    "sources[{index}].field must not be empty"
                )));
            }
            source.field = Some(field);
        }
    }
    let field_was_set = options.field.is_some();
    let field = options
        .field
        .map(|field| field.trim().to_owned())
        .filter(|field| !field.is_empty());
    if field_was_set && field.is_none() {
        return Err(IndexConfigError("field must not be empty".into()));
    }
    Ok(ArtifactFullTextIndexConfigSpec {
        name: name.to_owned(),
        kind: ArtifactFullTextIndexKind::FullText,
        sources,
        field,
        mem_only: options.mem_only,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GraphIndexSourceSpec {
    pub artifact: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<GraphArtifactFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mention_edge_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodes: Option<GraphNodeMappingSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edge: Option<GraphEdgeMappingSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<GraphContextMappingSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GraphNodeMappingSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<GraphNodeModel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<GraphTemplateOrNumber>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GraphNodeModel {
    Document,
    External,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GraphEdgeMappingSpec {
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub edge_type: Option<GraphTemplateOrNumber>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weight: Option<GraphTemplateOrNumber>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum GraphTemplateOrNumber {
    Template(String),
    Number(f64),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GraphContextMappingSpec {
    pub doc_fields: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GraphArtifactFormat {
    ExtractionRelation,
    ExtractionGraph,
}

pub fn graph_index_sources(
    sources: Vec<GraphIndexSourceSpec>,
) -> Result<Vec<GraphIndexSourceSpec>, IndexConfigError> {
    validate_artifact_names(sources.iter().map(|source| source.artifact.as_str()))?;
    for (source_index, source) in sources.iter().enumerate() {
        if let Some(path) = source.path.as_deref()
            && !valid_graph_artifact_path(path)
        {
            return Err(IndexConfigError(format!(
                "sources[{source_index}].path must be $, a dot-separated field path, or end in [*]"
            )));
        }
        if let Some(nodes) = source.nodes.as_ref() {
            if let Some(GraphTemplateOrNumber::Number(value)) = nodes.target.as_ref()
                && !value.is_finite()
            {
                return Err(IndexConfigError(format!(
                    "sources[{source_index}].nodes.target must be finite"
                )));
            }
        }
        if let Some(edge) = source.edge.as_ref() {
            for (field_name, value) in [
                ("type", edge.edge_type.as_ref()),
                ("weight", edge.weight.as_ref()),
            ] {
                if let Some(GraphTemplateOrNumber::Number(value)) = value
                    && !value.is_finite()
                {
                    return Err(IndexConfigError(format!(
                        "sources[{source_index}].edge.{field_name} must be finite"
                    )));
                }
            }
        }
        let Some(context) = source.context.as_ref() else {
            continue;
        };
        let mut seen = std::collections::HashSet::with_capacity(context.doc_fields.len());
        for (field_index, field) in context.doc_fields.iter().enumerate() {
            if field.is_empty() {
                return Err(IndexConfigError(format!(
                    "sources[{source_index}].context.doc_fields[{field_index}] is required"
                )));
            }
            if !seen.insert(field) {
                return Err(IndexConfigError(format!(
                    "sources[{source_index}].context.doc_fields contains duplicate {field:?}"
                )));
            }
        }
    }
    Ok(sources)
}

fn valid_graph_artifact_path(path: &str) -> bool {
    if path.is_empty() || path == "$" {
        return true;
    }
    let Some(mut trimmed) = path.strip_prefix("$.") else {
        return false;
    };
    if let Some(without_wildcard) = trimmed.strip_suffix("[*]") {
        trimmed = without_wildcard;
    }
    !trimmed.is_empty()
        && trimmed.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == b'_')
        })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactEmbeddingSourceSpec {
    pub artifact: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_artifact: Option<String>,
    #[serde(default = "default_embedding_source_field")]
    pub field: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
}

fn default_embedding_source_field() -> String {
    "text".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactEmbeddingIndexOptions {
    pub sources: Vec<ArtifactEmbeddingSourceSpec>,
    pub embedder: types::IndexEmbedderConfig,
    pub dimension: Option<u32>,
    #[serde(default)]
    pub sparse: bool,
    pub distance_metric: Option<ArtifactEmbeddingDistanceMetric>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactEmbeddingDistanceMetric {
    L2Squared,
    InnerProduct,
    Cosine,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactEmbeddingEnrichmentSpec {
    pub name: String,
    pub kind: ArtifactEmbeddingEnrichmentKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    #[serde(
        rename = "source_artifact_name",
        skip_serializing_if = "Option::is_none"
    )]
    pub source_artifact: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_dims: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector_space: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactEmbeddingEnrichmentKind {
    Embedding,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactEmbeddingIndexConfigSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: ArtifactEmbeddingIndexKind,
    pub sources: Vec<ArtifactIndexSourceSpec>,
    pub enrichments: Vec<ArtifactEmbeddingEnrichmentSpec>,
    pub embedder: types::IndexEmbedderConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dimension: Option<u32>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub sparse: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distance_metric: Option<ArtifactEmbeddingDistanceMetric>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactEmbeddingIndexKind {
    Embeddings,
}

fn is_false(value: &bool) -> bool {
    !*value
}

pub fn artifact_embedding_index_config(
    name: &str,
    options: ArtifactEmbeddingIndexOptions,
) -> Result<ArtifactEmbeddingIndexConfigSpec, IndexConfigError> {
    if name.is_empty() {
        return Err(IndexConfigError("index name is required".into()));
    }
    validate_artifact_names(
        options
            .sources
            .iter()
            .map(|source| source.artifact.as_str()),
    )?;
    if options.sparse && options.dimension.is_some() {
        return Err(IndexConfigError(
            "dimension must be omitted for sparse embedding indexes".into(),
        ));
    }
    if options.sparse && options.distance_metric.is_some() {
        return Err(IndexConfigError(
            "distance_metric must be omitted for sparse embedding indexes".into(),
        ));
    }
    if options.dimension == Some(0) {
        return Err(IndexConfigError(
            "dimension must be positive when provided".into(),
        ));
    }
    let mut enrichments = Vec::with_capacity(options.sources.len());
    for (index, source) in options.sources.iter().enumerate() {
        let has_template = !source.template.as_deref().unwrap_or_default().is_empty();
        if source.source_artifact.as_deref() == Some("") {
            return Err(IndexConfigError(format!(
                "sources[{index}].source_artifact cannot be empty"
            )));
        }
        enrichments.push(ArtifactEmbeddingEnrichmentSpec {
            name: source.artifact.clone(),
            kind: ArtifactEmbeddingEnrichmentKind::Embedding,
            field: if has_template {
                None
            } else if source.field.is_empty() {
                Some(default_embedding_source_field())
            } else {
                Some(source.field.clone())
            },
            template: source.template.clone(),
            source_artifact: source.source_artifact.clone(),
            expected_dims: options.dimension,
            vector_space: None,
        });
    }

    Ok(ArtifactEmbeddingIndexConfigSpec {
        name: name.to_owned(),
        kind: ArtifactEmbeddingIndexKind::Embeddings,
        sources: artifact_index_sources(
            options
                .sources
                .iter()
                .map(|source| source.artifact.as_str()),
        )?,
        enrichments,
        embedder: options.embedder,
        dimension: options.dimension,
        sparse: options.sparse,
        distance_metric: options.distance_metric,
    })
}

mod graph_identifier_policy_generated;
pub use graph_identifier_policy_generated::{
    GRAPH_IDENTIFIER_POLICY_VERSION, GRAPH_IDENTIFIER_UNICODE_VERSION,
    MAX_GRAPH_IDENTIFIER_CODE_POINTS, MAX_GRAPH_IDENTIFIER_UTF8_BYTES, is_valid_graph_identifier,
};

pub fn normalize_base_url(base_url: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    ["/db/v1", "/auth/v1", "/ai/v1", "/api/v1"]
        .into_iter()
        .find_map(|suffix| trimmed.strip_suffix(suffix))
        .unwrap_or(trimmed)
        .to_string()
}

pub fn new_client(base_url: &str, http_client: reqwest::Client) -> Client {
    Client::new_with_client(&normalize_base_url(base_url), http_client)
}

fn owned_http_client_builder() -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    #[cfg(not(target_arch = "wasm32"))]
    let builder = builder
        .pool_max_idle_per_host(RequestAdmissionConfig::default().max_active)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never());
    builder
}

pub fn new_client_with_token(
    base_url: &str,
    token: &str,
) -> Result<Client, Box<dyn std::error::Error + Send + Sync>> {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}"))?,
    );
    let http_client = owned_http_client_builder()
        .default_headers(headers)
        .build()?;
    Ok(new_client(base_url, http_client))
}

fn relationship_field_active(
    object: &serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> bool {
    object
        .get(field)
        .is_some_and(|value| !value.is_null() && value.as_bool() != Some(false))
}

/// Validate the cross-field request relationships published through Antfly's
/// OpenAPI vendor extensions before sending a create-index request.
pub fn validate_create_index_request_relationships(
    request: &types::CreateIndexRequest,
) -> Result<(), IndexConfigError> {
    let value = serde_json::to_value(request)
        .map_err(|error| IndexConfigError(format!("serialize create index request: {error}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| IndexConfigError("index config must be an object".into()))?;
    let has_sources = relationship_field_active(object, "sources");
    match object.get("type").and_then(serde_json::Value::as_str) {
        Some("full_text") if has_sources && relationship_field_active(object, "artifact_name") => {
            return Err(IndexConfigError(
                "index sources cannot be combined with artifact_name".into(),
            ));
        }
        Some("graph") if has_sources && relationship_field_active(object, "source") => {
            return Err(IndexConfigError(
                "index sources cannot be combined with source".into(),
            ));
        }
        Some("embeddings") => {
            if has_sources {
                for field in ["external", "field", "template", "chunker"] {
                    if relationship_field_active(object, field) {
                        return Err(IndexConfigError(format!(
                            "index sources cannot be combined with {field}"
                        )));
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// Validate every inline index before sending a create-table request.
pub fn validate_create_table_request_relationships(
    request: &types::CreateTableRequest,
) -> Result<(), IndexConfigError> {
    let mut indexes = request.indexes.iter().collect::<Vec<_>>();
    indexes.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    for (name, config) in indexes {
        validate_create_index_request_relationships(config)
            .map_err(|error| IndexConfigError(format!("invalid index {name:?}: {error}")))?;
    }
    Ok(())
}

include!(concat!(env!("OUT_DIR"), "/client.rs"));

/// Build an Antfly inference embedder without exposing generated union variant names.
pub fn antfly_embedder(model: impl Into<String>) -> types::IndexEmbedderConfig {
    types::IndexEmbedderConfig::AntflyEmbedderConfig(types::AntflyEmbedderConfig {
        api_url: None,
        model: model.into(),
        model_identity: None,
        provider: types::AntflyEmbedderConfigProvider::Antfly,
        retrieval: None,
    })
}

impl Default for types::CreateFullTextIndexRequest {
    fn default() -> Self {
        Self {
            analysis_config: None,
            artifact_name: None,
            description: None,
            enrichments: Vec::new(),
            field: None,
            mem_only: None,
            sources: None,
            store_source: false,
            type_: types::CreateFullTextIndexRequestType::FullText,
            version: 0,
        }
    }
}

impl Default for types::CreateEmbeddingsIndexRequest {
    fn default() -> Self {
        Self {
            algorithm: None,
            chunk_size: 1024,
            chunker: None,
            coverage_policy: None,
            description: None,
            dimension: None,
            distance_metric: None,
            embedder: None,
            enrichments: Vec::new(),
            execution: None,
            external: false,
            external_vector_space: None,
            field: None,
            lake_bulk_build: None,
            lake_bulk_build_max_input_bytes: None,
            leann: None,
            mem_only: None,
            min_weight: None,
            publication_policy: Some(types::IndexPublicationPolicy::Progressive),
            quantization_bits: None,
            quantization_refine: None,
            sources: None,
            sparse: false,
            template: None,
            top_k: std::num::NonZeroU64::new(10).expect("10 is non-zero"),
            type_: types::CreateEmbeddingsIndexRequestType::Embeddings,
            version: 0,
        }
    }
}

impl Default for types::CreateGraphIndexRequest {
    fn default() -> Self {
        Self {
            algebraic_planning: None,
            artifact: None,
            description: None,
            edge_types: Vec::new(),
            enrichments: Vec::new(),
            max_edges_per_document: None,
            metrics: Default::default(),
            resolvers: Vec::new(),
            source: None,
            sources: None,
            summarizer: None,
            template: None,
            ttl: None,
            type_: types::CreateGraphIndexRequestType::Graph,
            version: 0,
        }
    }
}

impl Default for types::CreateAlgebraicIndexRequest {
    fn default() -> Self {
        Self {
            aggregates: Vec::new(),
            derive_from_schema: None,
            description: None,
            enrichments: Vec::new(),
            type_: types::CreateAlgebraicIndexRequestType::Algebraic,
            version: 0,
        }
    }
}

/// Actionable storage admission detail extracted from a create-index error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageResourceExhaustedError {
    pub message: String,
    pub retry_after_ms: u64,
}

impl types::CreateIndexError {
    /// Returns typed retry metadata when this is the documented HTTP 429
    /// storage-admission response.
    pub fn storage_resource_exhausted(&self) -> Option<StorageResourceExhaustedError> {
        if self.code.as_deref() != Some("storage_resource_exhausted")
            || self.retryable != Some(true)
        {
            return None;
        }
        Some(StorageResourceExhaustedError {
            message: self.message.clone().unwrap_or_else(|| self.error.clone()),
            retry_after_ms: self.retry_after_ms?.get(),
        })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn relational_json_null_expression_round_trip() {
        for with_value in [false, true] {
            let mut source = serde_json::json!({
                "op": "literal", "type": "json", "json_null": true
            });
            if with_value {
                source["value"] = serde_json::Value::Null;
            }
            let expression: super::types::RelationalScalarExpression =
                serde_json::from_value(source).unwrap();
            let restored = serde_json::to_value(expression).unwrap();
            assert_eq!(restored["type"], "json");
            assert_eq!(restored["json_null"], true);
            assert!(restored.get("value").is_none_or(serde_json::Value::is_null));
        }
    }

    #[test]
    fn relational_array_literal_round_trip() {
        for identity in [
            "text", "int16", "int32", "int64", "float32", "float64", "boolean", "uuid", "jsonb",
            "numeric",
        ] {
            let source = serde_json::json!({
                "op": "literal", "type": "sql_array", "sql_type": identity,
                "value": {"dimensions": [{"length": 2, "lower_bound": -4}],
                    "values": ["9007199254740993", null], "sql_nulls": [false, true]}
            });
            let expression: super::types::RelationalScalarExpression =
                serde_json::from_value(source.clone()).unwrap();
            let restored = serde_json::to_value(expression).unwrap();
            assert_eq!(restored["type"], "sql_array");
            assert_eq!(restored["sql_type"], identity);
            assert_eq!(restored["value"], source["value"]);
        }
    }

    #[test]
    fn relational_numeric_cast_modifier_round_trip() {
        let source = serde_json::json!({
            "op": "cast", "type": "numeric", "sql_type": "numeric",
            "numeric_modifier": {"precision": 2, "scale": -3},
            "args": [{"op": "literal", "type": "numeric", "value": "99499"}]
        });
        let expression: super::types::RelationalScalarExpression =
            serde_json::from_value(source.clone()).unwrap();
        let restored = serde_json::to_value(expression).unwrap();
        assert_eq!(restored["numeric_modifier"], source["numeric_modifier"]);
        assert_eq!(restored["args"][0]["value"], "99499");
        assert_eq!(restored["args"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn algebraic_index_aggregate_recipes_round_trip() {
        let default = super::types::CreateAlgebraicIndexRequest::default();
        assert!(default.aggregates.is_empty());

        let recipe = serde_json::json!({
            "name": "count_by_category",
            "op": "count",
            "group_by": ["category"]
        });
        let request: super::types::CreateAlgebraicIndexRequest = serde_json::from_value(
            serde_json::json!({"type": "algebraic", "aggregates": [recipe.clone()]}),
        )
        .unwrap();
        let encoded = serde_json::to_value(request).unwrap();
        assert_eq!(encoded["aggregates"][0], recipe);
    }

    #[test]
    fn graph_index_default_and_metric_configuration_round_trip() {
        let default = super::types::CreateGraphIndexRequest::default();
        let mut json = serde_json::to_value(default).unwrap();
        assert!(
            json.get("metrics").is_none_or(|value| value.is_null()
                || value.as_object().is_some_and(|object| object.is_empty()))
        );
        json["metrics"] = serde_json::json!({"rank": {"kind": "pagerank"}});
        let configured: super::types::CreateGraphIndexRequest =
            serde_json::from_value(json).unwrap();
        assert_eq!(
            serde_json::to_value(configured).unwrap()["metrics"]["rank"]["kind"],
            "pagerank"
        );
    }
    use super::{
        ArtifactEmbeddingIndexOptions, ArtifactEmbeddingSourceSpec, ArtifactFullTextIndexOptions,
        FullTextArtifactSourceSpec, GraphArtifactFormat, GraphContextMappingSpec,
        GraphEdgeMappingSpec, GraphIndexSourceSpec, GraphNodeMappingSpec, GraphNodeModel,
        GraphTemplateOrNumber, antfly_embedder, artifact_embedding_index_config,
        artifact_full_text_index_config, artifact_full_text_index_config_for_sources,
        artifact_full_text_index_config_with_options, graph_index_sources, normalize_base_url,
        types, validate_create_table_request_relationships,
    };

    #[test]
    fn builds_document_and_chunk_embedding_sources() {
        let config = artifact_embedding_index_config(
            "document_vectors",
            ArtifactEmbeddingIndexOptions {
                sources: vec![
                    ArtifactEmbeddingSourceSpec {
                        artifact: "document_dense_v1".into(),
                        source_artifact: None,
                        field: "semantic_content".into(),
                        template: None,
                    },
                    ArtifactEmbeddingSourceSpec {
                        artifact: "document_chunk_dense_v1".into(),
                        source_artifact: Some("document_chunks_v1".into()),
                        field: "text".into(),
                        template: None,
                    },
                ],
                embedder: antfly_embedder("antflydb/clipclap"),
                dimension: Some(384),
                sparse: false,
                distance_metric: None,
            },
        )
        .expect("valid multi-source index");
        let value = serde_json::to_value(config).expect("serialize multi-source index");
        assert_eq!(value["sources"].as_array().map(Vec::len), Some(2));
        assert_eq!(value["enrichments"].as_array().map(Vec::len), Some(2));
        assert!(value.get("embedding_name").is_none());
    }

    #[test]
    fn template_only_embedding_source_omits_noop_field() {
        let config = artifact_embedding_index_config(
            "templated_vectors",
            ArtifactEmbeddingIndexOptions {
                sources: vec![ArtifactEmbeddingSourceSpec {
                    artifact: "templated_v1".into(),
                    source_artifact: None,
                    field: "text".into(),
                    template: Some("{{ title }}: {{ body }}".into()),
                }],
                embedder: antfly_embedder("antflydb/clipclap"),
                dimension: None,
                sparse: false,
                distance_metric: None,
            },
        )
        .expect("valid template-only index");
        let value = serde_json::to_value(config).expect("serialize template-only index");
        assert_eq!(
            value["enrichments"][0]["template"],
            "{{ title }}: {{ body }}"
        );
        assert!(value["enrichments"][0].get("field").is_none());
    }

    #[test]
    fn builds_multi_source_full_text_index() {
        let config = artifact_full_text_index_config(
            "document_text",
            ["document_text_v1", "document_chunks_v1"],
        )
        .expect("valid multi-source full-text index");
        assert_eq!(config.sources.len(), 2);
        assert_eq!(config.sources[1].artifact, "document_chunks_v1");

        let configured = artifact_full_text_index_config_with_options(
            "document_text",
            ["document_text_v1", "document_chunks_v1"],
            ArtifactFullTextIndexOptions {
                field: Some(" text ".into()),
                mem_only: true,
            },
        )
        .expect("valid full-text options");
        assert_eq!(configured.field.as_deref(), Some("text"));
        assert!(configured.mem_only);

        let per_source = artifact_full_text_index_config_for_sources(
            "document_text",
            vec![
                FullTextArtifactSourceSpec {
                    artifact: "document_text_v1".into(),
                    field: Some(" summary ".into()),
                },
                FullTextArtifactSourceSpec {
                    artifact: "document_chunks_v1".into(),
                    field: Some("text".into()),
                },
            ],
            ArtifactFullTextIndexOptions::default(),
        )
        .expect("valid per-source projections");
        assert_eq!(per_source.sources[0].field.as_deref(), Some("summary"));
    }

    #[test]
    fn validates_graph_sources_and_preserves_per_source_mapping() {
        let sources = graph_index_sources(vec![GraphIndexSourceSpec {
            artifact: "relations_v1".into(),
            path: Some("$.relations[*]".into()),
            format: Some(GraphArtifactFormat::ExtractionRelation),
            mention_edge_type: None,
            nodes: Some(GraphNodeMappingSpec {
                model: Some(GraphNodeModel::Document),
                target: Some(GraphTemplateOrNumber::Number(42.0)),
            }),
            edge: Some(GraphEdgeMappingSpec {
                edge_type: Some(GraphTemplateOrNumber::Template("{{ _item.type }}".into())),
                weight: Some(GraphTemplateOrNumber::Number(0.8)),
                metadata: None,
            }),
            context: Some(GraphContextMappingSpec {
                doc_fields: vec!["title".into(), "url".into()],
            }),
        }])
        .expect("valid graph source");
        assert_eq!(sources[0].path.as_deref(), Some("$.relations[*]"));
        assert_eq!(
            sources[0]
                .nodes
                .as_ref()
                .and_then(|nodes| nodes.target.as_ref()),
            Some(&GraphTemplateOrNumber::Number(42.0))
        );

        let duplicate = GraphIndexSourceSpec {
            artifact: "same".into(),
            path: None,
            format: None,
            mention_edge_type: None,
            nodes: None,
            edge: None,
            context: None,
        };
        assert!(graph_index_sources(vec![duplicate.clone(), duplicate.clone()]).is_err());
        assert!(
            graph_index_sources(vec![GraphIndexSourceSpec {
                artifact: "relations".into(),
                path: Some("$.relations[0]".into()),
                format: None,
                mention_edge_type: None,
                nodes: None,
                edge: None,
                context: None,
            }])
            .is_err()
        );
        assert!(
            serde_json::from_str::<GraphNodeMappingSpec>(r#"{"source":"{{ _doc.key }}"}"#).is_err()
        );
    }

    #[test]
    fn normalizes_local_and_cloud_urls() {
        assert_eq!(
            normalize_base_url("http://localhost:8080"),
            "http://localhost:8080"
        );
        assert_eq!(
            normalize_base_url("http://localhost:8080/"),
            "http://localhost:8080"
        );
        assert_eq!(
            normalize_base_url("http://localhost:8080/api/v1"),
            "http://localhost:8080"
        );
        assert_eq!(
            normalize_base_url("http://localhost:8080/db/v1/"),
            "http://localhost:8080"
        );
        assert_eq!(
            normalize_base_url("https://platform.antfly.io/cloud/v1/instance"),
            "https://platform.antfly.io/cloud/v1/instance"
        );
        assert_eq!(
            normalize_base_url("https://platform.antfly.io/cloud/v1/instance/api/v1"),
            "https://platform.antfly.io/cloud/v1/instance"
        );
        assert_eq!(
            normalize_base_url("https://platform.antfly.io/cloud/v1/instance/db/v1"),
            "https://platform.antfly.io/cloud/v1/instance"
        );
        assert_eq!(
            normalize_base_url("https://platform.antfly.io/cloud/v1/instance/auth/v1"),
            "https://platform.antfly.io/cloud/v1/instance"
        );
        assert_eq!(
            normalize_base_url("https://platform.antfly.io/cloud/v1/instance/ai/v1"),
            "https://platform.antfly.io/cloud/v1/instance"
        );
    }

    #[test]
    fn create_index_request_uses_path_owned_identity() {
        let request = types::CreateEmbeddingsIndexRequest {
            dimension: std::num::NonZeroU64::new(512),
            coverage_policy: Some(types::DerivedCoveragePolicy::Partial),
            ..Default::default()
        };
        let request: types::CreateIndexRequest = request.into();
        let value = serde_json::to_value(request).expect("serialize create index request");
        assert_eq!(value["type"], "embeddings");
        assert_eq!(value["dimension"], 512);
        assert_eq!(value["coverage_policy"], "partial");
        assert!(value.get("name").is_none());
    }

    #[test]
    fn create_table_relationship_validator_scopes_inline_index_errors() {
        let request: types::CreateTableRequest = serde_json::from_value(serde_json::json!({
            "indexes": {
                "semantic": {
                    "type": "embeddings",
                    "sources": [{"artifact": "dense"}], "field": "text"
                }
            }
        }))
        .expect("deserialize invalid table fixture");

        let error = validate_create_table_request_relationships(&request)
            .expect_err("inline index must be validated before transport");
        assert!(error.to_string().contains("semantic"));
        assert!(error.to_string().contains("field"));
    }

    #[test]
    fn antfly_embedder_helper_emits_typed_provider_config() {
        let value = serde_json::to_value(antfly_embedder("antflydb/clipclap"))
            .expect("serialize Antfly embedder");
        assert_eq!(value["provider"], "antfly");
        assert_eq!(value["model"], "antflydb/clipclap");
    }

    #[test]
    fn created_index_response_is_discriminated() {
        let created: types::CreatedIndex = serde_json::from_value(serde_json::json!({
            "name": "thumbnail",
            "type": "embeddings",
            "dimension": 512,
            "distance_metric": "cosine",
            "sources": [{"artifact": "thumbnail_dense_v1"}],
            "embedding_name": "thumbnail_dense_v1",
            "source_artifact_name": "thumbnail_chunks_v1",
            "chunker": {
                "provider": "antfly",
                "model": "fixed",
                "store_chunks": false
            }
        }))
        .expect("deserialize created embeddings index");
        match created {
            types::CreatedIndex::EmbeddingsIndex(index) => {
                assert_eq!(index.name, "thumbnail");
                assert_eq!(index.dimension.map(std::num::NonZeroU64::get), Some(512));
                assert_eq!(index.embedding_name.as_deref(), Some("thumbnail_dense_v1"));
                assert_eq!(
                    index.source_artifact_name.as_deref(),
                    Some("thumbnail_chunks_v1"),
                );
                assert_eq!(index.sources.as_ref().map(Vec::len), Some(1));
                assert_eq!(
                    index.chunker.and_then(|chunker| chunker.model),
                    Some("fixed".to_string()),
                );
            }
            other => panic!("unexpected created index variant: {other:?}"),
        }
    }

    #[test]
    fn create_index_error_preserves_storage_retry_contract() {
        let error: types::CreateIndexError = serde_json::from_value(serde_json::json!({
            "code": "storage_resource_exhausted",
            "error": "storage_resource_exhausted",
            "message": "storage capacity is temporarily exhausted",
            "retryable": true,
            "retry_after_ms": 1250
        }))
        .expect("valid create index error");
        let exhausted = error
            .storage_resource_exhausted()
            .expect("typed storage error");
        assert_eq!(exhausted.retry_after_ms, 1250);
        assert_eq!(
            exhausted.message,
            "storage capacity is temporarily exhausted"
        );
    }
}

/// Optional client for the separately deployed source management service.
#[cfg(feature = "sources")]
pub mod sources;

pub mod time_series;

/// Simple-path helpers for the native agent memory API.
pub mod memory;
pub use memory::{MemorySpace, new_idempotency_key};
