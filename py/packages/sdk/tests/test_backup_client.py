import json
from contextlib import contextmanager
from typing import TypedDict

import httpx
import pytest

from antfly import (
    AntflyClient,
    AntflyHTTPError,
    AntflyResponseError,
    BackupError,
    BackupRequest,
    BackupRequestFormat,
    ClusterBackupRequest,
    ClusterBackupRequestFormat,
    ClusterBackupResponseStatus,
    ClusterRestoreRequest,
    ClusterRestoreRequestRestoreMode,
    RestoreRequest,
)


class Archive(TypedDict):
    backup_id: str
    location: str
    connection: str


ARCHIVE: Archive = {"backup_id": "nightly", "location": "gs://bucket/nightly", "connection": "archive"}
AMBIGUOUS = {
    "code": "backup_outcome_ambiguous",
    "error": "backup outcome is ambiguous",
    "retryable": False,
    "backup_id": "nightly",
    "artifact_backup_id": "generation-7",
}


@contextmanager
def responding(status, body):
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(status, json=body)

    with AntflyClient(base_url="https://antfly.invalid") as client:
        with httpx.Client(base_url=client.base_url, transport=httpx.MockTransport(respond)) as transport:
            client._client.set_httpx_client(transport)
            yield client, calls


@pytest.mark.parametrize("format_name", ["native", "portable"])
def test_backup_formats_and_ambiguous_cluster(format_name):
    with responding(201, {"backup": "successful"}) as (client, calls):
        result = client.backup_table("docs", BackupRequest(**ARCHIVE, format_=BackupRequestFormat(format_name)))
        assert result.backup == "successful"
        assert len(calls) == 1
        assert calls[0].url.path == "/db/v1/tables/docs/backup"
        assert json.loads(calls[0].content) == {**ARCHIVE, "format": format_name}

    outcome = {
        "backup_id": "nightly",
        "status": "ambiguous",
        "tables": [{"name": "docs", "status": "ambiguous", **AMBIGUOUS}],
    }
    with responding(200, outcome) as (client, calls):
        cluster = client.backup_cluster(
            ClusterBackupRequest(**ARCHIVE, format_=ClusterBackupRequestFormat(format_name), table_names=["docs"])
        )
        assert cluster.status is ClusterBackupResponseStatus.AMBIGUOUS
        assert cluster.tables[0].artifact_backup_id == "generation-7"
        assert cluster.tables[0].retryable is False
        assert len(calls) == 1
        assert calls[0].url.path == "/db/v1/backup"
        assert json.loads(calls[0].content) == {**ARCHIVE, "format": format_name, "table_names": ["docs"]}


def test_table_ambiguity_and_decoder_admission_are_not_replayed():
    with responding(409, {**AMBIGUOUS, "message": "inspect retained attempt"}) as (client, calls):
        with pytest.raises(BackupError) as exc:
            client.backup_table("docs", BackupRequest(**ARCHIVE))
        assert exc.value.code == "backup_outcome_ambiguous"
        assert exc.value.backup_id == "nightly"
        assert exc.value.artifact_backup_id == "generation-7"
        assert not exc.value.retryable
        assert len(calls) == 1

    with responding(503, {"code": "backup_decoder_unavailable", "message": "check voter health"}) as (client, calls):
        with pytest.raises(BackupError) as exc:
            client.backup_cluster(ClusterBackupRequest(**ARCHIVE))
        assert exc.value.code == "backup_decoder_unavailable"
        assert not exc.value.retryable
        assert len(calls) == 1


@pytest.mark.parametrize("scope", ["table", "cluster"])
def test_restore_uses_idempotency_key_and_observes_job(scope):
    job = {
        "job_id": "29",
        "backup_id": "nightly",
        "attempt_id": 1,
        "scope": scope,
        "phase": "running",
        "cancel_requested": False,
        "durability_pending_table_count": 0,
        "published_table_count": 0,
        "completed_table_count": 0,
        "created_at_ms": 1,
        "updated_at_ms": 2,
    }
    if scope == "table":
        job.update(destination_primary_key_policy_id="b" * 32, native_manifest_sha256="a" * 64)
        with responding(202, job) as (client, calls):
            with pytest.raises(AntflyResponseError, match="policy mismatch"):
                client.restore_table("docs", RestoreRequest(**ARCHIVE, destination_primary_key_policy_id="c" * 32))
            assert len(calls) == 1
    with responding(202, job) as (client, calls):
        if scope == "table":
            result = client.restore_table(
                "docs", RestoreRequest(**ARCHIVE, destination_primary_key_policy_id="b" * 32), idempotency_key="recover"
            )
            assert calls[0].url.path == "/db/v1/tables/docs/restore"
            assert json.loads(calls[0].content) == {**ARCHIVE, "destination_primary_key_policy_id": "b" * 32}
        else:
            result = client.restore_cluster(
                ClusterRestoreRequest(
                    **ARCHIVE, table_names=["docs"], restore_mode=ClusterRestoreRequestRestoreMode.FAIL_IF_EXISTS
                ),
                idempotency_key="recover",
            )
            assert calls[0].url.path == "/db/v1/restore"
            assert json.loads(calls[0].content) == {
                **ARCHIVE,
                "table_names": ["docs"],
                "restore_mode": "fail_if_exists",
            }
        assert len(calls) == 1
        assert calls[0].method == "POST"
        assert calls[0].headers["Idempotency-Key"] == "recover"
        assert result.to_dict() == job

    with responding(200, job) as (client, calls):
        assert client.get_restore_job(result.job_id).to_dict() == job
        assert [(r.method, r.url.path) for r in calls] == [("GET", "/db/v1/restore/jobs/29")]

    with responding(200, job) as (client, calls):
        with pytest.raises(AntflyResponseError, match="restore job ID mismatch"):
            client.get_restore_job("30")
        assert len(calls) == 1


def test_cluster_backup_requires_matching_backup_id():
    with responding(200, {"backup_id": "other", "status": "completed", "tables": []}) as (client, calls):
        with pytest.raises(AntflyResponseError, match="cluster backup ID mismatch"):
            client.backup_cluster(ClusterBackupRequest(**ARCHIVE))
        assert len(calls) == 1


@pytest.mark.parametrize("status", [307, 308])
@pytest.mark.parametrize("limit", [None, 1])
@pytest.mark.parametrize(
    "operation",
    [
        lambda c: c.backup_table("docs", BackupRequest(**ARCHIVE)),
        lambda c: c.backup_cluster(ClusterBackupRequest(**ARCHIVE)),
        lambda c: c.restore_table("docs", RestoreRequest(**ARCHIVE), idempotency_key="recover"),
        lambda c: c.restore_cluster(ClusterRestoreRequest(**ARCHIVE), idempotency_key="recover"),
        lambda c: c.get_restore_job("29"),
    ],
    ids=["backup_table", "backup_cluster", "restore_table", "restore_cluster", "get_restore_job"],
)
def test_backup_and_restore_do_not_follow_redirects(status, limit, operation):
    calls = []

    def redirect(request):
        calls.append(request)
        assert len(calls) == 1, "redirect replayed request"
        assert "cookie" not in request.headers
        assert request.headers["authorization"] == "Bearer selected"
        return httpx.Response(status, headers={"Location": "/unexpected"})

    with AntflyClient(base_url="https://antfly.invalid", max_concurrent_requests=limit) as client:
        with httpx.Client(
            base_url=client.base_url,
            transport=httpx.MockTransport(redirect),
            follow_redirects=True,
            cookies={"other": "ambient"},
            headers={"Authorization": "Bearer selected"},
        ) as transport:
            client._client.set_httpx_client(transport)
            with pytest.raises(AntflyHTTPError) as exc:
                operation(client)
            assert exc.value.status_code == status
            assert len(calls) == 1


@pytest.mark.parametrize("policy", [None, "0" * 32, "bad", "A" * 32])
def test_invalid_policy_does_not_fall_back_to_ordinary_restore(policy):
    with responding(202, {}) as (client, calls):
        with pytest.raises(ValueError, match="policy"):
            client.restore_table("docs", RestoreRequest(**ARCHIVE, destination_primary_key_policy_id=policy))
        assert not calls


def test_restore_without_policy_rejects_empty_response():
    with responding(202, {}) as (client, calls):
        with pytest.raises(AntflyResponseError):
            client.restore_table("docs", RestoreRequest(**ARCHIVE))
        assert len(calls) == 1
        assert json.loads(calls[0].content) == ARCHIVE
        assert "Idempotency-Key" not in calls[0].headers
