# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0

import httpx
import pytest

from antfly.client_generated import errors
from antfly.client_generated.api.index_management import replace_artifact_model as operation
from antfly.client_generated.client import AuthenticatedClient
from antfly.client_generated.models.artifact_model_replacement import ArtifactModelReplacement
from antfly.client_generated.models.document_artifact_reprocess_retry import DocumentArtifactReprocessRetry
from antfly.client_generated.models.document_artifact_reprocess_retry_reason import DocumentArtifactReprocessRetryReason
from antfly.client_generated.models.document_artifact_reprocess_status import DocumentArtifactReprocessStatus
from antfly.client_generated.models.document_artifact_reprocess_status_status import (
    DocumentArtifactReprocessStatusStatus,
)
from antfly.client_generated.models.document_artifact_reprocess_worker import DocumentArtifactReprocessWorker
from antfly.exceptions import AntflyResponseError


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_generated_model_replacement_has_one_bounded_reply(mode: str) -> None:
    base = "https://antfly.test"
    client = AuthenticatedClient(base_url=base, token="token")
    change = ArtifactModelReplacement(provider="openai", model="next")

    class Oversize(httpx.SyncByteStream, httpx.AsyncByteStream):
        closed = False

        def __iter__(self):
            yield b"x" * (1 << 20)
            yield b"!"
            raise AssertionError("read past the first excess byte")

        async def __aiter__(self):
            for chunk in self:
                yield chunk

        def close(self):
            self.closed = True

        async def aclose(self):
            self.close()

    refusal = Oversize()
    replies = iter(
        [
            httpx.Response(307, headers={"Location": "/replayed"}),
            httpx.Response(200, json={}),
            httpx.Response(200, json={"job_id": 23}),
            httpx.Response(202, json={"job_id": 0}),
            httpx.Response(204),
            httpx.Response(503, stream=refusal),
        ]
    )
    methods: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        return next(replies)

    transport = httpx.MockTransport(respond)
    with httpx.Client(base_url=base, transport=transport, follow_redirects=True) as sync:
        async with httpx.AsyncClient(base_url=base, transport=transport, follow_redirects=True) as asynchronous:
            client.set_httpx_client(sync)
            client.set_async_httpx_client(asynchronous)

            async def send():
                if mode == "sync":
                    return operation.sync_detailed("t", "a", client=client, body=change)
                return await operation.asyncio_detailed("t", "a", client=client, body=change)

            assert (await send()).status_code == 307
            assert (await send()).status_code == 200
            for _ in range(2):
                with pytest.raises(AntflyResponseError):
                    await send()
            with pytest.raises(errors.UnexpectedStatus):
                await send()
            with pytest.raises(ValueError, match="exceeds"):
                await send()
            assert refusal.closed
            assert methods == ["PATCH"] * 6
            assert sync.follow_redirects and asynchronous.follow_redirects


def test_reprocess_status_preserves_positional_worker_and_retry() -> None:
    worker = DocumentArtifactReprocessWorker(10, 9, 11, False, True, False, True)
    retry = DocumentArtifactReprocessRetry(DocumentArtifactReprocessRetryReason.TRANSIENT, 1200)
    status = DocumentArtifactReprocessStatus(2, DocumentArtifactReprocessStatusStatus.PENDING, 11, worker, retry)
    assert status.worker is worker
    assert status.last_retry is retry
    original = status.to_dict()
    assert "error_code" not in original
    assert DocumentArtifactReprocessStatus.from_dict(original) == status

    failure = dict(original, status="failed", error_code="OcrEvidenceRegression")
    rejected = DocumentArtifactReprocessStatus.from_dict(failure)
    assert rejected.status == DocumentArtifactReprocessStatusStatus.FAILED
    assert rejected.error_code == "OcrEvidenceRegression"
    assert rejected.to_dict() == failure
