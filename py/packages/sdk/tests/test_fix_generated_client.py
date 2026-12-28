from pathlib import Path

import pytest

from fix_generated_client import (
    ARTIFACT_MODEL,
    EMBED_REQUEST,
    FILES,
    KEYWORD_ONLY_FIELDS,
    NDJSON_HEADER,
    NDJSON_RESPONSE,
    RELATIONAL_QUERY,
    SCOPED_MERGE,
    SCOPED_MERGE_HEADER,
    SQL_OPERATIONS,
    WRITE_OPERATIONS,
    fix_generated_client,
)


def write_generated_files(root: Path, signature_count: int) -> None:
    signature = "body: QueryRequest | File | Unset = UNSET"
    for relative in FILES:
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join([NDJSON_HEADER, *([signature] * signature_count)]))
    path = root / "api/default/dictate.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(
            [
                'headers["Content-Type"] = "application/vnd.antfly.attachments.v1"',
                *(["body: InferenceDictateRequest | File | Unset = UNSET"] * 5),
            ]
        )
    )
    for operation, statuses in WRITE_OPERATIONS.items():
        path = root / f"api/data_operations/{operation}.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        responses = {403: "TransactionWriteError", 500: "Error", 503: "TransactionWriteError"}
        responses[409] = (
            "GraphConstraintWriteError"
            if operation in {"batch_write", "batch_namespace_table"}
            else "TransactionSessionCommitResponse"
        )
        path.write_text(
            "def parse(response) -> Error | TransactionWriteError:\n"
            + "".join(
                f"    if response.status_code == {status}:\n        return {responses[status]}.from_dict(response.json())\n"
                for status in statuses
            )
        )
    path = root / SCOPED_MERGE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join([SCOPED_MERGE_HEADER, *(["body: LinearMergeRequest | ScopedLinearMergeRequest | Unset = UNSET"] * 5)])
    )
    path = root / RELATIONAL_QUERY
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(NDJSON_RESPONSE)
    for relative in SQL_OPERATIONS:
        path = root / relative
        path.write_text(
            "from ...client import Client\n"
            "response = client.get_httpx_client().request(**kwargs)\n"
            "response = await client.get_async_httpx_client().request(**kwargs)\n"
        )
    path = root / ARTIFACT_MODEL
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "from ...client import Client\n"
        "response = client.get_httpx_client().request(**kwargs)\n"
        "response = await client.get_async_httpx_client().request(**kwargs)\n"
        "response_200 = ReplaceArtifactModelResponse200.from_dict(response.json())\n"
        "response_202 = DocumentArtifactReprocessJob.from_dict(response.json())\n"
        "if client.raise_on_unexpected_status:\n    raise UnexpectedStatus()\n"
    )
    path = root / EMBED_REQUEST
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "    def to_dict(self) -> dict[str, Any]:\n"
        "        from ..models.inference_embedding_content_input import InferenceEmbeddingContentInput\n\n"
        "        input_: dict[str, Any] | list[dict[str, Any]] | list[str] | str\n"
        "        if isinstance(self.input_, list):\n            input_ = self.input_\n"
        "        elif isinstance(self.input_, list):\n            input_ = self.input_\n"
        "        elif isinstance(self.input_, InferenceEmbeddingContentInput):\n            input_ = {}\n"
        "        elif isinstance(self.input_, list):\n            input_ = self.input_\n"
        "        encoding_format: str | Unset = UNSET\n\n"
        "    @classmethod\n"
        "    def from_dict(cls, src_dict):\n"
        "        def _parse_input_(data):\n"
        "            if not isinstance(data, list):\n                raise TypeError()\n"
        "            if not isinstance(data, list):\n                raise TypeError()\n"
        "            if not isinstance(data, list):\n                raise TypeError()\n"
        "            return data\n\n"
        "        input_ = _parse_input_(src_dict['input'])\n"
    )

    for model, fields in KEYWORD_ONLY_FIELDS.items():
        (root / f"models/{model}.py").write_text("".join(f"    {name}: str | Unset = UNSET\n" for name in fields))


def test_required_ndjson_body_is_not_made_optional(tmp_path: Path) -> None:
    write_generated_files(tmp_path, signature_count=5)

    fix_generated_client(tmp_path)

    for relative in FILES:
        source = (tmp_path / relative).read_text()
        assert source.count("body: QueryRequest | File") == 5
        assert "Unset = UNSET" not in source
    for operation, statuses in WRITE_OPERATIONS.items():
        source = (tmp_path / f"api/data_operations/{operation}.py").read_text()
        assert source.count("return response.text") == len(statuses)
        for status in statuses:
            assert f'if response.status_code == {status}:\n        if response.headers.get("content-type"' in source
    dictate_source = (tmp_path / "api/default/dictate.py").read_text()
    assert dictate_source.count("body: InferenceDictateRequest | File") == 5
    assert "Unset = UNSET" not in dictate_source
    merge_source = (tmp_path / SCOPED_MERGE).read_text()
    assert merge_source.count("body: LinearMergeRequest | ScopedLinearMergeRequest") == 5
    assert "Unset = UNSET" not in merge_source
    assert (tmp_path / RELATIONAL_QUERY).read_text() == "response_200 = response.text"
    for relative in SQL_OPERATIONS:
        source = (tmp_path / relative).read_text()
        assert "from ....sql_transport import sql_request, sql_request_async" in source
        limit = " max_response_bytes=1 << 20," if relative.stem == "poll_sql_notifications" else ""
        assert f"response = sql_request(client.get_httpx_client(),{limit}**kwargs)" in source
        assert f"response = await sql_request_async(client.get_async_httpx_client(),{limit}**kwargs)" in source
    embed_source = (tmp_path / EMBED_REQUEST).read_text()
    assert embed_source.count("if isinstance(self.input_, list):") == 1
    assert "ordered content inputs cannot be mixed" in embed_source


def test_generator_shape_drift_fails_before_writing(tmp_path: Path) -> None:
    write_generated_files(tmp_path, signature_count=4)
    before = {relative: (tmp_path / relative).read_text() for relative in FILES}

    with pytest.raises(RuntimeError, match="unexpected generated shape"):
        fix_generated_client(tmp_path)

    assert {relative: (tmp_path / relative).read_text() for relative in FILES} == before


@pytest.mark.parametrize("operation", [*SQL_OPERATIONS, ARTIFACT_MODEL])
def test_transport_generator_shape_drift_fails_before_any_writes(tmp_path: Path, operation: Path) -> None:
    write_generated_files(tmp_path, signature_count=5)
    path = tmp_path / operation
    path.write_text(
        path.read_text().replace("await client.get_async_httpx_client().request(", "await changed_request(")
    )
    files = [*FILES, RELATIONAL_QUERY, *SQL_OPERATIONS, ARTIFACT_MODEL]
    before = {relative: (tmp_path / relative).read_bytes() for relative in files}

    with pytest.raises(RuntimeError, match="unexpected generated shape"):
        fix_generated_client(tmp_path)

    assert {relative: (tmp_path / relative).read_bytes() for relative in files} == before


def test_scoped_merge_shape_drift_fails_before_any_writes(tmp_path: Path) -> None:
    write_generated_files(tmp_path, signature_count=5)
    path = tmp_path / SCOPED_MERGE
    path.write_text(path.read_text().replace(SCOPED_MERGE_HEADER, "changed header"))
    files = [*FILES, SCOPED_MERGE, RELATIONAL_QUERY, *SQL_OPERATIONS, EMBED_REQUEST]
    before = {relative: (tmp_path / relative).read_bytes() for relative in files}
    with pytest.raises(RuntimeError, match="required scoped merge body"):
        fix_generated_client(tmp_path)
    assert {relative: (tmp_path / relative).read_bytes() for relative in files} == before


def test_dictation_body_drift_fails_before_any_writes(tmp_path: Path) -> None:
    write_generated_files(tmp_path, signature_count=5)
    path = tmp_path / "api/default/dictate.py"
    path.write_text(path.read_text().replace("InferenceDictateRequest", "ChangedRequest"))
    before = {relative: (tmp_path / relative).read_bytes() for relative in FILES}
    with pytest.raises(RuntimeError, match="required binary/JSON body"):
        fix_generated_client(tmp_path)
    assert {relative: (tmp_path / relative).read_bytes() for relative in FILES} == before
