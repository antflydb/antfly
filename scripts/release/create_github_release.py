#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Create or update the Antfly GitHub draft release and upload assets."""

from __future__ import annotations

import argparse
import glob
import hashlib
from http.client import HTTPException
import json
import mimetypes
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from verify_release_ledger import verify_payload

API_BASE = "https://api.github.com"
UPLOAD_BASE = "https://uploads.github.com"
UPLOAD_TIMEOUT = 300
STARTER_GRACE = timedelta(minutes=10)


class GitHubError(RuntimeError):
    pass


def read_response(request: Request, *, timeout: int = 60) -> bytes:
    """Retry interrupted reads, never replay a possibly committed mutation."""
    method = request.get_method()
    attempts = 3 if method == "GET" else 1
    for attempt in range(attempts):
        delay = 2**attempt
        try:
            with urlopen(request, timeout=timeout) as response:
                return response.read()
        except HTTPError as exc:
            retryable = exc.code in {408, 429, 500, 502, 503, 504}
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            if retry_after is not None:
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    pass
            if retryable and attempt + 1 < attempts and delay <= 30:
                exc.close()
                time.sleep(delay)
                continue
            try:
                detail = exc.read().decode("utf-8", errors="replace")
            except (HTTPException, OSError):
                detail = exc.reason
            raise GitHubError(
                f"{method} {request.full_url} failed with {exc.code}: {detail}"
            ) from exc
        except (HTTPException, OSError) as exc:
            if attempt + 1 < attempts:
                time.sleep(delay)
                continue
            raise GitHubError(
                f"{method} {request.full_url} transport failed after {attempts} attempt(s): {exc}"
            ) from exc
    raise AssertionError("request attempts exhausted")


def request_json(
    method: str,
    url: str,
    token: str,
    body: dict | None = None,
    headers: dict[str, str] | None = None,
) -> dict | list | None:
    data = None
    merged_headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if headers:
        merged_headers.update(headers)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        merged_headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=merged_headers, method=method)
    payload = read_response(req)
    if not payload:
        return None
    return json.loads(payload)


def post_asset(url: str, token: str, asset: Path) -> None:
    # GitHub expects a fixed-length body. Stream large archives instead of
    # buffering a second copy, and give the upload its own socket timeout.
    content_type = mimetypes.guess_type(asset.name)[0] or "application/octet-stream"
    with asset.open("rb") as src:
        req = Request(
            url,
            data=src,
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"Bearer {token}",
                "Content-Type": content_type,
                "Content-Length": str(os.fstat(src.fileno()).st_size),
                "X-GitHub-Api-Version": "2022-11-28",
            },
            method="POST",
        )
        read_response(req, timeout=UPLOAD_TIMEOUT)


def download_bytes(url: str, token: str) -> bytes:
    req = Request(
        url,
        headers={
            "Accept": "application/octet-stream",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    return read_response(req)


def github_api(
    method: str, repo: str, path: str, token: str, body: dict | None = None
) -> dict | list | None:
    return request_json(method, f"{API_BASE}/repos/{repo}{path}", token, body)


def paginated_github_api(repo: str, path: str, token: str) -> list[dict]:
    results: list[dict] = []
    page = 1
    separator = "&" if "?" in path else "?"
    while True:
        response = github_api(
            "GET", repo, f"{path}{separator}per_page=100&page={page}", token
        )
        if not isinstance(response, list):
            raise GitHubError(f"paginated GitHub response is not a list: {path}")
        batch = [item for item in response if isinstance(item, dict)]
        if len(batch) != len(response):
            raise GitHubError(f"paginated GitHub response has invalid entries: {path}")
        results.extend(batch)
        if len(response) < 100:
            return results
        page += 1


def get_release_by_tag(repo: str, tag: str, token: str) -> dict | None:
    try:
        release = github_api("GET", repo, f"/releases/tags/{tag}", token)
    except GitHubError as exc:
        if "failed with 404" not in str(exc):
            raise
        releases = paginated_github_api(repo, "/releases", token)
        for candidate in releases:
            if candidate.get("tag_name") == tag:
                return candidate
        return None
    assert isinstance(release, dict)
    return release


def with_complete_assets(repo: str, release: dict, token: str) -> dict:
    release_id = release.get("id")
    if type(release_id) is not int or release_id <= 0:
        raise GitHubError("GitHub release has no numeric id")
    complete = dict(release)
    complete["assets"] = paginated_github_api(
        repo, f"/releases/{release_id}/assets", token
    )
    return complete


def refresh_release(repo: str, release: dict, token: str) -> dict:
    current = github_api("GET", repo, f"/releases/{release['id']}", token)
    if not isinstance(current, dict) or any(
        current.get(key) != release[key]
        for key in ("id", "tag_name", "target_commitish", "draft")
    ):
        raise GitHubError("GitHub release identity changed during asset upload")
    # The inline release assets can omit incomplete uploads.
    return with_complete_assets(repo, current, token)


def find_asset(release: dict, name: str) -> dict | None:
    matches = [item for item in release["assets"] if item.get("name") == name]
    if len(matches) > 1:
        raise GitHubError(f"duplicate GitHub release asset: {name}")
    return matches[0] if matches else None


def reconcile_release_asset_names(
    repo: str,
    release: dict,
    expected_names: set[str],
    token: str,
    repair_assets: bool,
) -> dict:
    assets = release.get("assets")
    if not isinstance(assets, list):
        raise GitHubError("GitHub release has no complete asset listing")
    unexpected = [
        asset
        for asset in assets
        if isinstance(asset, dict) and asset.get("name") not in expected_names
    ]
    malformed = [asset for asset in assets if not isinstance(asset, dict)]
    if malformed:
        raise GitHubError("GitHub release has malformed assets")
    if unexpected and not repair_assets:
        names = sorted(str(asset.get("name")) for asset in unexpected)
        raise SystemExit(f"GitHub release has unledgered assets: {names}")
    unexpected_ids: set[int] = set()
    for asset in unexpected:
        asset_id = asset.get("id")
        if type(asset_id) is not int or asset_id <= 0:
            raise GitHubError("unledgered GitHub release asset has no numeric id")
        if asset.get("state") != "uploaded":
            raise GitHubError("refusing to remove unledgered incomplete GitHub upload")
        github_api("DELETE", repo, f"/releases/assets/{asset_id}", token)
        unexpected_ids.add(asset_id)
        print(f"removed unledgered GitHub release asset: {asset.get('name')}")
    reconciled = dict(release)
    reconciled["assets"] = [
        asset for asset in assets if asset.get("id") not in unexpected_ids
    ]
    return reconciled


def create_or_update_release(repo: str, tag: str, token: str, payload: dict) -> dict:
    release = get_release_by_tag(repo, tag, token)
    if release is None:
        created = github_api("POST", repo, "/releases", token, payload)
        assert isinstance(created, dict)
        print(f"created GitHub release draft for {tag}")
        return created

    # Never retarget an existing draft to make a stale upload look eligible
    # for cleanup. Published mirrors may have a historical branch target.
    if release.get("draft") and (
        release.get("tag_name") != tag
        or release.get("target_commitish") != payload["target_commitish"]
    ):
        raise GitHubError("GitHub draft does not match the requested tag and commit")

    # Publishing is a one-way state transition. Recovery may repair missing
    # assets on an existing release, but must never hide it by returning it to
    # draft state.
    if not release.get("draft", False) and payload.get("draft", False):
        print(f"preserving already-published GitHub release for {tag}")
        return release

    updated = github_api("PATCH", repo, f"/releases/{release['id']}", token, payload)
    assert isinstance(updated, dict)
    print(f"updated GitHub release for {tag}")
    return updated


def generate_notes(repo: str, tag: str, commit: str, token: str) -> str:
    try:
        generated = github_api(
            "POST",
            repo,
            "/releases/generate-notes",
            token,
            {"tag_name": tag, "target_commitish": commit},
        )
    except GitHubError as exc:
        print(f"warning: failed to generate GitHub release notes: {exc}")
        return ""
    if not isinstance(generated, dict):
        return ""
    return str(generated.get("body", "")).strip()


def release_body(repo: str, tag: str, commit: str, token: str) -> str:
    date = datetime.now(timezone.utc).date().isoformat()
    generated = generate_notes(repo, tag, commit, token)
    parts = [
        f"# Antfly version {tag}",
        "",
        f"### Documentation ({date})",
        "",
        "The documentation is available here:",
        "",
        "https://docs.antfly.io",
    ]
    if generated:
        parts.extend(["", generated])
    parts.extend(["", "---", "", "Released by Antfly release scripts."])
    return "\n".join(parts)


def expand_assets(patterns: list[str]) -> list[Path]:
    assets: list[Path] = []
    seen: set[str] = set()
    for pattern in patterns:
        matches = [Path(match) for match in glob.glob(pattern)]
        if not matches:
            raise SystemExit(f"asset pattern did not match anything: {pattern}")
        for path in matches:
            if not path.is_file():
                continue
            if path.name in seen:
                raise SystemExit(f"duplicate release asset name: {path.name}")
            seen.add(path.name)
            assets.append(path)
    return sorted(assets, key=lambda path: path.name)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as src:
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def existing_asset_sha256(existing: dict, token: str) -> str:
    if existing.get("state") != "uploaded":
        raise GitHubError(f"GitHub release asset is incomplete: {existing.get('name')}")
    digest = existing.get("digest")
    if isinstance(digest, str) and digest.startswith("sha256:"):
        return digest.removeprefix("sha256:")
    url = existing.get("url") or existing.get("browser_download_url")
    if not isinstance(url, str) or not url:
        raise GitHubError(f"release asset {existing.get('name')} has no download URL")
    return hashlib.sha256(download_bytes(url, token)).hexdigest()


def check_starter(release: dict, entry: dict, asset: Path) -> None:
    # A failed POST can leave the declared Content-Length in size, even when
    # no bytes are downloadable. Never infer an abandoned upload from size.
    if (
        release.get("draft") is not True
        or release.get("published_at") is not None
        or release.get("immutable")
        or type(entry.get("id")) is not int
        or entry["id"] <= 0
        or entry.get("state") != "starter"
        or entry.get("digest") is not None
        or type(entry.get("size")) is not int
        or entry["size"] not in (0, asset.stat().st_size)
    ):
        raise GitHubError(f"unsafe to remove incomplete GitHub upload: {asset.name}")
    try:
        updated = datetime.fromisoformat(entry.get("updated_at"))
    except (TypeError, ValueError) as exc:
        raise GitHubError(f"invalid upload timestamp: {asset.name}") from exc
    if updated.tzinfo is None or datetime.now(timezone.utc) - updated < STARTER_GRACE:
        raise GitHubError(
            f"GitHub upload may still be active: {asset.name}. "
            "Retry the failed promotion after 10 minutes."
        )


def upload_asset(
    repo: str,
    release: dict,
    asset: Path,
    token: str,
    replace_assets: bool,
    immutable_assets: bool,
    repair_assets: bool = False,
) -> str:
    local_digest = sha256(asset)
    existing = find_asset(release, asset.name)
    if existing is not None:
        if not (immutable_assets or repair_assets or replace_assets):
            raise SystemExit(f"release asset already exists: {asset.name}")
        if existing.get("state") == "starter":
            # The prepare job serializes mutations. Recheck the same draft
            # and asset ID immediately before removing an old placeholder.
            check_starter(release, existing, asset)
            current = refresh_release(repo, release, token)
            latest = find_asset(current, asset.name)
            if latest is None or latest.get("id") != existing["id"]:
                raise GitHubError(f"GitHub upload changed: {asset.name}")
            if latest.get("state") == "uploaded":
                if existing_asset_sha256(latest, token) != local_digest:
                    raise GitHubError(f"completed upload differs: {asset.name}")
                return local_digest
            check_starter(current, latest, asset)
            if latest["updated_at"] != existing["updated_at"]:
                raise GitHubError(f"GitHub upload changed: {asset.name}")
            print(f"removing abandoned draft GitHub upload: {asset.name}")
        elif existing.get("state") != "uploaded":
            raise GitHubError(f"unknown GitHub upload state: {asset.name}")
        elif not replace_assets:
            remote_digest = existing_asset_sha256(existing, token)
            if local_digest == remote_digest:
                print(f"immutable GitHub release asset already matches: {asset.name}")
                return local_digest
            if immutable_assets:
                raise SystemExit(
                    f"immutable release asset differs: {asset.name}\n"
                    f"GitHub: {remote_digest}\nlocal:  {local_digest}"
                )
            print(f"repairing corrupt GitHub release asset: {asset.name}")
        github_api("DELETE", repo, f"/releases/assets/{existing['id']}", token)

    query = urlencode({"name": asset.name})
    url = f"{UPLOAD_BASE}/repos/{repo}/releases/{release['id']}/assets?{query}"
    try:
        post_asset(url, token, asset)
    except GitHubError as exc:
        cause = exc.__cause__
        if isinstance(cause, HTTPError) and cause.code < 500 and cause.code != 408:
            raise
        # The server may have committed the POST before losing the response.
        # Reconcile once, never replay a mutation or delete an active upload.
        current = find_asset(refresh_release(repo, release, token), asset.name)
        if (
            current is None
            or current.get("state") != "uploaded"
            or existing_asset_sha256(current, token) != local_digest
        ):
            raise GitHubError(
                f"could not confirm GitHub upload: {asset.name}. "
                "Retry the failed promotion after 10 minutes."
            ) from exc
        print(f"verified GitHub upload after lost response: {asset.name}")
    else:
        print(f"uploaded GitHub release asset: {asset.name}")
    return local_digest


def verify_uploaded_assets(
    release: dict, expected: dict[str, str], token: str, exact_assets: bool
) -> None:
    if exact_assets and len(release["assets"]) != len(expected):
        raise GitHubError("GitHub release asset inventory differs after upload")
    for name, digest in expected.items():
        item = find_asset(release, name)
        if item is None or existing_asset_sha256(item, token) != digest:
            raise GitHubError(f"GitHub release asset differs after upload: {name}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo", default=os.environ.get("GITHUB_REPOSITORY"), help="owner/repo"
    )
    parser.add_argument("--tag", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument(
        "--asset", action="append", default=[], help="asset glob to upload"
    )
    parser.add_argument(
        "--draft", action="store_true", help="create/update as a draft release"
    )
    parser.add_argument(
        "--replace-assets",
        action="store_true",
        help="replace existing assets with matching names",
    )
    parser.add_argument(
        "--immutable-assets",
        action="store_true",
        help="skip byte-identical existing assets and reject content drift",
    )
    parser.add_argument(
        "--repair-assets",
        action="store_true",
        help="restore drifted assets from a complete digest-verified payload",
    )
    parser.add_argument(
        "--exact-assets",
        action="store_true",
        help="reject release assets outside the supplied complete payload",
    )
    parser.add_argument("--verified-ledger-sha256")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if sum((args.replace_assets, args.immutable_assets, args.repair_assets)) > 1:
        raise SystemExit(
            "--replace-assets, --immutable-assets, and --repair-assets are mutually exclusive"
        )
    if args.exact_assets and not (args.immutable_assets or args.repair_assets):
        raise SystemExit(
            "--exact-assets requires --immutable-assets or --repair-assets"
        )

    if not args.repo:
        raise SystemExit("--repo is required when GITHUB_REPOSITORY is unset")
    assets = expand_assets(args.asset)
    prerelease = "-" in args.tag.lstrip("v")

    if args.repair_assets:
        if not args.verified_ledger_sha256:
            raise SystemExit("--repair-assets requires --verified-ledger-sha256")
        payload_dirs = {asset.parent.resolve() for asset in assets}
        if len(payload_dirs) != 1:
            raise SystemExit(
                "repair assets must come from one release payload directory"
            )
        payload_dir = payload_dirs.pop()
        verify_payload(
            payload_dir / "artifacts.json",
            payload_dir,
            args.tag,
            args.commit,
            args.verified_ledger_sha256,
        )
        local_names = {path.name for path in payload_dir.iterdir() if path.is_file()}
        supplied_names = {asset.name for asset in assets}
        if supplied_names != local_names:
            raise SystemExit(
                "repair requires every verified payload file: "
                f"expected {sorted(local_names)}, got {sorted(supplied_names)}"
            )

    if args.dry_run:
        print(f"would create/update GitHub release {args.repo}@{args.tag}")
        print(f"  commit: {args.commit}")
        print(f"  draft: {args.draft}")
        print(f"  prerelease: {prerelease}")
        for asset in assets:
            print(f"  asset: {asset}")
        return 0

    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        raise SystemExit("GITHUB_TOKEN is required")

    body = release_body(args.repo, args.tag, args.commit, token)
    payload = {
        "tag_name": args.tag,
        "target_commitish": args.commit,
        "name": args.tag,
        "body": body,
        "draft": args.draft,
        "prerelease": prerelease,
    }

    release = with_complete_assets(
        args.repo,
        create_or_update_release(args.repo, args.tag, token, payload),
        token,
    )
    if release.get("tag_name") != args.tag or (
        release.get("draft") and release.get("target_commitish") != args.commit
    ):
        raise GitHubError("GitHub release does not match the requested tag and commit")
    if args.exact_assets or args.repair_assets:
        release = reconcile_release_asset_names(
            args.repo,
            release,
            {asset.name for asset in assets},
            token,
            args.repair_assets,
        )

    expected = {}
    for asset in assets:
        expected[asset.name] = upload_asset(
            args.repo,
            release,
            asset,
            token,
            args.replace_assets,
            args.immutable_assets,
            args.repair_assets,
        )
    # Payload names are unique, so uploads do not require a refreshed inventory
    # before processing the next name. Refresh once by the identity we own;
    # draft tag lookups can return 404 and force repository-wide release scans.
    refreshed = refresh_release(args.repo, release, token)
    verify_uploaded_assets(refreshed, expected, token, args.exact_assets)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
