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

"""Exercise the complete Apache embedded archive-to-wheel/npm path with fixtures."""

import importlib.util
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "package_lite_release_tested", ROOT / "scripts/packaging/package_lite_release.py"
)
assert spec and spec.loader
sys.path.insert(0, str(ROOT / "scripts/packaging"))
package = importlib.util.module_from_spec(spec)
spec.loader.exec_module(package)
verify_spec = importlib.util.spec_from_file_location(
    "verify_lite_release_tested", ROOT / "scripts/packaging/verify_lite_release.py"
)
assert verify_spec and verify_spec.loader
verifier = importlib.util.module_from_spec(verify_spec)
verify_spec.loader.exec_module(verifier)
snapshot_spec = importlib.util.spec_from_file_location(
    "lite_snapshot_tested", ROOT / "scripts/release/lite_snapshot.py"
)
assert snapshot_spec and snapshot_spec.loader
snapshot = importlib.util.module_from_spec(snapshot_spec)
snapshot_spec.loader.exec_module(snapshot)


class LitePackagingTests(unittest.TestCase):
    def test_wheel_requires_the_shipped_binding_and_library(self):
        import check_embedded_wheel as check

        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            wheel = root / "example.whl"
            site = root / "installed"
            sources = {
                "antfly_embedded/__init__.py": b"binding",
                "antfly_embedded/_ffi.py": b"ffi",
                check.LIBRARY: b"native",
            }
            with zipfile.ZipFile(
                wheel, "w", compression=zipfile.ZIP_DEFLATED
            ) as archive:
                for name, content in sources.items():
                    archive.writestr(name, content)
                    installed = site / name
                    installed.parent.mkdir(parents=True, exist_ok=True)
                    installed.write_bytes(content)
            pin = check.sha256(wheel)
            cache = site / "antfly_embedded/__pycache__"
            cache.mkdir()
            (cache / "_ffi.pyc").write_bytes(b"cache")
            self.assertEqual(
                check.verify_installed(wheel, site, pin),
                dict(
                    wheel=wheel.name,
                    wheel_sha256=pin,
                    library_sha256=check.sha256(site / check.LIBRARY),
                ),
            )
            for name, content in sources.items():
                with self.subTest(member=name):
                    (site / name).write_bytes(b"changed")
                    with self.assertRaisesRegex(ValueError, "differs from the wheel"):
                        check.verify_installed(wheel, site, pin)
                    (site / name).write_bytes(content)
            wheel.write_bytes(b"new wheel")
            with self.assertRaisesRegex(ValueError, "wheel changed"):
                check.verify_installed(wheel, site, pin)

    def test_wheel_requires_all_released_upgrades_and_no_skips(self):
        import check_embedded_wheel as check

        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / "results.xml"
            suite = ElementTree.Element("testsuite")
            self.assertEqual(len(check.RELEASE_CASES), 16)
            for case in sorted(check.RELEASE_CASES):
                module, name = case.split("::")
                ElementTree.SubElement(suite, "testcase", classname=module, name=name)
            other = ElementTree.SubElement(
                suite, "testcase", classname="other", name="ordinary"
            )
            report = ElementTree.ElementTree(suite)
            report.write(path)
            self.assertEqual(check.verified_cases(path), 17)
            for case in list(suite)[:-1]:
                with self.subTest(name=case.get("name")):
                    suite.remove(case)
                    report.write(path)
                    with self.assertRaisesRegex(ValueError, "missing or repeated"):
                        check.verified_cases(path)
                    suite.append(case)
            suite.append(suite[-1])
            report.write(path)
            with self.assertRaisesRegex(ValueError, "missing or repeated"):
                check.verified_cases(path)
            del suite[-1]
            for failure in ("skipped", "failure", "error"):
                with self.subTest(failure=failure):
                    marker = ElementTree.SubElement(other, failure)
                    report.write(path)
                    with self.assertRaisesRegex(
                        ValueError, "passing tests without skips"
                    ):
                        check.verified_cases(path)
                    other.remove(marker)

    def test_embedded_schema_inventory_tracks_the_source_contract(self):
        from validate_source_contract import SUPPORTED_SCHEMAS

        self.assertEqual(
            tuple(s for s in SUPPORTED_SCHEMAS if s >= 2),
            package.EMBEDDED_BUILD_CONTRACT_SCHEMAS,
        )
        platform = package.PACKAGE_PLATFORMS[0]
        self.assertEqual(
            package.archive_name("1.2.3", platform, 6),
            package.archive_name("1.2.3", platform, 7),
        )
        with self.assertRaisesRegex(
            ValueError, "unsupported embedded release build contract"
        ):
            package.archive_name("1.2.3", platform, max(SUPPORTED_SCHEMAS) + 1)

    def test_platform_packages_bundle_apache_library_without_unused_worker(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            archives = root / "archives"
            archives.mkdir()
            source = ROOT / "py/packages/embedded"
            shutil.copytree(source / "src", root / "py/packages/embedded/src")
            (root / "py/packages/embedded/pyproject.toml").write_bytes(
                (source / "pyproject.toml").read_bytes()
            )
            (root / "LICENSES").mkdir()
            apache = (ROOT / "LICENSES/Apache-2.0.txt").read_bytes()
            (root / "LICENSES/Apache-2.0.txt").write_bytes(apache)
            shutil.copytree(
                ROOT / "ts/packages/embedded",
                root / "ts/packages/embedded",
                ignore=shutil.ignore_patterns("node_modules", "dist"),
            )
            for platform in package.PACKAGE_PLATFORMS:
                suffix = platform.npm_package_dir.replace("cli-", "embedded-")
                shutil.copytree(
                    ROOT / "ts/packages" / suffix, root / "ts/packages" / suffix
                )
                stage = root / ("stage-" + platform.key)
                (stage / "lib").mkdir(parents=True)
                (stage / "include").mkdir()
                (stage / "scripts").mkdir()
                for name in package.SOURCE_LICENSE_FILES:
                    shutil.copy2(ROOT / "scripts" / name, stage / "scripts" / name)
                (stage / "LICENSES/third-party").mkdir(parents=True)
                (stage / "lib" / package.lite_library_name(platform)).write_text(
                    "apache native library"
                )
                if platform.release_os == "Darwin":
                    (stage / "lib/libantfly-apple.dylib").write_bytes(b"Apple bridge")
                (stage / "include/antfly.h").write_text("/* ABI */")
                (stage / "lib/pkgconfig").mkdir()
                (stage / "lib/pkgconfig/libantfly.pc").write_text(
                    (ROOT / "zig/pkg/antfly-embedded/libantfly.pc.in")
                    .read_text()
                    .replace("@VERSION@", "1.2.3")
                )
                (stage / "LICENSE").write_bytes(apache)
                (stage / "LICENSES/Apache-2.0.txt").write_bytes(apache)
                (stage / "LICENSES/third-party/example.txt").write_text(
                    "Upstream license"
                )
                (stage / "THIRD_PARTY_NOTICES.md").write_text("Third party notices")
                with tarfile.open(
                    archives / package.archive_name("1.2.3", platform), "w:gz"
                ) as tar:
                    for item in stage.iterdir():
                        tar.add(item, arcname=item.name)

            # Run the existing source packaging contract in the same detached
            # worktree arrangement used by the controller. Its manifest writes
            # must never invalidate the active workspace's frozen lockfile.
            lock = root / "ts/pnpm-lock.yaml"
            lock.write_bytes((ROOT / "ts/pnpm-lock.yaml").read_bytes())
            manifests = list(root.glob("ts/packages/*/package.json")) + [
                root / "py/packages/embedded/pyproject.toml",
                lock,
            ]
            originals = {path: path.read_bytes() for path in manifests}
            commands = (
                ["init", "-q"],
                ["add", "ts", "py", "LICENSES"],
                [
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                    "commit",
                    "-qm",
                    "Source fixture",
                ],
                ["worktree", "add", "--detach", "dist/embedded-package-source", "HEAD"],
            )
            for command in commands:
                subprocess.run(
                    ["git", *command], cwd=root, check=True, capture_output=True
                )
            staged = root / "dist/embedded-package-source"
            with (
                mock.patch.object(package, "ROOT", staged),
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "package_lite_release.py",
                        "--version",
                        "1.2.3",
                        "--archive-dir",
                        str(archives),
                        "--out-dir",
                        str(root / "out"),
                    ],
                ),
            ):
                self.assertEqual(0, package.main())

            for path, original in originals.items():
                self.assertEqual(original, path.read_bytes(), str(path))

            for platform in package.PACKAGE_PLATFORMS:
                suffix = platform.npm_package_dir.replace("cli-", "embedded-")
                npm = staged / "ts/packages" / suffix
                self.assertEqual(
                    "1.2.3", json.loads((npm / "package.json").read_text())["version"]
                )
                self.assertTrue(
                    (npm / "lib" / package.lite_library_name(platform)).is_file()
                )
                self.assertFalse((npm / "lib/antfly-inference-worker").exists())
                self.assertFalse((npm / "bin").exists())
                self.assertTrue((npm / "LICENSES/third-party/example.txt").is_file())
                for name in package.SOURCE_LICENSE_FILES:
                    self.assertEqual(
                        (npm / "LICENSES/source-map" / name).read_bytes(),
                        (ROOT / "scripts" / name).read_bytes(),
                    )
                wheel = (
                    root
                    / "out/python"
                    / f"antfly_embedded-1.2.3-py3-none-{platform.wheel_platform}.whl"
                )
                with zipfile.ZipFile(wheel) as archive:
                    names = set(archive.namelist())
                    self.assertNotIn(
                        "antfly_embedded/_lib/antfly-inference-worker", names
                    )
                    self.assertIn(
                        "antfly_embedded/_lib/" + package.lite_library_name(platform),
                        names,
                    )
                    self.assertFalse(
                        any(name.startswith("antfly_embedded/_bin/") for name in names)
                    )
                    self.assertFalse(
                        any(name.endswith("/entry_points.txt") for name in names)
                    )
                    self.assertIn(
                        "antfly_embedded-1.2.3.dist-info/LICENSES/third-party/example.txt",
                        names,
                    )
                    for name in package.SOURCE_LICENSE_FILES:
                        self.assertEqual(
                            archive.read(
                                f"antfly_embedded-1.2.3.dist-info/LICENSES/source-map/{name}"
                            ),
                            (ROOT / "scripts" / name).read_bytes(),
                        )
                    metadata = archive.read("antfly_embedded-1.2.3.dist-info/METADATA")
                    self.assertIn(b"Metadata-Version: 2.4", metadata)
                    self.assertIn(b"License-Expression: Apache-2.0", metadata)

            if sys.version_info >= (3, 11):
                install_dir = root / "installed-wheel"
                wheel = (
                    root
                    / "out/python"
                    / "antfly_embedded-1.2.3-py3-none-manylinux_2_28_x86_64.whl"
                )
                subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "pip",
                        "install",
                        "--disable-pip-version-check",
                        "--no-index",
                        "--no-deps",
                        "--platform",
                        "manylinux_2_28_x86_64",
                        "--target",
                        str(install_dir),
                        str(wheel),
                    ],
                    check=True,
                    capture_output=True,
                )
                self.assertFalse(
                    (
                        install_dir / "antfly_embedded/_lib/antfly-inference-worker"
                    ).exists()
                )

            npm_dir = root / "out/npm"
            npm_dir.mkdir()
            for name in (
                "embedded-darwin-arm64",
                "embedded-linux-arm64",
                "embedded-linux-x64",
                "embedded",
            ):
                subprocess.run(
                    [
                        "npm",
                        "pack",
                        "--ignore-scripts",
                        "--pack-destination",
                        str(npm_dir),
                        str(staged / "ts/packages" / name),
                    ],
                    check=True,
                    capture_output=True,
                )
            with mock.patch.object(verifier, "ROOT", root):
                verifier.verify("1.2.3", archives, root / "out/python", npm_dir)
            command = [
                sys.executable,
                str(ROOT / "scripts/packaging/verify_lite_release.py"),
                "--version",
                "1.2.3",
                "--archive-dir",
                str(archives),
                "--wheel-dir",
                str(root / "out/python"),
                "--npm-dir",
                str(npm_dir),
                "--build-contract-schema",
                "7",
            ]
            subprocess.run(command, check=True, capture_output=True)
            unsupported = subprocess.run(
                [*command[:-1], "8"], capture_output=True, text=True
            )
            self.assertEqual(unsupported.returncode, 2)
            self.assertIn("invalid choice", unsupported.stderr)

            # A schema-7 package must preserve the companion library as well
            # as libantfly. Exercise missing and changed bytes in both formats.
            darwin = next(
                p for p in package.PACKAGE_PLATFORMS if p.release_os == "Darwin"
            )
            wheel = (
                root
                / "out/python"
                / (f"antfly_embedded-1.2.3-py3-none-{darwin.wheel_platform}.whl")
            )
            npm = npm_dir / "antfly-embedded-darwin-arm64-1.2.3.tgz"
            for path, member_name in (
                (wheel, "antfly_embedded/_lib/libantfly-apple.dylib"),
                (npm, "package/lib/libantfly-apple.dylib"),
            ):
                original = path.read_bytes()
                for replacement in (None, b"wrong bridge"):
                    with self.subTest(package=path.name, replacement=replacement):
                        import io

                        if path == wheel:
                            with (
                                zipfile.ZipFile(io.BytesIO(original)) as source,
                                zipfile.ZipFile(path, "w") as target,
                            ):
                                for member in source.infolist():
                                    content = source.read(member)
                                    if member.filename == member_name:
                                        if replacement is None:
                                            continue
                                        content = replacement
                                    target.writestr(member, content)
                        else:
                            with (
                                tarfile.open(
                                    fileobj=io.BytesIO(original), mode="r:gz"
                                ) as source,
                                tarfile.open(path, "w:gz") as target,
                            ):
                                for member in source.getmembers():
                                    content = (
                                        source.extractfile(member)
                                        if member.isfile()
                                        else None
                                    )
                                    if member.name == member_name:
                                        if replacement is None:
                                            continue
                                        member.size = len(replacement)
                                        content = io.BytesIO(replacement)
                                    target.addfile(member, content)
                        result = subprocess.run(command, capture_output=True, text=True)
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("Apple bridge mismatch", result.stderr)
                        path.write_bytes(original)
            # Older immutable requests still verify their split Lite archives;
            # schema 2 never requires the newly bundled public inference CLI.
            for platform in package.PACKAGE_PLATFORMS:
                with (
                    tarfile.open(
                        archives / package.archive_name("1.2.3", platform), "r:gz"
                    ) as combined,
                    tarfile.open(
                        archives / package.archive_name("1.2.3", platform, 2), "w:gz"
                    ) as legacy,
                ):
                    import io

                    for name in ("antfly-lite", "antfly-inference-worker"):
                        member = tarfile.TarInfo(name)
                        member.size = len(b"legacy executable")
                        legacy.addfile(member, io.BytesIO(b"legacy executable"))
                    for member in combined.getmembers():
                        if member.name.removeprefix("./") == "antfly-inference":
                            continue
                        legacy.addfile(
                            member,
                            combined.extractfile(member) if member.isfile() else None,
                        )
            with mock.patch.object(verifier, "ROOT", root):
                verifier.verify("1.2.3", archives, root / "out/python", npm_dir, 2)
            sealed = root / "snapshot"
            commit = "a" * 40
            snapshot.build("1.2.3", commit, npm_dir, root / "out/python", sealed)
            snapshot.verify(sealed, "1.2.3", commit)
            manifest_path = sealed / "lite-snapshot.json"
            manifest = json.loads(manifest_path.read_text())
            self.assertEqual(manifest["schema_version"], 2)
            self.assertEqual(
                set(manifest["wheel_platforms"]),
                {platform.wheel_platform for platform in package.PACKAGE_PLATFORMS},
            )
            with mock.patch.object(
                snapshot,
                "source_wheel_platforms",
                return_value=["a changed future policy"],
            ):
                snapshot.verify(sealed, "1.2.3", commit)
            legacy = root / "legacy-snapshot"
            shutil.copytree(sealed, legacy)
            legacy_manifest = json.loads(manifest_path.read_text())
            legacy_manifest["schema_version"] = 1
            legacy_manifest.pop("wheel_platforms")
            for item in legacy_manifest["artifacts"]:
                if "macosx_" not in item["name"]:
                    continue
                original = legacy / item["name"]
                old_tag = item["name"].split("py3-none-", 1)[1].removesuffix(".whl")
                item["name"] = item["name"].replace(old_tag, "macosx_11_0_arm64")
                destination = legacy / item["name"]
                with (
                    zipfile.ZipFile(original) as source,
                    zipfile.ZipFile(destination, "w") as wheel,
                ):
                    for name in source.namelist():
                        content = source.read(name)
                        if name.endswith(".dist-info/WHEEL"):
                            content = content.replace(
                                old_tag.encode(), b"macosx_11_0_arm64"
                            )
                        wheel.writestr(name, content)
                original.unlink()
                item["size"] = destination.stat().st_size
                item["sha256"] = snapshot.sha256(destination)
            (legacy / "lite-snapshot.json").write_text(json.dumps(legacy_manifest))
            snapshot.verify(legacy, "1.2.3", commit)
            bad_platforms = {**manifest, "wheel_platforms": ["../escape", "x", "y"]}
            manifest_path.write_text(json.dumps(bad_platforms))
            with self.assertRaisesRegex(ValueError, "wheel platform set differs"):
                snapshot.verify(sealed, "1.2.3", commit)
            manifest_path.write_text(json.dumps(manifest))
            manifest["artifacts"].append(manifest["artifacts"][0])
            manifest_path.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "artifact set differs"):
                snapshot.verify(sealed, "1.2.3", commit)
            manifest["artifacts"].pop()
            manifest_path.write_text(json.dumps(manifest))
            wheel = next(sealed.glob("*.whl"))
            wheel.write_bytes(wheel.read_bytes() + b"tampered")
            with self.assertRaisesRegex(ValueError, "digest differs"):
                snapshot.verify(sealed, "1.2.3", commit)

    def test_release_extraction_preserves_executable_intent_and_limits_write_access(
        self,
    ):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            path = root / "release.tar.gz"
            modes = {"antfly": 0o777, "include/antfly.h": 0o666}
            with tarfile.open(path, "w:gz") as archive:
                for name, mode in modes.items():
                    member = tarfile.TarInfo(name)
                    member.mode = mode
                    archive.addfile(member)
            dest = root / "unpacked"
            with tarfile.open(path, "r:gz") as archive:
                package.safe_extract(archive, dest)
            for name, mode in modes.items():
                with self.subTest(member=name):
                    actual = (dest / name).stat().st_mode
                    self.assertEqual(actual & 0o022, 0)
                    self.assertEqual(actual & 0o700, mode & 0o700)

    def test_missing_header_is_rejected(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            platform = package.PACKAGE_PLATFORMS[0]
            stage = root / "stage"
            (stage / "lib").mkdir(parents=True)
            (stage / "lib" / package.lite_library_name(platform)).write_text("library")
            path = root / package.archive_name("1.2.3", platform)
            with tarfile.open(path, "w:gz") as archive:
                archive.add(stage / "lib", arcname="lib")
            with self.assertRaisesRegex(ValueError, "antfly.h"):
                package.extract_lite_archive(root, "1.2.3", platform, root / "unpacked")

    def test_server_executable_is_rejected(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            platform = package.PACKAGE_PLATFORMS[0]
            stage = root / "stage"
            (stage / "lib").mkdir(parents=True)
            (stage / "include").mkdir()
            (stage / "LICENSES").mkdir()
            (stage / "scripts").mkdir()
            for name in package.SOURCE_LICENSE_FILES:
                shutil.copy2(ROOT / "scripts" / name, stage / "scripts" / name)
            for name in (
                "antfly",
                "antfly-lite",
                "antfly-inference",
                "antfly-inference-worker",
                "include/antfly.h",
                "THIRD_PARTY_NOTICES.md",
            ):
                (stage / name).write_text("fixture")
            (stage / "lib" / package.lite_library_name(platform)).write_text("fixture")
            (stage / "LICENSE").write_bytes(
                (ROOT / "LICENSES/Apache-2.0.txt").read_bytes()
            )
            (stage / "LICENSES/Apache-2.0.txt").write_bytes(
                (ROOT / "LICENSES/Apache-2.0.txt").read_bytes()
            )
            archive_path = root / package.archive_name("1.2.3", platform)
            with tarfile.open(archive_path, "w:gz") as archive:
                for item in stage.iterdir():
                    archive.add(item, arcname=item.name)
            with self.assertRaisesRegex(ValueError, "CLI artifacts"):
                package.extract_lite_archive(root, "1.2.3", platform, root / "extract")


if __name__ == "__main__":
    unittest.main()
