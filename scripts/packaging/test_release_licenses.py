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

"""Exercise release assembly with fixture binaries and real product licenses."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from zig.tools import linux_executable_link, server_link_map

ROOT = Path(__file__).resolve().parents[2]


class ReleaseLicenseTests(unittest.TestCase):
    def test_linux_linker_paths_are_not_shell_quoted(self):
        cache = "/tmp/project cache"
        obj = "/work/user's sources/provider.o"
        args = ["ld.lld", "-o", cache + "/provisional", cache + "/crt.o", obj]
        self.assertEqual(
            linux_executable_link.linker_args(" ".join(args), [obj, cache]), args
        )

    def test_mapped_server_staging(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / "linked"
            binary.write_bytes(b"stripped")
            binary.chmod(0o755)
            staged, symbols, link_map = (
                root / "server",
                root / "symbols",
                root / "antfly.map",
            )
            command = [
                "bash",
                ROOT / "scripts/packaging/stage_server_symbols.sh",
                "x86_64-linux-musl",
                binary,
                staged,
                symbols,
                "true",
                link_map,
            ]
            raw = root / "raw"
            raw.write_text(
                "  10 10 4 16 /build/provider.a(owner.o):(.text..Lstorage.db.open)\n"
                "  14 14 8 16 /build/provider.a(owner.o):(.rodata.str1)\n"
            )
            server_link_map.save_map(
                binary, raw, link_map, server_link_map.elf_functions
            )
            subprocess.run(command, check=True)
            self.assertEqual(staged.read_bytes(), binary.read_bytes())
            self.assertFalse((symbols / "antfly").exists())
            lines = (symbols / "antfly.map").read_text().splitlines()
            self.assertEqual(lines[:-1], ["10 14 .Lstorage.db.open"])
            self.assertEqual(
                server_link_map.lookup(lines, 0x13), ".Lstorage.db.open + 0x3"
            )
            self.assertIsNone(server_link_map.lookup(lines, 0x14))
            for bad in (
                "",
                lines[0] + "\n",
                lines[0] + "\n# sha256 stale functions 1",
                lines[0] + "\n" + lines[1].replace("functions 1", "functions 2"),
                "10 14 main\n" + lines[1],
                "14 10 .Lstorage.db.open\n" + lines[1],
            ):
                link_map.write_text(bad)
                self.assertNotEqual(
                    subprocess.run(
                        command, check=False, capture_output=True
                    ).returncode,
                    0,
                )

    def test_macho_map_keeps_only_live_code(self):
        lines = [
            "# Sections:",
            "0x1000 0x100 __TEXT __text",
            "# Symbols:",
            "0x1000 0x000 [  2] _alias",
            "0x1000 0x020 [  2] l_storage.db.read",
            "0x1300 0x008 [  2] FDE for: l_storage.db.read",
            "# Dead Stripped Symbols:",
            "0x1020 0x004 [  3] _unused",
        ]
        self.assertEqual(
            list(server_link_map.macho_functions(lines)),
            [(0x1000, 32, "l_storage.db.read")],
        )

    @unittest.skipUnless(
        all(
            shutil.which(tool)
            for tool in ("zig", "llvm-strip", "llvm-nm", "llvm-dwarfdump")
        ),
        "Zig and LLVM tools required",
    )
    def test_staged_server_has_matching_symbols(self):
        cache = ROOT / "zig/.zig-cache"
        cache.mkdir(exist_ok=True)
        for target in ("aarch64-macos.15.0", "x86_64-linux-musl"):
            with (
                self.subTest(target=target),
                tempfile.TemporaryDirectory(dir=cache) as tmp,
            ):
                root = Path(tmp)
                source = root / "probe.zig"
                source.write_text(
                    'const std = @import("std");\n'
                    'noinline fn probeFrame() void { std.debug.print("probe", .{}); }\n'
                    "pub fn main() void { probeFrame(); }\n"
                )
                linked = root / "linked"
                subprocess.run(
                    [
                        "zig",
                        "build-exe",
                        "-O",
                        "fast",
                        "-fno-strip",
                        "-target",
                        target,
                        f"-femit-bin={linked}",
                        str(source),
                    ],
                    cwd=ROOT / "zig",
                    check=True,
                )
                staged = root / "antfly"
                symbols = root / "symbols"
                subprocess.run(
                    [
                        "bash",
                        ROOT / "scripts/packaging/stage_server_symbols.sh",
                        target,
                        linked,
                        staged,
                        symbols,
                        "true",
                    ],
                    check=True,
                )
                saved = symbols / "antfly"
                self.assertEqual(saved.read_bytes(), linked.read_bytes())
                self.assertIn(
                    b"probeFrame", subprocess.check_output(["llvm-nm", saved])
                )
                self.assertNotIn(
                    b"probeFrame", subprocess.check_output(["llvm-nm", staged])
                )
                digest = hashlib.sha256(staged.read_bytes()).hexdigest()
                self.assertEqual(
                    (symbols / "antfly.sha256").read_text(), f"{digest}  antfly\n"
                )
                if "macos" in target:
                    uuid = (symbols / "uuid.txt").read_text().strip()
                    for path in (staged, saved):
                        info = subprocess.check_output(
                            ["llvm-dwarfdump", "--uuid", path], text=True
                        )
                        self.assertEqual(uuid, info.split()[1])

    def test_archive_rejects_unstripped_products(self):
        for product in ("server", "embedded"):
            with self.subTest(product=product):
                result = subprocess.run(
                    [
                        "bash",
                        ROOT / "scripts/packaging/build_zig_release_archive.sh",
                        "--product",
                        product,
                        "--version",
                        "test",
                        "--target",
                        "aarch64-linux-gnu.2.28",
                        "--archive-name",
                        "test.tar.gz",
                        "--out-dir",
                        "out",
                        "--strip",
                        "false",
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 2)
                self.assertIn("require --strip true", result.stderr)

    def check_stripped_link(self, target, sdk=None):
        # A private function must be addressable in the map but absent from
        # the shipped symbol table. Exercise the same linker adapters as Zig.
        cache = ROOT / "zig/.zig-cache"
        cache.mkdir(exist_ok=True)
        tools = ROOT / "zig/tools"
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            root = Path(tmp)
            source = root / "storage.zig"
            source.write_text(
                "noinline fn read(arg: i32) i32 { return arg +% 1; }\n"
                "pub export fn main(argc: i32) i32 { return read(argc); }\n"
            )
            obj = root / "storage.o"
            linked = root / "linked"
            link_map = root / "antfly.map"
            subprocess.run(
                [
                    "zig",
                    "build-obj",
                    "-target",
                    target,
                    "-Ofast",
                    "-fstrip",
                    "-ffunction-sections",
                    "-lc",
                    "-fno-compiler-rt",
                    "-fno-ubsan-rt",
                    f"-femit-bin={obj}",
                    source,
                ],
                cwd=ROOT / "zig",
                check=True,
            )
            if sdk:
                link = [
                    tools / "native_executable_link.py",
                    "--arch",
                    "arm64",
                    "--deployment",
                    "15.0",
                    "--sdk",
                    sdk,
                    "--object",
                    obj,
                    "--output",
                    linked,
                    "--map",
                    link_map,
                ]
            else:
                link = [
                    tools / "linux_executable_link.py",
                    "zig",
                    target,
                    "fast",
                    linked,
                    link_map,
                    obj,
                ]
            subprocess.run([sys.executable, *link], cwd=ROOT / "zig", check=True)
            staged = root / "antfly"
            private = root / "private"
            subprocess.run(
                [
                    "bash",
                    ROOT / "scripts/packaging/stage_server_symbols.sh",
                    target,
                    linked,
                    staged,
                    private,
                    "true",
                    link_map,
                ],
                check=True,
            )
            self.assertEqual(linked.read_bytes(), staged.read_bytes())
            self.assertFalse((private / "antfly").exists())
            lines = (private / "antfly.map").read_text().splitlines()
            frame = next(line for line in lines if line.endswith("storage.read"))
            pc = int(frame.split()[0], 16)
            self.assertIn("storage.read + 0x0", server_link_map.lookup(lines, pc))
            names = subprocess.run(
                ["llvm-nm", "--defined-only", staged],
                text=True,
                capture_output=True,
                check=True,
            )
            self.assertNotIn("storage.read", names.stdout)

    @unittest.skipUnless(
        shutil.which("zig") and shutil.which("llvm-nm"), "Zig and LLVM required"
    )
    def test_stripped_elf_maps(self):
        for target in ("x86_64-linux-gnu.2.28", "aarch64-linux-gnu.2.28"):
            with self.subTest(target=target):
                self.check_stripped_link(target)

    @unittest.skipUnless(
        sys.platform == "darwin"
        and all(shutil.which(t) for t in ("zig", "xcrun", "llvm-dwarfdump", "llvm-nm")),
        "macOS SDK, Zig and LLVM required",
    )
    def test_stripped_macho_map(self):
        sdk = subprocess.check_output(["xcrun", "--show-sdk-path"], text=True).strip()
        self.check_stripped_link("aarch64-macos.15.0", sdk)

    def test_removed_cli_products_are_rejected_before_building(self):
        for product in ("lite", "inference"):
            with self.subTest(product=product):
                result = subprocess.run(
                    [
                        "bash",
                        str(ROOT / "scripts/packaging/build_zig_release_archive.sh"),
                        "--product",
                        product,
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 2)
                self.assertIn("invalid --product", result.stderr)

    def test_missing_macho_linker_fails_before_compilation(self):
        with tempfile.TemporaryDirectory() as directory:
            tools = Path(directory)
            for name, output in (("uname", "Linux"), ("llvm-config", str(tools))):
                command = tools / name
                command.write_text(f"#!/bin/sh\necho '{output}'\n")
                command.chmod(0o755)
            result = subprocess.run(
                [
                    "/bin/bash",
                    str(ROOT / "scripts/packaging/build_zig_release_archive.sh"),
                    "--version",
                    "test",
                    "--target",
                    "aarch64-macos.15.0",
                    "--archive-name",
                    "test.tar.gz",
                    "--out-dir",
                    str(tools / "out"),
                ],
                env={**os.environ, "PATH": str(tools)},
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 2)
            self.assertIn(
                "macOS cross builds require ld64.lld and llvm-nm", result.stderr
            )
            self.assertFalse((tools / "out").exists())

    def test_product_builds_and_archive_licenses(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in (
                "scripts/packaging/fixture_process.py",
                "scripts/packaging/create_reproducible_tar.py",
                "scripts/packaging/render_libantfly_pkgconfig.py",
                "zig/pkg/antfly-embedded/libantfly.pc.in",
                "scripts/packaging/embedded-release-README.md",
                "scripts/apache_engine_files.txt",
                "scripts/source_license_roots.json",
                "scripts/embedded_asset_licenses.json",
                "LICENSE",
                "LICENSES/Apache-2.0.txt",
                "LICENSES/Elastic-2.0.txt",
                "LICENSING.md",
                "THIRD_PARTY_NOTICES.md",
                "README.md",
            ):
                destination = root / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / name, destination)
            shutil.copytree(
                ROOT / "LICENSES/third-party", root / "LICENSES/third-party"
            )
            (root / "zig/tools").mkdir(parents=True)
            (root / "zig/pkg/inference").mkdir(parents=True)
            (root / "zig/build.zig").write_text('"server-link-map"')
            (root / "zig/tools/run_bounded_zig_build.py").write_text(
                "import json, os, sys\n"
                "from pathlib import Path\n"
                "sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts/packaging'))\n"
                "from fixture_process import run_fixture\n"
                "args = sys.argv[1:]\n"
                "assert args.count('-Dstrip=true') == 1 and '-Dstrip=false' not in args\n"
                "Path('build-args.json').write_text(json.dumps(args))\n"
                "prefix = Path(args[args.index('--prefix') + 1])\n"
                "if os.environ.get('RELEASE_CACHE_PROBE_ZIG'):\n"
                "    root = Path(__file__).resolve().parents[1]\n"
                "    entry = 'cache-embedded.build.zig' if '--build-file' in args else 'cache-server.build.zig'\n"
                "    options = [arg for arg in args if arg.startswith(('-Dtarget=', '-Doptimize='))]\n"
                "    built = run_fixture([os.environ['RELEASE_CACHE_PROBE_ZIG'], 'build', '--build-file', entry, '--summary', 'all', '--cache-dir', args[args.index('--cache-dir') + 1], *options], cwd=root, timeout=600)\n"
                "    Path('cache-summary.txt').write_text(built.stdout + built.stderr)\n"
                "    if built.returncode: raise RuntimeError(built.stdout + built.stderr)\n"
                "inference = Path.cwd().name == 'inference'\n"
                "library = 'lib/libantfly.dylib' if any(arg.startswith('-Dtarget=aarch64-macos') for arg in args) else 'lib/libantfly.so'\n"
                "names = (() if '--build-file' in args else ('bin/antfly',)) + (library, 'include/antfly.h')\n"
                "if '-Dapple-providers=true' in args: names += ('lib/libantfly-apple.dylib',)\n"
                "for name in names:\n"
                "    path = prefix / name\n"
                "    path.parent.mkdir(parents=True, exist_ok=True)\n"
                "    path.write_text('fixture artifact\\n')\n"
                "    path.chmod(0o755)\n"
                "if '-Dserver-link-map=true' in args:\n"
                "    import hashlib\n"
                "    digest = hashlib.sha256((prefix / 'bin/antfly').read_bytes()).hexdigest()\n"
                "    (prefix / 'antfly.map').write_text(f'10 20 .Lstorage.db.open\\n# sha256 {digest} functions 1\\n')\n"
            )
            probe_zig = os.environ.get("RELEASE_CACHE_PROBE_ZIG")
            if probe_zig:
                # Both product entrypoints compile the same provider, as in
                # the real graph. Give it a real compiler/cache, not a marker.
                # The first cold Zig build also compiles its build runner; give
                # that tool bootstrap a bounded ten minutes on shared CI CPUs.
                for entry in ("cache-server.build.zig", "cache-embedded.build.zig"):
                    (root / "zig" / entry).write_text(
                        'pub const build = @import("cache-support.zig").build;\n'
                    )
                (root / "zig/cache-support.zig").write_text("""
const std = @import("std");
pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const provider = b.addLibrary(.{ .name = "release-cache-probe", .linkage = .static, .root_module = b.createModule(.{ .root_source_file = b.path("cache-provider.zig"), .target = target, .optimize = optimize }), .use_llvm = true });
    b.installArtifact(provider);
}
""")
                (root / "zig/cache-provider.zig").write_text(
                    "export fn cache_probe() c_int { return 42; }\n"
                )
            completions = root / "scripts/completions.sh"
            completions.write_text(
                '#!/bin/sh\nrm -rf "$1"\nmkdir -p "$1"\n'
                'for shell in bash zsh fish; do echo fixture > "$1/antfly.$shell"; done\n'
            )
            completions.chmod(0o755)
            tools = root / "tools"
            llvm = root / "llvm/bin"
            tools.mkdir()
            llvm.mkdir(parents=True)
            for name, script in {
                "uname": "#!/bin/sh\necho Linux\n",
                "llvm-config": f"#!/bin/sh\necho '{llvm}'\n",
                "llvm-dwarfdump": "#!/bin/sh\necho 'UUID: fixture'\n",
            }.items():
                command = tools / name
                command.write_text(script)
                command.chmod(0o755)
            for name in ("ld64.lld", "llvm-nm"):
                command = llvm / name
                command.write_text("#!/bin/sh\nexit 0\n")
                command.chmod(0o755)
            policy = json.loads((ROOT / "scripts/release/platforms.json").read_text())
            optimize = {
                entry["zig_target"]: entry["optimize"] for entry in policy["platforms"]
            }
            darwin_target = next(
                entry["zig_target"]
                for entry in policy["platforms"]
                if entry["archive_os"] == "Darwin"
            )
            compile_failed = False
            compiled_targets = set()
            for product, target, steps, license_name, apple_enabled in (
                (
                    "embedded",
                    darwin_target,
                    ["libantfly"],
                    "LICENSES/Apache-2.0.txt",
                    False,
                ),
                (
                    "server",
                    darwin_target,
                    ["antfly", "libantfly"],
                    "LICENSE",
                    False,
                ),
                (
                    "server",
                    darwin_target,
                    ["antfly", "libantfly"],
                    "LICENSE",
                    False,
                ),
                (
                    "server",
                    "aarch64-linux-musl",
                    ["antfly", "libantfly"],
                    "LICENSE",
                    False,
                ),
                (
                    "embedded",
                    darwin_target,
                    ["libantfly"],
                    "LICENSES/Apache-2.0.txt",
                    True,
                ),
                (
                    "server",
                    darwin_target,
                    ["antfly", "libantfly"],
                    "LICENSE",
                    True,
                ),
            ):
                if compile_failed:
                    break  # Later cases require this first provider/cache to exist.
                with self.subTest(product=product, target=target):
                    mapped = product == "server" and (
                        apple_enabled or "linux" in target
                    )
                    built = subprocess.run(
                        [
                            "bash",
                            str(
                                ROOT / "scripts/packaging/build_zig_release_archive.sh"
                            ),
                            "--source-root",
                            str(root),
                            "--product",
                            product,
                            "--version",
                            "test",
                            "--target",
                            target,
                            "--optimize",
                            optimize[target],
                            "--archive-name",
                            product + ".tar.gz",
                            "--out-dir",
                            str(root / "out"),
                            *([] if apple_enabled else ["--apple-providers", "false"]),
                        ],
                        env={
                            **os.environ,
                            "PATH": f"{tools}:{os.environ['PATH']}",
                            "RUNNER_TEMP": str(root / "build"),
                            "ANTFLY_RELEASE_SYMBOLS_DIR": str(root / "private")
                            if mapped
                            else "",
                            "SOURCE_DATE_EPOCH": "0",
                        },
                        check=False,
                        capture_output=True,
                        text=True,
                    )
                    compile_failed = built.returncode != 0
                    self.assertEqual(built.returncode, 0, built.stdout + built.stderr)
                    build_dir = root / (
                        "zig/pkg/inference" if product == "inference" else "zig"
                    )
                    args = json.loads((build_dir / "build-args.json").read_text())
                    self.assertEqual(
                        steps,
                        [
                            arg
                            for arg in args
                            if arg
                            in ("libantfly", "antfly", "grep", "grepaf", "antfly-grep")
                        ],
                    )
                    self.assertIn(
                        "-Dapple-providers=" + str(apple_enabled).lower(), args
                    )
                    self.assertFalse(
                        any(arg.startswith("-Dapple-ocr=") for arg in args)
                    )
                    self.assertEqual(mapped, "-Dserver-link-map=true" in args)
                    if mapped:
                        self.assertIn("-Dstrip=true", args)
                        self.assertTrue((root / "private/antfly.map").is_file())
                        self.assertFalse((root / "private/antfly").exists())
                    self.assertNotIn("--max-rss-cap", args)
                    project_cache = Path(args[args.index("--cache-dir") + 1])
                    self.assertEqual(project_cache, root / ".zig-cache/release")
                    # Product scratch is reset, but objects from earlier
                    # products and rebuilds must survive that cleanup.
                    marker = project_cache / "earlier-product-object"
                    if product != "embedded":
                        self.assertEqual(marker.read_text(), "keep compiled objects")
                    marker.write_text("keep compiled objects")
                    self.assertIn("--summary", args)
                    self.assertEqual(args[args.index("--summary") + 1], "all")
                    if probe_zig:
                        summary = (build_dir / "cache-summary.txt").read_text()
                        expected = "cached" if target in compiled_targets else "success"
                        self.assertRegex(
                            summary,
                            rf"compile lib release-cache-probe fast \S+ {expected}",
                        )
                    compiled_targets.add(target)
                    with tarfile.open(root / "out" / (product + ".tar.gz")) as archive:
                        self.assertNotIn("./antfly.map", archive.getnames())
                        self.assertNotIn("./grepaf", archive.getnames())
                        self.assertNotIn("./antfly-grep", archive.getnames())
                        self.assertFalse(
                            any("stale-product" in name for name in archive.getnames())
                        )
                        self.assertEqual(
                            (ROOT / license_name).read_bytes(),
                            archive.extractfile("./LICENSE").read(),
                        )
                        for name in (
                            "./LICENSES/Apache-2.0.txt",
                            "./THIRD_PARTY_NOTICES.md",
                        ):
                            self.assertIn(name, archive.getnames())
                        for name in (
                            "./scripts/apache_engine_files.txt",
                            "./scripts/embedded_asset_licenses.json",
                            "./lib/libantfly.dylib"
                            if target == darwin_target
                            else "./lib/libantfly.so",
                            "./lib/pkgconfig/libantfly.pc",
                            "./include/antfly.h",
                        ):
                            self.assertEqual(
                                product != "inference", name in archive.getnames()
                            )
                        if product != "inference":
                            pc = (
                                archive.extractfile("./lib/pkgconfig/libantfly.pc")
                                .read()
                                .decode()
                            )
                            self.assertIn("Version: test", pc)
                            self.assertIn("prefix=${pcfiledir}/../..", pc)
                        self.assertEqual(
                            False,
                            "./LICENSES/Elastic-2.0.txt" in archive.getnames(),
                        )
                        self.assertEqual(
                            True,
                            "./LICENSING.md" in archive.getnames(),
                        )
                        bundled_notices = (
                            archive.extractfile("./THIRD_PARTY_NOTICES.md")
                            .read()
                            .decode()
                        )
                        for notice in (ROOT / "LICENSES/third-party").glob("*.txt"):
                            archived = archive.extractfile(
                                "./LICENSES/third-party/" + notice.name
                            ).read()
                            self.assertEqual(notice.read_bytes(), archived)
                            self.assertIn(
                                " ".join(notice.read_text().split()),
                                " ".join(bundled_notices.split()),
                            )
                        if product != "inference":
                            self.assertEqual(
                                (ROOT / "scripts/apache_engine_files.txt").read_bytes(),
                                archive.extractfile(
                                    "./scripts/apache_engine_files.txt"
                                ).read(),
                            )
                        self.assertEqual(
                            (ROOT / "LICENSES/Apache-2.0.txt").read_bytes(),
                            archive.extractfile("./LICENSES/Apache-2.0.txt").read(),
                        )
                        readme = archive.extractfile("./README.md").read().decode()
                        for label, linked_file in re.findall(
                            r"\[([^]]+)\]\((LICENSE[^)]+)\)", readme
                        ):
                            expected = (
                                "LICENSES/Elastic-2.0.txt"
                                if "ELv2" in label
                                else "LICENSES/Apache-2.0.txt"
                            )
                            self.assertEqual(expected, linked_file)
                            self.assertIn("./" + linked_file, archive.getnames())
                        self.assertEqual(
                            product == "server",
                            "./completions/antfly.bash" in archive.getnames(),
                        )
                        expected_binaries = (
                            {"./antfly"} if product == "server" else set()
                        )
                        self.assertEqual(
                            expected_binaries,
                            {
                                name
                                for name in archive.getnames()
                                if name
                                in {
                                    "./antfly",
                                    "./antfly-lite",
                                    "./antfly-inference",
                                    "./antfly-inference-worker",
                                }
                            },
                        )

                    scratch = root / "build" / f"antfly-zig-release-{product}-{target}"
                    for relative in (
                        "stage/stale-product",
                        "zig-out/lib/stale-product",
                    ):
                        stale = scratch / relative
                        stale.parent.mkdir(parents=True, exist_ok=True)
                        stale.write_text("must not enter the next archive")

    @unittest.skipUnless(shutil.which("zig"), "Zig compiler required")
    def test_product_entrypoints_reuse_compiled_provider(self):
        with patch.dict(os.environ, {"RELEASE_CACHE_PROBE_ZIG": shutil.which("zig")}):
            self.test_product_builds_and_archive_licenses()


if __name__ == "__main__":
    unittest.main()
