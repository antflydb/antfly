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

"""Rebuild the SM89 GLiNER accurate Tensor Core artifact with pinned inputs."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import tarfile
import tempfile
import urllib.request

COMMIT = "ad7b2f5e84fcfa124cb02b91d5bd26d238c0459e"  # NVIDIA CUTLASS v3.9.2
ARCHIVE_SHA256 = "36429479df2ab1cd1c7981c2d34e786106326ccfefc8846f902f76151a65e112"
TREE_SHA256 = "992cc63a5ec8e51e391e638e88f1fe213a19eecedc23bc75d5cb5f5b8ddbb49c"
SYMBOLS = [
    "antfly_gliner_tf32x3_small_v1",
    "antfly_gliner_bf16x3_small_v1",
    "antfly_gliner_bf16x3_medium_v1",
    "antfly_gliner_bf16x3_large_v1",
]
NVCC_VERSION = "release 13.2, V13.2.78"
FLAGS = [
    "-cubin",
    "-O3",
    "-DNDEBUG",
    "-std=c++17",
    "--expt-relaxed-constexpr",
    "-arch=sm_89",
]


def compiler_identity(version):
    # Release and build identify the compiler; the banner's build timestamp
    # differs between toolkit packagings of the same build.
    return version.strip().splitlines()[-2:]


def normalize_cubin_path_hashes(image: bytes) -> bytes:
    """Clear only nvcc's build-path hashes in the ELF symbol strings."""
    if image[:6] != b"\x7fELF\x02\x01":
        raise ValueError("expected a little-endian ELF64 cubin")
    section_offset = struct.unpack_from("<Q", image, 40)[0]
    section_size, section_count = struct.unpack_from("<HH", image, 58)
    section_header = struct.Struct("<IIQQQQIIQQ")
    if (
        section_size != section_header.size
        or section_count == 0
        or section_offset + section_size * section_count > len(image)
    ):
        raise ValueError("invalid cubin section table")
    sections = [
        section_header.unpack_from(image, section_offset + index * section_size)
        for index in range(section_count)
    ]
    # ELF SHT_SYMTAB links to its SHT_STRTAB. Leave section names,
    # relocations, constants, and every other byte in the image intact.
    string_tables = sorted({section[6] for section in sections if section[1] == 2})
    if not string_tables:
        raise ValueError("missing cubin symbol table")
    normalized = bytearray(image)
    hashes = {}

    def normalize(match):
        original = match[2]
        canonical = hashes.setdefault(original, f"{len(hashes):08x}".encode())
        return match[1] + canonical

    for index in string_tables:
        if index >= section_count:
            raise ValueError("invalid cubin symbol strings")
        _, kind, _, _, offset, size, *_ = sections[index]
        if kind != 3 or offset + size > len(image):
            raise ValueError("invalid cubin symbol strings")
        normalized[offset : offset + size] = re.sub(
            rb"(_(?:INTERNAL|GLOBAL__N_)_)([0-9a-f]{8})(?=_\d+_)",
            normalize,
            image[offset : offset + size],
        )
    return bytes(normalized)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def tree_sha(root):
    result = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise RuntimeError("CUTLASS cache must not contain symlinks")
        if path.is_file():
            result.update(
                path.relative_to(root).as_posix().encode()
                + b"\0"
                + path.read_bytes()
                + b"\0"
            )
    return result.hexdigest()


def dependency(cache):
    target = cache / ("cutlass-" + COMMIT)
    if target.exists():
        if tree_sha(target) != TREE_SHA256:
            raise RuntimeError("CUTLASS cache checksum mismatch: " + str(target))
        return target
    with tempfile.TemporaryDirectory(prefix=".cutlass-", dir=cache) as temporary:
        temporary = Path(temporary)
        archive = temporary / "source.tar.gz"
        request = urllib.request.Request(
            "https://codeload.github.com/NVIDIA/cutlass/tar.gz/" + COMMIT,
            headers={"User-Agent": "Antfly-CUDA-artifact-builder"},
        )
        with (
            urllib.request.urlopen(request, timeout=120) as response,
            archive.open("wb") as output,
        ):
            shutil.copyfileobj(response, output)
        if sha(archive) != ARCHIVE_SHA256:
            raise RuntimeError("CUTLASS archive checksum mismatch")
        headers = temporary / "headers"
        headers.mkdir()
        with tarfile.open(archive) as source:
            for member in source:
                parts = Path(member.name).parts[1:]
                if (
                    not parts
                    or ".." in parts
                    or not (parts[0] == "include" or parts == ("LICENSE.txt",))
                ):
                    continue
                output = headers.joinpath(*parts)
                if member.isdir():
                    output.mkdir(parents=True, exist_ok=True)
                elif member.isfile():
                    output.parent.mkdir(parents=True, exist_ok=True)
                    output.write_bytes(source.extractfile(member).read())
        if tree_sha(headers) != TREE_SHA256:
            raise RuntimeError("CUTLASS extracted-header checksum mismatch")
        headers.rename(target)
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--write", action="store_true")
    choice.add_argument("--check", action="store_true")
    choice.add_argument("--check-source-policy", action="store_true")
    args = parser.parse_args()
    package = Path(__file__).resolve().parents[1]
    repository = package.parents[2]
    kernel_dir = package / "src/ops/cuda/kernels"
    sources = [
        kernel_dir / "gliner25_fast_f32.cu",
        kernel_dir / "gliner25_fast_f32_mma.cuh",
    ]
    artifact_dir = package / "src/ops/cuda/artifacts"
    output = artifact_dir / "gliner25_fast_f32_sm89.cubin"
    metadata = artifact_dir / "gliner25_fast_f32.json"
    license_file = artifact_dir / "gliner25_fast_f32_LICENSE.txt"
    if not all(path.is_file() for path in sources + [license_file]):
        raise RuntimeError("Missing GLiNER kernel source or CUTLASS license")
    if args.check_source_policy:
        record = json.loads(metadata.read_text())
        expected = {
            "abi_version": 1,
            "architecture": "sm_89",
            "global_scratch_bytes": 0,
            "cutlass_commit": COMMIT,
            "cutlass_archive_sha256": ARCHIVE_SHA256,
            "cutlass_tree_sha256": TREE_SHA256,
            "flags": FLAGS,
            "symbols": SYMBOLS,
            "source_sha256": {path.name: sha(path) for path in sources},
            "artifact_sha256": sha(output),
        }
        if NVCC_VERSION not in record.get("nvcc_version", ""):
            raise RuntimeError(
                "GLiNER metadata does not identify the pinned NVCC version"
            )
        if any(record.get(key) != value for key, value in expected.items()):
            raise RuntimeError("GLiNER source, artifact or metadata policy is stale")
        if (
            sha(license_file)
            != "42fec630f410aa308f70a51a89fadcd19586fa620f9831a32bee528a9a10000e"
        ):
            raise RuntimeError(
                "CUTLASS artifact license differs from the pinned source"
            )
        print("GLiNER accurate Tensor Core source policy passes")
        return
    cache = repository / ".zig-cache/cuda-deps"
    cache.mkdir(parents=True, exist_ok=True)
    headers = dependency(cache)
    if license_file.read_bytes() != (headers / "LICENSE.txt").read_bytes():
        raise RuntimeError("CUTLASS artifact license differs from the pinned source")
    nvcc = os.environ.get("NVCC") or str(
        Path(os.environ.get("CUDA_HOME", "/usr/local/cuda")) / "bin/nvcc"
    )
    version = subprocess.check_output([nvcc, "--version"], text=True).strip()
    if NVCC_VERSION not in version:
        raise RuntimeError(
            "CUDA 13.2.78 is required for deterministic artifact regeneration"
        )
    with tempfile.TemporaryDirectory(prefix=".gliner25-", dir=cache) as temporary:
        generated = Path(temporary) / "gliner25_fast_f32_sm89.cubin"
        subprocess.run(
            [
                nvcc,
                *FLAGS,
                "-I" + str(headers / "include"),
                str(sources[0]),
                "-o",
                str(generated),
            ],
            check=True,
        )
        cuobjdump = str(Path(nvcc).parent / "cuobjdump")
        symbols = subprocess.check_output(
            [cuobjdump, "--dump-elf-symbols", str(generated)], text=True
        )
        if any(symbol not in symbols for symbol in SYMBOLS):
            raise RuntimeError("Missing GLiNER CUDA entry point")
        record = {
            "abi_version": 1,
            "architecture": "sm_89",
            "precision": "FP32 storage and I/O; BF16x3 or TF32x3 arithmetic with FP32 accumulation",
            "global_scratch_bytes": 0,
            "cutlass_commit": COMMIT,
            "cutlass_archive_sha256": ARCHIVE_SHA256,
            "cutlass_tree_sha256": TREE_SHA256,
            "nvcc_version": version,
            "flags": FLAGS,
            "source_sha256": {path.name: sha(path) for path in sources},
            "artifact_sha256": sha(generated),
            "symbols": SYMBOLS,
        }
        record_bytes = (json.dumps(record, indent=2, sort_keys=True) + "\n").encode()
        if args.write:
            for path, data in (
                (output, generated.read_bytes()),
                (metadata, record_bytes),
            ):
                staged = path.with_name(path.name + ".tmp")
                staged.write_bytes(data)
                staged.replace(path)
            print("wrote", output)
        else:
            if not output.is_file() or not metadata.is_file():
                raise RuntimeError("GLiNER CUDA artifact is stale; rerun with --write")
            recorded = json.loads(metadata.read_text())
            shipped_image = output.read_bytes()
            rebuilt_image = generated.read_bytes()
            same_bytes = shipped_image == rebuilt_image
            if not same_bytes and normalize_cubin_path_hashes(
                shipped_image
            ) != normalize_cubin_path_hashes(rebuilt_image):
                raise RuntimeError("GLiNER CUDA artifact is stale; rerun with --write")
            record["artifact_sha256"] = sha(output)
            if compiler_identity(recorded.get("nvcc_version", "")) == compiler_identity(
                version
            ):
                record["nvcc_version"] = recorded["nvcc_version"]
            if recorded != record:
                raise RuntimeError("GLiNER CUDA metadata is stale; rerun with --write")
            print(
                "GLiNER accurate Tensor Core artifact is current"
                + (
                    ""
                    if same_bytes
                    else " (identical program; build-path symbol hashes differ)"
                )
            )


if __name__ == "__main__":
    main()
