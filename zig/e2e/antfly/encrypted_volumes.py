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

"""Disposable encrypted filesystems for the opt-in recovery drills."""

import errno
import json
import os
import plistlib
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

import pytest

_SYS_DEV_BLOCK = Path("/sys/dev/block")


def volume_skip_reason():
    if os.environ.get("ANTFLY_QUALIFY_ENCRYPTED_VOLUMES") != "1":
        return "set ANTFLY_QUALIFY_ENCRYPTED_VOLUMES=1 to mount disposable volumes"
    if sys.platform == "darwin":
        return None if shutil.which("hdiutil") else "requires hdiutil"
    if sys.platform != "linux":
        return "requires macOS APFS or Linux LUKS2"
    for tool in ("cryptsetup", "mkfs.ext4", "mount", "umount"):
        if not shutil.which(tool):
            return f"Linux encrypted volumes require {tool}"
    for path in ("/dev/loop-control", "/dev/mapper/control"):
        if not os.access(path, os.R_OK | os.W_OK):
            return f"Linux encrypted volumes require access to {path}"
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("CapEff:") and int(line.split()[1], 16) & (1 << 21):
            return None
    return "mounting disposable LUKS2 volumes requires CAP_SYS_ADMIN"


def record_volume_evidence(
    request,
    *,
    archive_remount=False,
    verifier_remount=False,
    metadata_key_remount=False,
    migration_remount=False,
    checkpoint_remount=False,
    maintenance_capacity=False,
):
    """Report the filesystem used by this process's encrypted disk fixture."""
    profile = {"darwin": "apfs", "linux": "luks2-ext4"}[sys.platform]
    if (
        sum(
            (
                archive_remount,
                verifier_remount,
                metadata_key_remount,
                migration_remount,
                checkpoint_remount,
                maintenance_capacity,
            )
        )
        > 1
    ):
        raise ValueError("ambiguous volume recovery evidence")
    marker = "encrypted_checkpoint_volume"
    if archive_remount:
        marker = "encrypted_archive_destination_remount"
    elif verifier_remount:
        marker = "encrypted_standby_verifier_remount"
    elif metadata_key_remount:
        marker = "encrypted_standby_metadata_key_remount"
    elif migration_remount:
        marker = "encrypted_migration_remount"
    elif checkpoint_remount:
        marker = "encrypted_checkpoint_remount"
    elif maintenance_capacity:
        marker = "encrypted_maintenance_capacity"
    request.node.user_properties.append((marker, profile))


def encrypted_disk(name, *, size_gib=4):
    if type(size_gib) is not int or size_gib < 1:
        raise ValueError("expected a positive volume size in GiB")
    if not name or name in (".", "..") or Path(name).name != name:
        raise ValueError("expected a volume name")
    reason = volume_skip_reason()
    if reason:
        pytest.skip(reason)
    return (
        _apfs_disk(name, size_gib)
        if sys.platform == "darwin"
        else _luks_disk(name, size_gib)
    )


@contextmanager
def migration_disks(name):
    """Keep the operation slot mounted while the data volume goes offline."""
    with (
        encrypted_disk("migration-control", size_gib=1) as (controller, _),
        encrypted_disk(name, size_gib=8) as (work, offline),
    ):
        assert controller.is_mount() and work.is_mount()
        identity = controller.stat()
        assert identity.st_dev != work.stat().st_dev
        remounted = False

        def check_controller():
            assert controller.is_mount() and os.path.samestat(
                identity, controller.stat()
            )

        @contextmanager
        def cold_reopen():
            nonlocal remounted
            assert not remounted and work.is_mount()
            check_controller()
            with offline():
                assert not work.is_mount()
                check_controller()
                yield
                check_controller()
            # The data device number may change on reattach. The controller's
            # device and inode must remain stable through cold verification.
            assert work.is_mount() and identity.st_dev != work.stat().st_dev
            check_controller()
            remounted = True

        yield controller, work, cold_reopen
        check_controller()
        assert remounted, "migration did not recover across a volume remount"


@contextmanager
def encrypted_image(name, *, size_gib=4):
    with encrypted_disk(name, size_gib=size_gib) as (mount, _):
        yield mount


def _detach_apfs(disk, mount):
    # A recently stopped fixture may briefly hold the volume busy. Never
    # force an eject or remove the backing image while it is still mounted.
    for delay in (0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 32.0):
        try:
            disk("detach", mount)
            return
        except subprocess.CalledProcessError as exc:
            if exc.returncode != errno.EBUSY or not mount.is_mount():
                raise
            time.sleep(delay)
    disk("detach", mount)


def _apfs_mounts(entry):
    return [
        entity["mount-point"]
        for entity in entry["system-entities"]
        if entity.get("mount-point")
    ]


def _apfs_attached(disk, image, mount):
    """Reconcile a failed attach without detaching an unrelated volume."""
    matches = []
    images = plistlib.loads(disk("info", "-plist"))["images"]
    if not isinstance(images, list):
        raise RuntimeError(f"cannot confirm APFS attachment for {image}")
    for entry in images:
        points = _apfs_mounts(entry)
        if entry["image-path"] == str(image):
            matches.append(points)
        elif str(mount) in points:
            raise RuntimeError(f"unexpected APFS image mounted at {mount}")
    if not matches and not mount.is_mount():
        return False
    if matches == [[str(mount)]] and mount.is_mount():
        return True
    # An attached device without a mountpoint still needs its backing file.
    raise RuntimeError(f"cannot confirm APFS attachment for {image}")


@contextmanager
def _apfs_disk(name, size_gib=4):
    # Keep mountpoints out of pytest's recursive tmp_path cleanup. A failed
    # detach leaves the image and mount available for operator inspection.
    root = Path(tempfile.mkdtemp(prefix="antfly-af-", dir="/private/tmp"))
    mount = root / name
    image = root / "disk.sparseimage"
    mount.mkdir()
    directory = mount.lstat()
    backing = None
    mounted = None
    released = False
    secret = secrets.token_hex(32).encode() + b"\0"

    def disk(*args, password=None):
        return subprocess.run(
            ["hdiutil", *map(str, args)],
            input=password,
            capture_output=True,
            timeout=90,
            check=True,
        ).stdout

    def check_image():
        current = image.lstat()
        if (
            backing is None
            or not stat.S_ISREG(current.st_mode)
            or current.st_nlink != 1
            or not os.path.samestat(backing, current)
        ):
            raise RuntimeError(f"unexpected APFS backing image at {image}")

    def check_directory():
        if mount.is_mount() or not os.path.samestat(directory, mount.lstat()):
            raise RuntimeError(f"expected the original unmounted directory at {mount}")
        if any(mount.iterdir()):
            raise RuntimeError(f"writes reached the unmounted directory at {mount}")

    def mounted_root():
        current = mount.lstat()
        if not mount.is_mount() or not stat.S_ISDIR(current.st_mode):
            raise RuntimeError(f"expected mounted APFS volume at {mount}")
        return current

    def attach():
        nonlocal mounted, released
        check_directory()
        check_image()
        if (
            plistlib.loads(disk("isencrypted", "-plist", image))["encrypted"]
            is not True
        ):
            raise RuntimeError(f"expected encrypted APFS image at {image}")
        released = False
        try:
            result = disk(
                "attach",
                "-plist",
                "-nobrowse",
                "-noautoopen",
                "-mountpoint",
                mount,
                "-stdinpass",
                image,
                password=secret,
            )
            if _apfs_mounts(plistlib.loads(result)) != [str(mount)]:
                raise RuntimeError(f"unexpected APFS attachment for {image}")
        except BaseException:
            # hdiutil may have attached the device before returning an error.
            check_image()
            if _apfs_attached(disk, image, mount):
                mounted = mounted_root()
            else:
                released = True
            raise
        check_image()
        mounted = mounted_root()

    def detach():
        nonlocal mounted, released
        # Consume the pin once. If detach itself fails, even after unmounting,
        # do not retry in outer cleanup or unlink the possibly attached image.
        owner, mounted = mounted, None

        def detach_owned(*args):
            check_image()
            if owner is None or not os.path.samestat(owner, mounted_root()):
                raise RuntimeError(f"refusing to detach unexpected volume at {mount}")
            return disk(*args)

        _detach_apfs(detach_owned, mount)
        check_directory()
        check_image()
        released = True

    @contextmanager
    def offline():
        detach()
        try:
            yield
        finally:
            attach()

    try:
        disk(
            "create",
            "-quiet",
            "-type",
            "SPARSE",
            "-size",
            f"{size_gib}g",
            "-fs",
            "APFS",
            "-encryption",
            "AES-256",
            "-volname",
            name,
            "-stdinpass",
            image,
            password=secret,
        )
        backing = image.lstat()
        released = True
        attach()
        yield mount, offline
    finally:
        if mounted is not None:
            detach()
        if released or (backing is None and not os.path.lexists(image)):
            check_directory()
            if backing is not None:
                check_image()
            mount.rmdir()
            if backing is not None:
                image.unlink()
            root.rmdir()


def _mapped_device(mapper, image):
    """Verify the sole underlying loop device is backed by our private file."""
    try:
        device = mapper.stat()
    except FileNotFoundError:
        if mapper.is_symlink():
            raise RuntimeError(f"unexpected dangling mapper link at {mapper}")
        return None
    if stat.S_ISBLK(device.st_mode):
        number = f"{os.major(device.st_rdev)}:{os.minor(device.st_rdev)}"
        slaves = list((_SYS_DEV_BLOCK / number / "slaves").iterdir())
        if len(slaves) == 1:
            backing = slaves[0] / "loop" / "backing_file"
            if backing.is_file() and image.samefile(backing.read_text().rstrip("\n")):
                return device.st_rdev
    raise RuntimeError(f"refusing unexpected device at {mapper} for {image}")


def _volume_command(*args, key=None, check=True):
    try:
        return subprocess.run(
            list(map(str, args)),
            input=key,
            capture_output=True,
            check=check,
            timeout=90,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        if key:
            if exc.stdout:
                exc.stdout = exc.stdout.replace(key, b"[redacted]")
            if exc.stderr:
                exc.stderr = exc.stderr.replace(key, b"[redacted]")
        if exc.stderr:
            exc.add_note(exc.stderr[-4000:].decode(errors="replace"))
        raise


@contextmanager
def _luks_disk(name, size_gib=4):
    # Keep images outside pytest cleanup and the caller's redirected TMPDIR.
    root = Path(tempfile.mkdtemp(prefix="antfly-luks-", dir="/tmp"))
    image = root / "disk.luks"
    mount = root / name
    mapper = Path("/dev/mapper") / ("antfly-test-" + secrets.token_hex(16))
    key = secrets.token_hex(32).encode()
    attempted_open = False

    def open_mapping():
        nonlocal attempted_open
        if os.path.lexists(mapper):
            raise RuntimeError(f"mapper already exists: {mapper}")
        # Check the actual header on every open, including after reattachment.
        # The disposable image has one data segment and one 512-bit XTS key.
        header = json.loads(
            _volume_command(
                "cryptsetup", "luksDump", "--dump-json-metadata", image
            ).stdout
        )
        segments = header["segments"]
        slots = header["keyslots"]
        if (
            segments.keys() != {"0"}
            or segments["0"].get("type") != "crypt"
            or segments["0"].get("encryption") != "aes-xts-plain64"
            or slots.keys() != {"0"}
            or slots["0"].get("type") != "luks2"
            or slots["0"].get("key_size") != 64
        ):
            raise RuntimeError("unexpected disposable LUKS2 encryption parameters")
        # cryptsetup creates and autoclears the loop device for a regular file.
        attempted_open = True
        _volume_command(
            "cryptsetup",
            "open",
            "--type",
            "luks2",
            # Keep this disposable key in the dm-crypt target. A container
            # can own its mapping without access to kernel keyring syscalls.
            "--disable-keyring",
            "--key-file",
            "-",
            image,
            mapper.name,
            key=key,
        )
        if _mapped_device(mapper, image) is None:
            raise RuntimeError(f"mapping did not appear: {mapper}")

    def mount_volume():
        _volume_command("mount", "-t", "ext4", "-o", "nodev,nosuid", mapper, mount)
        if not mount.is_mount() or mount.stat().st_dev != _mapped_device(mapper, image):
            raise RuntimeError(f"unexpected mounted filesystem at {mount}")

    def detach():
        nonlocal attempted_open
        # Also recover an open/mount that took effect before the process failed.
        device = _mapped_device(mapper, image) if attempted_open else None
        if mount.is_mount():
            if device != mount.stat().st_dev:
                raise RuntimeError(f"refusing to unmount unexpected device at {mount}")
            _volume_command("umount", mount)
        if device is not None:
            _volume_command("cryptsetup", "close", mapper.name)
        attempted_open = False

    @contextmanager
    def offline():
        detach()
        if mount.is_mount() or any(mount.iterdir()):
            raise RuntimeError(f"expected an empty, unmounted directory at {mount}")
        try:
            yield
        finally:
            if any(mount.iterdir()):
                raise RuntimeError(f"writes reached the unmounted directory at {mount}")
            open_mapping()
            mount_volume()

    try:
        mount.mkdir(mode=0o700)
        with image.open("xb") as out:
            out.truncate(size_gib * 1024**3)
        # Only this freshly created regular file may be passed to luksFormat.
        # The disposable key has 256 bits of entropy. Fix work per volume so a
        # six-volume drill does not calibrate or compete for a large Argon2 heap.
        _volume_command(
            "cryptsetup",
            "luksFormat",
            "--type",
            "luks2",
            "--batch-mode",
            "--cipher",
            "aes-xts-plain64",
            "--key-size",
            "512",
            "--pbkdf",
            "pbkdf2",
            "--pbkdf-force-iterations",
            "200000",
            "--key-file",
            "-",
            image,
            key=key,
        )
        denied = _volume_command(
            "cryptsetup",
            "open",
            "--type",
            "luks2",
            "--test-passphrase",
            "--key-file",
            "-",
            image,
            key=secrets.token_hex(32).encode(),
            check=False,
        )
        if denied.returncode != 2:
            raise RuntimeError(
                f"expected wrong LUKS key refusal, got {denied.returncode}"
            )
        open_mapping()
        _volume_command("mkfs.ext4", "-q", mapper)
        mount_volume()
        yield mount, offline
    finally:
        # Preserve the backing file if releasing the mount or mapping fails.
        detach()
        if mount.exists():
            mount.rmdir()
        image.unlink(missing_ok=True)
        root.rmdir()
