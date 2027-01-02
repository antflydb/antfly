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

"""Exercise disposable-volume lifecycle and failure cleanup."""

import errno
import json
import os
import plistlib
import stat
from contextlib import contextmanager, nullcontext
from pathlib import Path
from subprocess import CalledProcessError, CompletedProcess, TimeoutExpired
from types import SimpleNamespace

import encrypted_volumes as volumes
import pytest


@pytest.mark.parametrize("name", ["replication-migration", "replica-takeover"])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "shared-device",
        "still-mounted",
        "controller-absent",
        "controller-replaced",
        "controller-replaced-after-recovery",
        "wrong-device",
        "missing",
        "twice",
    ],
)
def test_migration_disks_preserve_the_controller(monkeypatch, name, fault):
    state = dict(
        controller=True,
        work=True,
        inode=2,
        data_dev=1 if fault == "shared-device" else 2,
    )
    control = SimpleNamespace(
        is_mount=lambda: state["controller"],
        stat=lambda: SimpleNamespace(st_dev=1, st_ino=state["inode"]),
    )
    data = SimpleNamespace(
        is_mount=lambda: state["work"],
        stat=lambda: SimpleNamespace(st_dev=state["data_dev"], st_ino=2),
    )

    @contextmanager
    def offline():
        state["work"] = fault == "still-mounted"
        state["controller"] = fault != "controller-absent"
        yield
        # A legitimate cold reattach can assign a different device number.
        state["work"] = True
        state["data_dev"] = 1 if fault == "wrong-device" else 3

    @contextmanager
    def disk(label, *, size_gib):
        if (label, size_gib) == ("migration-control", 1):
            yield control, None
        elif (label, size_gib) == (name, 8):
            yield data, offline
        else:
            pytest.fail("unexpected migration disk")

    monkeypatch.setattr(volumes, "encrypted_disk", disk)
    with (
        pytest.raises(AssertionError) if fault else nullcontext(),
        volumes.migration_disks(name) as (controller, work, cold_reopen),
    ):
        if controller is not control or work is not data:
            pytest.fail("incorrect disk role")
        if fault != "missing":
            with cold_reopen():
                if fault == "controller-replaced":
                    state["inode"] += 1
            if fault == "twice":
                with cold_reopen():
                    pass
            if fault == "controller-replaced-after-recovery":
                state["inode"] += 1


@pytest.mark.parametrize(
    "code, mounted, failures, expected_calls",
    [
        (errno.EBUSY, True, 2, 3),
        (errno.EBUSY, True, 5, 6),
        (errno.EBUSY, True, 8, 9),
        (errno.EBUSY, True, 10, 10),
        (errno.EBUSY, False, 1, 1),
        (errno.EPERM, True, 1, 1),
    ],
)
def test_apfs_detach_retries_only_transient_busy_mounts(
    monkeypatch, code, mounted, failures, expected_calls
):
    mount = SimpleNamespace(is_mount=lambda: mounted)
    calls = []
    waits = []
    monkeypatch.setattr(volumes.time, "sleep", waits.append)

    def disk(*args):
        calls.append(args)
        if len(calls) <= failures:
            raise CalledProcessError(code, args)

    if failures < expected_calls:
        volumes._detach_apfs(disk, mount)
    else:
        with pytest.raises(CalledProcessError) as error:
            volumes._detach_apfs(disk, mount)
        assert error.value.returncode == code
    assert calls == [("detach", mount)] * expected_calls
    assert len(waits) == expected_calls - 1


@pytest.fixture
def apfs(tmp_path, monkeypatch):
    root = tmp_path / "private"
    root.mkdir()
    mount = root / "data"
    image = root / "disk.sparseimage"
    hidden = root / "underlying"
    state = SimpleNamespace(
        root=root, mount=mount, image=image, events=[], fault=None, key=None
    )

    def run(args, *, input, capture_output, timeout, check):
        assert args[0] == "hdiutil" and capture_output and check and timeout > 0
        action = args[1]
        state.events.append(action)
        result = {}
        entities = [{"dev-entry": "/dev/disk1"}, {"mount-point": str(mount)}]
        if action == "create":
            assert args[args.index("-encryption") + 1] == "AES-256"
            assert "-stdinpass" in args and args[-1] == str(image)
            assert input and input.endswith(b"\0")
            state.key = input
            if state.fault == "before-create":
                raise CalledProcessError(1, args)
            image.touch()
            if state.fault == "during-create":
                raise TimeoutExpired(args, timeout)
        elif action == "isencrypted":
            result = {"encrypted": state.fault != "plain"}
        elif action == "attach":
            assert args[args.index("-mountpoint") + 1] == str(mount)
            assert args[-1] == str(image) and input == state.key
            assert not hidden.exists() and not any(mount.iterdir())
            if state.fault in ("unattached", "device-only"):
                raise CalledProcessError(1, args)
            # Hide the original directory and give the mounted root a new inode.
            mount.rename(hidden)
            mount.mkdir()
            if state.fault == "timeout":
                raise TimeoutExpired(args, timeout)
            if state.fault in ("foreign", "multiple", "unknown", "nonzero"):
                raise CalledProcessError(1, args)
            if state.fault == "wrong-output":
                entities.pop()
            result = {"system-entities": entities}
        elif action == "info":
            assert args[2:] == ["-plist"]
            if state.fault == "unknown":
                raise CalledProcessError(1, args)
            path = root / "other" if state.fault == "foreign" else image
            if state.fault == "device-only":
                entities.pop()
            if state.fault == "multiple":
                entities.append({"mount-point": str(root / "other")})
            entry = {"image-path": str(path), "system-entities": entities}
            result = {"images": [] if state.fault == "unattached" else [entry]}
        elif action == "detach":
            assert args[2:] == [str(mount)] and hidden.exists()
            if state.fault == "busy":
                raise CalledProcessError(errno.EBUSY, args)
            if state.fault == "mounted":
                raise CalledProcessError(errno.EPERM, args)
            mount.rmdir()
            hidden.rename(mount)
            if state.fault == "unmounted":
                raise CalledProcessError(errno.EPERM, args)
        else:
            pytest.fail(f"unexpected hdiutil operation {action}")
        return CompletedProcess(args, 0, stdout=plistlib.dumps(result))

    monkeypatch.setattr(volumes.tempfile, "mkdtemp", lambda **kw: root)
    monkeypatch.setattr(volumes.subprocess, "run", run)
    monkeypatch.setattr(
        Path, "is_mount", lambda path: path == mount and hidden.exists()
    )
    return state


def test_apfs_rechecks_encryption_on_reopen(apfs):
    with volumes._apfs_disk("data") as (mount, offline):
        assert mount.is_mount()
        with offline():
            assert not mount.is_mount()
        assert mount.is_mount()
    assert apfs.events == [
        "create",
        "isencrypted",
        "attach",
        "detach",
        "isencrypted",
        "attach",
        "detach",
    ]
    assert not apfs.root.exists()


def test_apfs_rejects_unencrypted_image(apfs):
    apfs.fault = "plain"
    with pytest.raises(RuntimeError, match="expected encrypted APFS"):
        with volumes._apfs_disk("data"):
            pytest.fail("unencrypted image was mounted")
    assert apfs.events == ["create", "isencrypted"]
    assert not apfs.root.exists()


@pytest.mark.parametrize(
    "fault, expected",
    [("before-create", CalledProcessError), ("during-create", TimeoutExpired)],
)
def test_apfs_preserves_partial_create(apfs, fault, expected):
    apfs.fault = fault
    with pytest.raises(expected):
        with volumes._apfs_disk("data"):
            pytest.fail("failed image creation")
    assert apfs.events == ["create"]
    assert apfs.image.exists() == apfs.root.exists() == (fault == "during-create")


@pytest.mark.parametrize("reopen", [False, True])
@pytest.mark.parametrize(
    "fault, expected",
    [
        ("nonzero", CalledProcessError),
        ("timeout", TimeoutExpired),
        ("wrong-output", RuntimeError),
    ],
)
def test_apfs_releases_owned_mount_after_failed_attach(apfs, reopen, fault, expected):
    if not reopen:
        apfs.fault = fault
    with pytest.raises(expected):
        with volumes._apfs_disk("data") as (_, offline):
            assert reopen
            with offline():
                apfs.fault = fault
    assert apfs.events[-3:] == ["attach", "info", "detach"]
    assert not apfs.root.exists()


def test_apfs_cleans_up_confirmed_unattached_image(apfs):
    apfs.fault = "unattached"
    with pytest.raises(CalledProcessError):
        with volumes._apfs_disk("data"):
            pytest.fail("missing mount")
    assert apfs.events[-2:] == ["attach", "info"]
    assert not apfs.root.exists()


@pytest.mark.parametrize("fault", ["foreign", "multiple", "device-only", "unknown"])
def test_apfs_refuses_ambiguous_partial_attachment(apfs, fault):
    apfs.fault = fault
    expected = CalledProcessError if fault == "unknown" else RuntimeError
    with pytest.raises(expected):
        with volumes._apfs_disk("data"):
            pytest.fail("unverified volume")
    assert apfs.events[-2:] == ["attach", "info"]
    assert apfs.image.is_file()


@pytest.mark.parametrize("offline_failure", [False, True])
@pytest.mark.parametrize("fault", ["mounted", "unmounted"])
def test_apfs_preserves_image_when_release_is_uncertain(apfs, fault, offline_failure):
    with pytest.raises(CalledProcessError):
        with volumes._apfs_disk("data") as (_, offline):
            apfs.fault = fault
            if offline_failure:
                with offline():
                    pytest.fail("unconfirmed release")
    assert apfs.events.count("detach") == 1
    assert apfs.mount.is_mount() == (fault == "mounted")
    assert apfs.image.is_file()


@pytest.mark.parametrize("replace", ["image", "mount"])
def test_apfs_rechecks_owner_before_detach_retry(apfs, monkeypatch, replace):
    def swap(_delay):
        path = getattr(apfs, replace)
        path.rename(apfs.root / "original")
        if replace == "image":
            path.touch()
        else:
            path.mkdir()

    monkeypatch.setattr(volumes.time, "sleep", swap)
    with pytest.raises(RuntimeError, match="unexpected"):
        with volumes._apfs_disk("data"):
            apfs.fault = "busy"
    assert apfs.events.count("detach") == 1
    assert apfs.image.is_file()


def test_apfs_rejects_writes_while_offline(apfs):
    with pytest.raises(RuntimeError, match="writes reached the unmounted directory"):
        with volumes._apfs_disk("data") as (mount, offline):
            with offline():
                (mount / "write").touch()
    assert apfs.events.count("attach") == 1
    assert (apfs.mount / "write").exists() and apfs.image.is_file()


class SimulatedDisk:
    def __init__(self, tmp_path, monkeypatch):
        self.size_gib = 4
        self.root = tmp_path / "private"
        self.root.mkdir()
        self.image = self.root / "disk.luks"
        self.mount = self.root / "data"
        self.opened = False
        self.mounted = False
        self.events = []
        self.fail_at = None
        self.key = None
        self.mapper = None
        self.wrong_key_status = 2
        self.header = {
            "segments": {"0": {"type": "crypt", "encryption": "aes-xts-plain64"}},
            "keyslots": {"0": {"type": "luks2", "key_size": 64}},
        }
        monkeypatch.setattr(volumes.tempfile, "mkdtemp", lambda **kw: self.root)
        monkeypatch.setattr(volumes, "_volume_command", self.command)
        monkeypatch.setattr(volumes, "_mapped_device", self.mapped_device)
        monkeypatch.setattr(
            Path, "is_mount", lambda path: self.mounted and path == self.mount
        )

    def mapped_device(self, mapper, image):
        assert image == self.image
        assert mapper == self.mapper
        return self.mount.stat().st_dev if self.opened else None

    def command(self, tool, *args, key=None, check=True):
        if tool == "cryptsetup":
            action = args[0]
            if action == "luksFormat":
                assert args[-1] == self.image and self.image.is_file()
                assert self.image.stat().st_size == self.size_gib * 1024**3
                assert args[args.index("--cipher") + 1] == "aes-xts-plain64"
                assert args[args.index("--key-size") + 1] == "512"
                self.key = key
            elif action == "luksDump":
                assert args[1:] == ("--dump-json-metadata", self.image)
                assert not self.opened
                self.events.append(action)
                return CompletedProcess(
                    args, 0, stdout=json.dumps(self.header).encode()
                )
            elif action == "open" and "--test-passphrase" in args:
                assert args[-1] == self.image and key != self.key and not check
                self.events.append("wrong-key")
                return CompletedProcess(args, self.wrong_key_status)
            elif action == "open":
                assert key == self.key and args[-2] == self.image
                self.mapper = Path("/dev/mapper") / args[-1]
                assert self.mapper.parent == Path("/dev/mapper")
                assert self.mapper.name.startswith("antfly-test-")
                assert not self.opened
                self.opened = True
            elif action == "close":
                assert self.opened and not self.mounted and args[-1] == self.mapper.name
                self.opened = False
            else:
                pytest.fail(f"unexpected cryptsetup action {action}")
        else:
            action = tool
            assert self.opened
            if action == "mkfs.ext4":
                assert args[-1] == self.mapper
            elif action == "mount":
                assert args[-2:] == (self.mapper, self.mount)
                self.mounted = True
            elif action == "umount":
                assert args[-1] == self.mount
                if self.fail_at != action:
                    self.mounted = False
            else:
                pytest.fail(f"unexpected tool {tool}")
        self.events.append(action)
        if self.fail_at == action:
            raise RuntimeError(f"fixture {action} failure")
        return CompletedProcess(args, 0)


@pytest.fixture
def disk(tmp_path, monkeypatch):
    return SimulatedDisk(tmp_path, monkeypatch)


def test_volume_command_reports_stderr_without_disclosing_stdin_key():
    key = b"test-volume-key"
    with pytest.raises(CalledProcessError) as result:
        volumes._volume_command(
            "sh",
            "-c",
            'read -r key; printf "%s" "$key"; printf "setup failed: %s" "$key" >&2; exit 1',
            key=key,
        )
    assert result.value.stdout == b"[redacted]"
    assert result.value.stderr == b"setup failed: [redacted]"
    assert result.value.__notes__ == ["setup failed: [redacted]"]


@pytest.mark.parametrize("size", [0, -1, True, 1.5])
def test_invalid_image_size(size):
    with pytest.raises(ValueError, match="volume size"):
        volumes.encrypted_disk("data", size_gib=size)


def test_large_sparse_image(disk, monkeypatch):
    monkeypatch.setattr(volumes, "volume_skip_reason", lambda: None)
    monkeypatch.setattr(volumes.sys, "platform", "linux")
    disk.size_gib = 16
    with volumes.encrypted_image("data", size_gib=disk.size_gib) as mount:
        assert mount.is_mount()


def test_loopback_detach_and_reopen(disk):
    with volumes._luks_disk("data") as (mount, offline):
        assert mount.is_mount()
        with offline():
            assert not mount.is_mount() and not disk.opened
        assert mount.is_mount()
    assert disk.events == [
        "luksFormat",
        "wrong-key",
        "luksDump",
        "open",
        "mkfs.ext4",
        "mount",
        "umount",
        "close",
        "luksDump",
        "open",
        "mount",
        "umount",
        "close",
    ]
    assert not disk.root.exists()


@pytest.mark.parametrize("action", ["luksFormat", "open", "mkfs.ext4", "mount"])
def test_failed_setup_releases_owned_resources(disk, action):
    disk.fail_at = action
    with (
        pytest.raises(RuntimeError, match=f"fixture {action} failure"),
        volumes._luks_disk("data"),
    ):
        pytest.fail("setup should have failed")
    assert not disk.mounted and not disk.opened and not disk.root.exists()


def test_busy_mount_preserves_image_and_mapping(disk):
    with (
        pytest.raises(RuntimeError, match="fixture umount failure"),
        volumes._luks_disk("data"),
    ):
        disk.fail_at = "umount"
    assert disk.mounted and disk.opened and disk.image.is_file()
    assert "close" not in disk.events


@pytest.mark.parametrize("status", [0, 1])
def test_wrong_key_requires_specific_refusal(disk, status):
    disk.wrong_key_status = status
    with (
        pytest.raises(RuntimeError, match="expected wrong LUKS key refusal"),
        volumes._luks_disk("data"),
    ):
        pytest.fail("unexpected key-check result")
    assert disk.events == ["luksFormat", "wrong-key"]
    assert not disk.root.exists()


def test_existing_mapper_is_left_alone(disk, monkeypatch):
    monkeypatch.setattr(volumes.os.path, "lexists", lambda path: True)
    with (
        pytest.raises(RuntimeError, match="mapper already exists"),
        volumes._luks_disk("data"),
    ):
        pytest.fail("existing mapper was accepted")
    assert disk.events == ["luksFormat", "wrong-key"]
    assert not disk.root.exists()


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("segments", "encryption", "aes-cbc-essiv:sha256"),
        ("segments", "type", "linear"),
        ("keyslots", "type", "other"),
        ("keyslots", "key_size", 32),
    ],
)
def test_wrong_luks_parameters_prevent_formatting(disk, section, field, value):
    disk.header[section]["0"][field] = value
    with (
        pytest.raises(RuntimeError, match="unexpected disposable LUKS2"),
        volumes._luks_disk("data"),
    ):
        pytest.fail("unexpected LUKS2 header accepted")
    assert "open" not in disk.events and "mkfs.ext4" not in disk.events
    assert not disk.root.exists()


def test_changed_header_prevents_remount(disk):
    with (
        pytest.raises(RuntimeError, match="unexpected disposable LUKS2"),
        volumes._luks_disk("data") as (_, offline),
    ):
        with offline():
            disk.header["segments"]["1"] = {"type": "linear"}
    assert disk.events.count("open") == 1
    assert not disk.opened and not disk.root.exists()


def test_non_device_cannot_be_formatted_or_closed(tmp_path):
    image = tmp_path / "image"
    image.touch()
    assert volumes._mapped_device(tmp_path / "missing", image) is None
    with pytest.raises(RuntimeError, match="refusing unexpected device"):
        volumes._mapped_device(image, image)


def test_mapper_identity_requires_own_single_backing_file(tmp_path, monkeypatch):
    mapper = tmp_path / "mapped"
    device = os.makedev(1, 2)
    block = SimpleNamespace(st_mode=stat.S_IFBLK, st_rdev=device)
    real_stat = Path.stat

    def stat_path(path, **kwargs):
        if path == mapper:
            return block
        return real_stat(path, **kwargs)

    monkeypatch.setattr(Path, "stat", stat_path)
    monkeypatch.setattr(volumes, "_SYS_DEV_BLOCK", tmp_path)
    slaves = tmp_path / "1:2" / "slaves"
    loop = slaves / "loop0" / "loop"
    loop.mkdir(parents=True)
    backing = loop / "backing_file"
    image = tmp_path / "image"
    image.touch()
    foreign = tmp_path / "other"
    foreign.touch()
    backing.write_text(str(foreign) + "\n")
    with pytest.raises(RuntimeError, match="refusing unexpected device"):
        volumes._mapped_device(mapper, image)
    backing.write_text(str(image) + "\n")
    assert volumes._mapped_device(mapper, image) == device
    (slaves / "other-device").mkdir()
    with pytest.raises(RuntimeError, match="refusing unexpected device"):
        volumes._mapped_device(mapper, image)


def test_disposable_volume_preserves_data_after_offline():
    with (
        pytest.raises(ValueError, match="caller failed"),
        volumes.encrypted_disk("roundtrip") as (mount, offline),
    ):
        (mount / "sentinel").write_bytes(b"recover this file")
        with offline():
            assert not (mount / "sentinel").exists()
        assert (mount / "sentinel").read_bytes() == b"recover this file"
        raise ValueError("caller failed")
    assert not mount.parent.exists()


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_owner_volume_checks_every_voter_and_keyring(tmp_path, monkeypatch, backend):
    from test_backup_restore import _assert_owner_device

    mount = tmp_path / "encrypted"
    mount.mkdir()
    monkeypatch.setattr(Path, "is_mount", lambda path: path == mount)
    outside = tmp_path / "other"
    outside.mkdir()
    escaped = mount / "escaped"
    escaped.symlink_to(outside, target_is_directory=True)
    roles = ["PRIMARY", "DATA", "DATA_SNAPSHOT", "WAL"]
    if backend == "quepaxa":
        roles.append("METADATA")
    keyrings = {}
    for role in roles:
        path = mount / role
        path.touch()
        keyrings[f"ANTFLY_{backend.upper()}_{role}_KEYRING"] = str(path)
    cluster = SimpleNamespace(
        backend=backend,
        root=mount,
        data_volumes=[mount, mount, mount],
        process_env=keyrings,
    )
    _assert_owner_device(mount, cluster)
    cluster.data_volumes[1] = escaped
    with pytest.raises(AssertionError):
        _assert_owner_device(mount, cluster)
    cluster.data_volumes[1] = mount
    for setting, path in keyrings.items():
        keyrings[setting] = str(escaped)
        with pytest.raises(AssertionError):
            _assert_owner_device(mount, cluster)
        keyrings[setting] = path
