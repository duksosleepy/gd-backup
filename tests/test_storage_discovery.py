import ctypes
from unittest.mock import AsyncMock, MagicMock

import pytest

import storage.discovery as discovery_mod
from storage.discovery import (
    DRIVE_FIXED,
    DRIVE_REMOTE,
    ERROR_NO_MORE_ITEMS,
    NO_ERROR,
    STORAGE_DEVICE_PROPERTY,
    STORAGE_DEVICE_SEEK_PENALTY_PROPERTY,
    StorageDiscoveryService,
    StorageWatcher,
    WindowsStorageDiscoverer,
    _DEVICE_SEEK_PENALTY_DESCRIPTOR,
    _NETRESOURCEW,
    _STORAGE_DEVICE_DESCRIPTOR,
    _STORAGE_PROPERTY_QUERY,
    is_valid_unc_path,
    normalize_unc_path,
)


def test_unc_helpers():
    assert normalize_unc_path(" //192.168.1.50/Backups/ ") == r"\\192.168.1.50\Backups"
    assert is_valid_unc_path(r"\\192.168.1.50\Backups") is True
    assert is_valid_unc_path(r"\\NAS\Share\Sub") is True
    assert is_valid_unc_path("C:\\Local") is False
    assert is_valid_unc_path(r"\\onlyserver") is False


def test_windows_discoverer_detects_usb_ssd_even_when_drive_fixed(monkeypatch):
    monkeypatch.setenv("SystemDrive", "C:")

    # Bitmask: C: (bit 2) and F: (bit 5)
    bitmask = (1 << 2) | (1 << 5)

    kernel32 = MagicMock()
    kernel32.GetLogicalDrives.return_value = bitmask

    def fake_drive_type(root_ptr):
        return DRIVE_FIXED

    kernel32.GetDriveTypeW.side_effect = fake_drive_type

    def fake_volume_info(root_ptr, vol_buf, vol_len, serial_ptr, max_comp, fs_flags, fs_buf, fs_len):
        root = root_ptr.value
        if root.startswith("C:"):
            vol_buf.value = "Windows"
            ctypes.cast(serial_ptr, ctypes.POINTER(ctypes.c_uint32))[0] = 0x11112222
            fs_buf.value = "NTFS"
        else:
            vol_buf.value = "Samsung_T7"
            ctypes.cast(serial_ptr, ctypes.POINTER(ctypes.c_uint32))[0] = 0xA4B291C0
            fs_buf.value = "exFAT"
        return 1

    kernel32.GetVolumeInformationW.side_effect = fake_volume_info

    def fake_disk_space(root_ptr, avail_ptr, total_ptr, free_ptr):
        ctypes.cast(total_ptr, ctypes.POINTER(ctypes.c_uint64))[0] = 1_000_000_000_000
        ctypes.cast(avail_ptr, ctypes.POINTER(ctypes.c_uint64))[0] = 500_000_000_000
        return 1

    kernel32.GetDiskFreeSpaceExW.side_effect = fake_disk_space

    handle_to_drive = {101: "C:", 102: "F:"}
    next_handle = iter([101, 102])
    kernel32.CreateFileW.side_effect = lambda *args: next(next_handle)
    kernel32.CloseHandle.return_value = 1

    def fake_device_io_control(handle, ioctl, in_buf_ptr, in_len, out_buf, out_len, bytes_ret_ptr, overlapped):
        query = ctypes.cast(in_buf_ptr, ctypes.POINTER(_STORAGE_PROPERTY_QUERY)).contents
        drive = handle_to_drive[handle]

        if query.PropertyId == STORAGE_DEVICE_PROPERTY:
            desc = _STORAGE_DEVICE_DESCRIPTOR()
            desc.Version = ctypes.sizeof(_STORAGE_DEVICE_DESCRIPTOR)
            desc.Size = ctypes.sizeof(_STORAGE_DEVICE_DESCRIPTOR)
            desc.BusType = 17 if drive == "C:" else 7  # 17=NVMe, 7=USB
            desc.RemovableMedia = 0 if drive == "C:" else 1
            raw = ctypes.string_at(ctypes.byref(desc), ctypes.sizeof(desc))
            ctypes.memmove(out_buf, raw, len(raw))
            ctypes.cast(bytes_ret_ptr, ctypes.POINTER(ctypes.c_uint32))[0] = len(raw)
            return 1

        if query.PropertyId == STORAGE_DEVICE_SEEK_PENALTY_PROPERTY:
            seek = _DEVICE_SEEK_PENALTY_DESCRIPTOR()
            seek.Version = ctypes.sizeof(_DEVICE_SEEK_PENALTY_DESCRIPTOR)
            seek.Size = ctypes.sizeof(_DEVICE_SEEK_PENALTY_DESCRIPTOR)
            seek.IncursSeekPenalty = 0  # False -> SSD
            raw = ctypes.string_at(ctypes.byref(seek), ctypes.sizeof(seek))
            ctypes.memmove(out_buf, raw, len(raw))
            ctypes.cast(bytes_ret_ptr, ctypes.POINTER(ctypes.c_uint32))[0] = len(raw)
            return 1

        return 0

    kernel32.DeviceIoControl.side_effect = fake_device_io_control

    discoverer = WindowsStorageDiscoverer(kernel32=kernel32, mpr=MagicMock())
    drives = discoverer.list_ssd_drives()

    assert len(drives) == 2
    # External USB SSD should sort before OS drive C:
    usb_ssd = drives[0]
    assert usb_ssd.drive_letter == "F:"
    assert usb_ssd.volume_label == "Samsung_T7"
    assert usb_ssd.volume_serial == "A4B2-91C0"
    assert usb_ssd.bus_type == "USB"
    assert usb_ssd.media_type == "SSD"
    assert usb_ssd.is_ssd is True
    assert usb_ssd.is_removable is True
    assert usb_ssd.is_system_drive is False
    assert usb_ssd.free_bytes == 500_000_000_000

    os_ssd = drives[1]
    assert os_ssd.drive_letter == "C:"
    assert os_ssd.bus_type == "NVMe"
    assert os_ssd.is_system_drive is True


def test_windows_discoverer_lists_mapped_and_wnet_shares(monkeypatch):
    # Z: (bit 25) is a mapped DRIVE_REMOTE drive
    bitmask = 1 << 25
    kernel32 = MagicMock()
    kernel32.GetLogicalDrives.return_value = bitmask
    kernel32.GetDriveTypeW.return_value = DRIVE_REMOTE

    mpr = MagicMock()

    def fake_wnet_get_conn(drive_ptr, buf, buf_len_ptr):
        buf.value = r"\\192.168.1.50\Backups"
        return NO_ERROR

    mpr.WNetGetConnectionW.side_effect = fake_wnet_get_conn

    # WNetOpenEnumW returns 1 remembered share on first call, none on connected
    scope_map = {}
    handle_counter = iter([201, 202])

    def fake_open_enum(scope, rtype, usage, res, handle_ptr):
        h = next(handle_counter)
        scope_map[h] = scope
        ctypes.cast(handle_ptr, ctypes.POINTER(ctypes.c_void_p))[0] = h
        return NO_ERROR

    mpr.WNetOpenEnumW.side_effect = fake_open_enum
    mpr.WNetCloseEnum.return_value = NO_ERROR

    emitted_handles = set()
    kept_structs = []

    def fake_enum_res(handle_ptr, count_ptr, buf, buf_size_ptr):
        h = handle_ptr.value if hasattr(handle_ptr, "value") else int(handle_ptr)
        if h in emitted_handles or scope_map.get(h) == 1:
            return ERROR_NO_MORE_ITEMS
        emitted_handles.add(h)
        nr = _NETRESOURCEW()
        nr.lpRemoteName = r"\\NAS\Media"
        nr.lpLocalName = None
        kept_structs.append(nr)
        ctypes.memmove(buf, ctypes.byref(nr), ctypes.sizeof(nr))
        ctypes.cast(count_ptr, ctypes.POINTER(ctypes.c_uint32))[0] = 1
        return NO_ERROR

    mpr.WNetEnumResourceW.side_effect = fake_enum_res

    monkeypatch.setattr(
        discovery_mod,
        "check_path_reachable",
        lambda path, timeout=2.0: (path.startswith(r"\\192.168.1.50"), None if path.startswith(r"\\192.168.1.50") else "Offline"),
    )

    discoverer = WindowsStorageDiscoverer(kernel32=kernel32, mpr=mpr)
    shares = discoverer.list_network_shares()

    assert len(shares) == 2
    assert shares[0].unc_path == r"\\192.168.1.50\Backups"
    assert shares[0].drive_letter == "Z:"
    assert shares[0].online is True
    assert shares[1].unc_path == r"\\NAS\Media"
    assert shares[1].online is False


def test_resolve_ssd_by_volume_serial_handles_letter_shift(tmp_path):
    fake_win = MagicMock()
    fake_win.is_available.return_value = True
    fake_win.list_ssd_drives.return_value = [
        discovery_mod.DetectedSSDDevice(
            id="ssd:A4B2-91C0",
            drive_letter="G:",
            root_path=str(tmp_path),
            volume_label="Samsung_T7",
            volume_serial="A4B2-91C0",
            bus_type="USB",
            media_type="SSD",
            is_ssd=True,
            is_removable=True,
            online=True,
        )
    ]

    service = StorageDiscoveryService(win_discoverer=fake_win)
    # Configured with old drive letter F:, but serial matches mounted G:
    resolved = service.resolve_ssd_root(volume_serial="a4b2-91c0", drive_letter="F:")
    assert resolved is not None
    assert resolved.drive_letter == "G:"
    assert resolved.root_path == str(tmp_path)


@pytest.mark.asyncio
async def test_storage_watcher_emits_on_inventory_change(monkeypatch):
    fake_win = MagicMock()
    fake_win.is_available.return_value = True
    fake_win.list_ssd_drives.return_value = []
    fake_win.list_network_shares.return_value = []

    service = StorageDiscoveryService(win_discoverer=fake_win)
    watcher = StorageWatcher(service)

    mock_emit = AsyncMock()
    import core.websocket as ws_mod
    monkeypatch.setattr(ws_mod.sio, "emit", mock_emit)

    await watcher.refresh_and_emit(force_emit=False)
    assert mock_emit.call_count == 1
    assert mock_emit.call_args[0][0] == "storage-devices-updated"

    # Second call with identical inventory should not re-emit unless force_emit=True
    await watcher.refresh_and_emit(force_emit=False)
    assert mock_emit.call_count == 1

    await watcher.refresh_and_emit(force_emit=True)
    assert mock_emit.call_count == 2
