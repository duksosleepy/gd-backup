from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
import ctypes
from ctypes import wintypes
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import platform
import re
import sys
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

# Windows Drive Type constants (GetDriveTypeW)
DRIVE_UNKNOWN = 0
DRIVE_NO_ROOT_DIR = 1
DRIVE_REMOVABLE = 2
DRIVE_FIXED = 3
DRIVE_REMOTE = 4
DRIVE_CDROM = 5
DRIVE_RAMDISK = 6

# Windows Storage IOCTL constants
IOCTL_STORAGE_QUERY_PROPERTY = 0x002D1400
PROPERTY_STANDARD_QUERY = 0
STORAGE_DEVICE_PROPERTY = 0
STORAGE_DEVICE_SEEK_PENALTY_PROPERTY = 7

OPEN_EXISTING = 3
FILE_SHARE_READ = 0x00000001
FILE_SHARE_WRITE = 0x00000002
INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value

# Windows WNet constants (mpr.dll)
RESOURCE_CONNECTED = 0x00000001
RESOURCE_REMEMBERED = 0x00000003
RESOURCETYPE_DISK = 0x00000001
RESOURCEUSAGE_CONNECTABLE = 0x00000001
NO_ERROR = 0
ERROR_NO_MORE_ITEMS = 259
ERROR_MORE_DATA = 234

BUS_TYPE_MAP: Dict[int, str] = {
    0: "Unknown",
    1: "SCSI",
    2: "ATAPI",
    3: "ATA",
    4: "IEEE1394",
    5: "SSA",
    6: "FibreChannel",
    7: "USB",
    8: "RAID",
    9: "iSCSI",
    10: "SAS",
    11: "SATA",
    12: "SD",
    13: "MMC",
    14: "Virtual",
    15: "FileBackedVirtual",
    16: "Spaces",
    17: "NVMe",
    18: "SCM",
    19: "UFS",
}

UNC_PATH_PATTERN = re.compile(r"^\\\\[^\\/:*?\"<>|]+\\[^\\/:*?\"<>|]+(?:\\.*)?$")


class DetectedSSDDevice(BaseModel):
    """Represents a local or plugged-in SSD / storage drive discovered via Windows API."""

    id: str
    drive_letter: str
    root_path: str
    volume_label: str = ""
    volume_serial: str = ""
    filesystem: str = ""
    bus_type: str = "Unknown"
    media_type: str = "Unknown"
    is_removable: bool = False
    is_system_drive: bool = False
    is_ssd: bool = False
    total_bytes: int = 0
    free_bytes: int = 0
    online: bool = True


class DetectedNetworkShare(BaseModel):
    """Represents a Windows LAN / SMB shared folder discovered via Windows API."""

    id: str
    unc_path: str
    drive_letter: Optional[str] = None
    server_name: str = ""
    share_name: str = ""
    source_kind: Literal["connected", "remembered", "mapped", "configured"] = "connected"
    online: bool = False
    error: Optional[str] = None


class ConfiguredS3Destination(BaseModel):
    """Represents an S3 destination configured in jobs.yml."""

    id: str
    job_id: str
    job_name: str
    destination_id: str
    name: str
    bucket: str
    prefix: str = ""
    region: Optional[str] = None
    endpoint_url: Optional[str] = None
    storage_class: Optional[str] = None
    enabled: bool = True


class StorageInventoryResponse(BaseModel):
    """Full storage inventory returned by discovery API and WebSocket events."""

    platform: str
    is_windows: bool
    ssd_drives: List[DetectedSSDDevice] = Field(default_factory=list)
    network_shares: List[DetectedNetworkShare] = Field(default_factory=list)
    s3_destinations: List[ConfiguredS3Destination] = Field(default_factory=list)
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


def normalize_unc_path(path: str) -> str:
    """Normalize a Windows UNC path (e.g. '\\\\server\\share\\sub' without trailing slash)."""
    cleaned = path.strip().replace("/", "\\")
    if not cleaned.startswith("\\\\"):
        return cleaned
    parts = [p for p in cleaned.lstrip("\\").split("\\") if p]
    if not parts:
        return cleaned
    return "\\\\" + "\\".join(parts)


def split_unc_path(unc_path: str) -> Tuple[str, str]:
    """Return (server_name, share_name) from a UNC path like \\\\server\\share\\..."""
    normalized = normalize_unc_path(unc_path)
    parts = [p for p in normalized.lstrip("\\").split("\\") if p]
    server = parts[0] if len(parts) >= 1 else ""
    share = parts[1] if len(parts) >= 2 else ""
    return server, share


def is_valid_unc_path(unc_path: str) -> bool:
    """Validate basic Windows UNC path format (\\\\host\\share)."""
    return bool(UNC_PATH_PATTERN.match(normalize_unc_path(unc_path)))


def _probe_path_exists_sync(path_str: str) -> bool:
    """Blocking check whether a local or UNC directory is reachable."""
    try:
        return os.path.exists(path_str)
    except OSError:
        return False


def check_path_reachable(path_str: str, timeout: float = 2.5) -> Tuple[bool, Optional[str]]:
    """Probe path reachability in a bounded-timeout worker thread.

    Prevents dead SMB/UNC paths on Windows from blocking the FastAPI event loop.
    """
    executor = ThreadPoolExecutor(max_workers=1)
    future = executor.submit(_probe_path_exists_sync, path_str)
    try:
        exists = future.result(timeout=timeout)
        if not exists:
            return False, f"Path not reachable: {path_str}"
        return True, None
    except FuturesTimeoutError:
        return False, f"Timed out after {timeout:.1f}s probing {path_str}"
    except Exception as exc:
        return False, str(exc)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


# ---------------------------------------------------------------------------
# Windows ctypes structures (defined cleanly for win32; harmless on Linux)
# ---------------------------------------------------------------------------

class _STORAGE_PROPERTY_QUERY(ctypes.Structure):
    _fields_ = [
        ("PropertyId", ctypes.c_uint32),
        ("QueryType", ctypes.c_uint32),
        ("AdditionalParameters", ctypes.c_ubyte * 1),
    ]


class _STORAGE_DEVICE_DESCRIPTOR(ctypes.Structure):
    _fields_ = [
        ("Version", ctypes.c_uint32),
        ("Size", ctypes.c_uint32),
        ("DeviceType", ctypes.c_ubyte),
        ("DeviceTypeModifier", ctypes.c_ubyte),
        ("RemovableMedia", ctypes.c_ubyte),
        ("CommandQueueing", ctypes.c_ubyte),
        ("VendorIdOffset", ctypes.c_uint32),
        ("ProductIdOffset", ctypes.c_uint32),
        ("ProductRevisionOffset", ctypes.c_uint32),
        ("SerialNumberOffset", ctypes.c_uint32),
        ("BusType", ctypes.c_uint32),
        ("RawPropertiesLength", ctypes.c_uint32),
        ("RawDeviceProperties", ctypes.c_ubyte * 1),
    ]


class _DEVICE_SEEK_PENALTY_DESCRIPTOR(ctypes.Structure):
    _fields_ = [
        ("Version", ctypes.c_uint32),
        ("Size", ctypes.c_uint32),
        ("IncursSeekPenalty", ctypes.c_ubyte),
    ]


class _NETRESOURCEW(ctypes.Structure):
    _fields_ = [
        ("dwScope", ctypes.c_uint32),
        ("dwType", ctypes.c_uint32),
        ("dwDisplayType", ctypes.c_uint32),
        ("dwUsage", ctypes.c_uint32),
        ("lpLocalName", ctypes.c_wchar_p),
        ("lpRemoteName", ctypes.c_wchar_p),
        ("lpComment", ctypes.c_wchar_p),
        ("lpProvider", ctypes.c_wchar_p),
    ]


class WindowsStorageDiscoverer:
    """Discovers plugged SSDs and Windows LAN shares using native Win32 APIs via ctypes."""

    def __init__(self, kernel32: Any = None, mpr: Any = None) -> None:
        if kernel32 is None and sys.platform == "win32":
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        if mpr is None and sys.platform == "win32":
            mpr = ctypes.WinDLL("mpr", use_last_error=True)
        self._kernel32 = kernel32
        self._mpr = mpr

    def is_available(self) -> bool:
        return self._kernel32 is not None

    def get_drive_bitmask(self) -> int:
        if not self._kernel32:
            return 0
        try:
            return int(self._kernel32.GetLogicalDrives())
        except Exception as exc:
            logger.debug("GetLogicalDrives failed: %s", exc)
            return 0

    def _get_system_drive_letter(self) -> str:
        sys_drive = os.environ.get("SystemDrive") or os.environ.get("WINDIR", "C:\\Windows")[:2]
        return sys_drive.rstrip("\\").upper()

    def _get_drive_type(self, root_path: str) -> int:
        return int(self._kernel32.GetDriveTypeW(ctypes.c_wchar_p(root_path)))

    def _get_volume_info(self, root_path: str) -> Tuple[str, str, str]:
        vol_name_buf = ctypes.create_unicode_buffer(261)
        fs_name_buf = ctypes.create_unicode_buffer(261)
        serial = ctypes.c_uint32(0)
        max_comp = ctypes.c_uint32(0)
        fs_flags = ctypes.c_uint32(0)

        ok = self._kernel32.GetVolumeInformationW(
            ctypes.c_wchar_p(root_path),
            vol_name_buf,
            len(vol_name_buf),
            ctypes.byref(serial),
            ctypes.byref(max_comp),
            ctypes.byref(fs_flags),
            fs_name_buf,
            len(fs_name_buf),
        )
        if not ok:
            return "", "", ""

        raw_serial = serial.value
        serial_str = f"{(raw_serial >> 16) & 0xFFFF:04X}-{raw_serial & 0xFFFF:04X}" if raw_serial else ""
        return vol_name_buf.value.strip(), serial_str, fs_name_buf.value.strip()

    def _get_disk_space(self, root_path: str) -> Tuple[int, int]:
        free_avail = ctypes.c_uint64(0)
        total_bytes = ctypes.c_uint64(0)
        total_free = ctypes.c_uint64(0)
        ok = self._kernel32.GetDiskFreeSpaceExW(
            ctypes.c_wchar_p(root_path),
            ctypes.byref(free_avail),
            ctypes.byref(total_bytes),
            ctypes.byref(total_free),
        )
        if not ok:
            return 0, 0
        return int(total_bytes.value), int(free_avail.value)

    def _query_storage_properties(self, drive_letter: str) -> Tuple[str, Optional[bool], bool]:
        """Query BusType, IncursSeekPenalty (False => SSD), and RemovableMedia via DeviceIoControl.

        Uses dwDesiredAccess=0 so it works without Administrator privileges.
        """
        device_path = f"\\\\.\\{drive_letter}"
        handle = self._kernel32.CreateFileW(
            ctypes.c_wchar_p(device_path),
            0,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            None,
            OPEN_EXISTING,
            0,
            None,
        )
        if not handle or handle == INVALID_HANDLE_VALUE:
            return "Unknown", None, False

        bus_type = "Unknown"
        incurs_seek_penalty: Optional[bool] = None
        removable_media = False

        try:
            # 1. StorageDeviceProperty (BusType + RemovableMedia)
            query = _STORAGE_PROPERTY_QUERY(
                PropertyId=STORAGE_DEVICE_PROPERTY,
                QueryType=PROPERTY_STANDARD_QUERY,
            )
            out_buf = ctypes.create_string_buffer(1024)
            bytes_returned = ctypes.c_uint32(0)
            ok = self._kernel32.DeviceIoControl(
                handle,
                IOCTL_STORAGE_QUERY_PROPERTY,
                ctypes.byref(query),
                ctypes.sizeof(query),
                out_buf,
                len(out_buf),
                ctypes.byref(bytes_returned),
                None,
            )
            if ok and bytes_returned.value >= ctypes.sizeof(_STORAGE_DEVICE_DESCRIPTOR):
                desc = _STORAGE_DEVICE_DESCRIPTOR.from_buffer_copy(out_buf.raw[: ctypes.sizeof(_STORAGE_DEVICE_DESCRIPTOR)])
                bus_type = BUS_TYPE_MAP.get(desc.BusType, f"Bus({desc.BusType})")
                removable_media = bool(desc.RemovableMedia)

            # 2. StorageDeviceSeekPenaltyProperty (IncursSeekPenalty == False -> SSD)
            seek_query = _STORAGE_PROPERTY_QUERY(
                PropertyId=STORAGE_DEVICE_SEEK_PENALTY_PROPERTY,
                QueryType=PROPERTY_STANDARD_QUERY,
            )
            seek_buf = ctypes.create_string_buffer(64)
            seek_returned = ctypes.c_uint32(0)
            ok_seek = self._kernel32.DeviceIoControl(
                handle,
                IOCTL_STORAGE_QUERY_PROPERTY,
                ctypes.byref(seek_query),
                ctypes.sizeof(seek_query),
                seek_buf,
                len(seek_buf),
                ctypes.byref(seek_returned),
                None,
            )
            if ok_seek and seek_returned.value >= ctypes.sizeof(_DEVICE_SEEK_PENALTY_DESCRIPTOR):
                seek_desc = _DEVICE_SEEK_PENALTY_DESCRIPTOR.from_buffer_copy(
                    seek_buf.raw[: ctypes.sizeof(_DEVICE_SEEK_PENALTY_DESCRIPTOR)]
                )
                incurs_seek_penalty = bool(seek_desc.IncursSeekPenalty)
        except Exception as exc:
            logger.debug("DeviceIoControl failed for %s: %s", drive_letter, exc)
        finally:
            self._kernel32.CloseHandle(handle)

        return bus_type, incurs_seek_penalty, removable_media

    def list_ssd_drives(self) -> List[DetectedSSDDevice]:
        if not self._kernel32:
            return []

        bitmask = self.get_drive_bitmask()
        system_drive = self._get_system_drive_letter()
        devices: List[DetectedSSDDevice] = []

        for idx in range(26):
            if not (bitmask & (1 << idx)):
                continue

            letter = f"{chr(ord('A') + idx)}:"
            root_path = f"{letter}\\"
            drive_type = self._get_drive_type(root_path)

            if drive_type not in (DRIVE_FIXED, DRIVE_REMOVABLE):
                continue

            label, serial, fs = self._get_volume_info(root_path)
            total_bytes, free_bytes = self._get_disk_space(root_path)
            bus_type, incurs_seek_penalty, ioctl_removable = self._query_storage_properties(letter)

            is_removable = drive_type == DRIVE_REMOVABLE or ioctl_removable or bus_type == "USB"
            is_system = letter.upper() == system_drive

            if incurs_seek_penalty is False or bus_type == "NVMe":
                is_ssd = True
                media_type = "SSD"
            elif incurs_seek_penalty is True:
                is_ssd = False
                media_type = "HDD"
            elif is_removable:
                # Some USB bridges omit seek penalty; treat plugged USB/removable drives as SSD/removable candidates
                is_ssd = True
                media_type = "Removable"
            else:
                is_ssd = False
                media_type = "Unknown"

            # Include non-system drives and SSDs so users can clearly see plugged SSDs
            # (and secondary internal SSDs) while distinguishing the OS drive.
            if not (is_ssd or is_removable or not is_system):
                continue

            device_id = f"ssd:{serial}" if serial else f"ssd:{letter.rstrip(':')}"
            devices.append(
                DetectedSSDDevice(
                    id=device_id,
                    drive_letter=letter,
                    root_path=root_path,
                    volume_label=label or (f"Local Disk ({letter})" if not is_removable else f"External Drive ({letter})"),
                    volume_serial=serial,
                    filesystem=fs,
                    bus_type=bus_type,
                    media_type=media_type,
                    is_removable=is_removable,
                    is_system_drive=is_system,
                    is_ssd=is_ssd,
                    total_bytes=total_bytes,
                    free_bytes=free_bytes,
                    online=True,
                )
            )

        # Put plugged external / non-system SSDs first
        devices.sort(key=lambda d: (d.is_system_drive, not d.is_removable, not d.is_ssd, d.drive_letter))
        return devices

    def _get_mapped_unc(self, drive_letter: str) -> Optional[str]:
        if not self._mpr:
            return None
        buf_size = ctypes.c_uint32(1024)
        buf = ctypes.create_unicode_buffer(buf_size.value)
        res = self._mpr.WNetGetConnectionW(
            ctypes.c_wchar_p(drive_letter),
            buf,
            ctypes.byref(buf_size),
        )
        if res == NO_ERROR and buf.value:
            return normalize_unc_path(buf.value)
        return None

    def _enum_wnet_scope(self, scope: int) -> List[Tuple[Optional[str], str]]:
        if not self._mpr:
            return []

        results: List[Tuple[Optional[str], str]] = []
        enum_handle = ctypes.c_void_p()
        rc = self._mpr.WNetOpenEnumW(
            scope,
            RESOURCETYPE_DISK,
            0,
            None,
            ctypes.byref(enum_handle),
        )
        if rc != NO_ERROR:
            return results

        try:
            buf_bytes = 16384
            buf = ctypes.create_string_buffer(buf_bytes)
            while True:
                count = ctypes.c_uint32(0xFFFFFFFF)
                size = ctypes.c_uint32(buf_bytes)
                rc_enum = self._mpr.WNetEnumResourceW(
                    enum_handle,
                    ctypes.byref(count),
                    buf,
                    ctypes.byref(size),
                )
                if rc_enum == ERROR_NO_MORE_ITEMS:
                    break
                if rc_enum not in (NO_ERROR, ERROR_MORE_DATA):
                    break

                nr_array = ctypes.cast(buf, ctypes.POINTER(_NETRESOURCEW))
                for i in range(count.value):
                    item = nr_array[i]
                    remote = item.lpRemoteName
                    local = item.lpLocalName
                    if remote and remote.startswith("\\\\"):
                        results.append((local or None, normalize_unc_path(remote)))
        except Exception as exc:
            logger.debug("WNetEnumResourceW failed for scope %s: %s", scope, exc)
        finally:
            self._mpr.WNetCloseEnum(enum_handle)

        return results

    def list_network_shares(self, probe_timeout: float = 2.0) -> List[DetectedNetworkShare]:
        shares_by_unc: Dict[str, DetectedNetworkShare] = {}

        # 1. Mapped network drives (DRIVE_REMOTE)
        if self._kernel32:
            bitmask = self.get_drive_bitmask()
            for idx in range(26):
                if not (bitmask & (1 << idx)):
                    continue
                letter = f"{chr(ord('A') + idx)}:"
                if self._get_drive_type(f"{letter}\\") == DRIVE_REMOTE:
                    unc = self._get_mapped_unc(letter)
                    if unc:
                        server, share = split_unc_path(unc)
                        shares_by_unc[unc.lower()] = DetectedNetworkShare(
                            id=f"net:{unc.lower()}",
                            unc_path=unc,
                            drive_letter=letter,
                            server_name=server,
                            share_name=share,
                            source_kind="mapped",
                            online=False,
                        )

        # 2. Connected & remembered SMB shares via mpr.dll
        for scope, kind in (
            (RESOURCE_CONNECTED, "connected"),
            (RESOURCE_REMEMBERED, "remembered"),
        ):
            for local_name, unc in self._enum_wnet_scope(scope):
                key = unc.lower()
                if key not in shares_by_unc:
                    server, share = split_unc_path(unc)
                    shares_by_unc[key] = DetectedNetworkShare(
                        id=f"net:{key}",
                        unc_path=unc,
                        drive_letter=local_name,
                        server_name=server,
                        share_name=share,
                        source_kind=kind,
                        online=False,
                    )
                elif local_name and not shares_by_unc[key].drive_letter:
                    shares_by_unc[key].drive_letter = local_name

        # Probe reachability safely with bounded timeout
        shares = list(shares_by_unc.values())
        for share in shares:
            ok, err = check_path_reachable(share.unc_path, timeout=probe_timeout)
            share.online = ok
            share.error = err

        shares.sort(key=lambda s: (not s.online, s.unc_path.lower()))
        return shares

    def connect_network_share(
        self,
        unc_path: str,
        username: Optional[str] = None,
        password: Optional[str] = None,
        timeout: float = 4.0,
    ) -> Tuple[bool, Optional[str]]:
        normalized = normalize_unc_path(unc_path)
        if not is_valid_unc_path(normalized):
            return False, f"Invalid UNC path format: {unc_path}"

        if self._mpr and (username or password):
            net_res = _NETRESOURCEW()
            net_res.dwType = RESOURCETYPE_DISK
            net_res.lpRemoteName = normalized

            def _add_conn() -> int:
                return int(
                    self._mpr.WNetAddConnection2W(
                        ctypes.byref(net_res),
                        ctypes.c_wchar_p(password) if password else None,
                        ctypes.c_wchar_p(username) if username else None,
                        0,
                    )
                )

            executor = ThreadPoolExecutor(max_workers=1)
            future = executor.submit(_add_conn)
            try:
                rc = future.result(timeout=timeout)
                # 1219 = ERROR_SESSION_CREDENTIAL_CONFLICT (already connected with same/existing session)
                if rc not in (NO_ERROR, 1219):
                    return False, f"Windows WNetAddConnection2W error code {rc}"
            except FuturesTimeoutError:
                return False, f"Timed out connecting to {normalized}"
            finally:
                executor.shutdown(wait=False, cancel_futures=True)

        return check_path_reachable(normalized, timeout=timeout)


class StorageDiscoveryService:
    """Cross-platform facade for storage discovery, custom UNC entries, and S3 inventory."""

    def __init__(self, win_discoverer: Optional[WindowsStorageDiscoverer] = None) -> None:
        self.win_discoverer = win_discoverer or WindowsStorageDiscoverer()
        self._custom_unc_paths: Dict[str, DetectedNetworkShare] = {}

    @property
    def is_windows(self) -> bool:
        return sys.platform == "win32" or self.win_discoverer.is_available()

    def register_custom_network_share(
        self,
        unc_path: str,
        online: bool = True,
        error: Optional[str] = None,
    ) -> DetectedNetworkShare:
        normalized = normalize_unc_path(unc_path)
        server, share = split_unc_path(normalized)
        entry = DetectedNetworkShare(
            id=f"net:{normalized.lower()}",
            unc_path=normalized,
            server_name=server,
            share_name=share,
            source_kind="configured",
            online=online,
            error=error,
        )
        self._custom_unc_paths[normalized.lower()] = entry
        return entry

    def _collect_configured_s3_and_network(self) -> Tuple[List[ConfiguredS3Destination], List[DetectedNetworkShare]]:
        s3_list: List[ConfiguredS3Destination] = []
        net_from_jobs: List[DetectedNetworkShare] = []

        try:
            from jobs import load_all_jobs

            all_jobs = load_all_jobs(include_disabled=True)
        except Exception as exc:
            logger.debug("Could not load jobs for storage inventory: %s", exc)
            return s3_list, net_from_jobs

        for job in all_jobs:
            for dest in job.effective_destinations():
                dest_type = getattr(dest, "type", None)
                if dest_type == "s3":
                    s3_list.append(
                        ConfiguredS3Destination(
                            id=f"{job.id}:{dest.id or dest.bucket}",
                            job_id=job.id,
                            job_name=job.name,
                            destination_id=dest.id or dest.bucket,
                            name=dest.name or f"S3 ({dest.bucket})",
                            bucket=dest.bucket,
                            prefix=dest.prefix or "",
                            region=dest.region,
                            endpoint_url=dest.endpoint_url or None,
                            storage_class=dest.storage_class,
                            enabled=dest.enabled,
                        )
                    )
                elif dest_type == "network" and getattr(dest, "unc_path", None):
                    normalized = normalize_unc_path(dest.unc_path)
                    server, share = split_unc_path(normalized)
                    net_from_jobs.append(
                        DetectedNetworkShare(
                            id=f"net:{normalized.lower()}",
                            unc_path=normalized,
                            server_name=server,
                            share_name=share,
                            source_kind="configured",
                            online=False,
                        )
                    )

        return s3_list, net_from_jobs

    def get_inventory(self, probe_network: bool = True) -> StorageInventoryResponse:
        ssd_drives = self.win_discoverer.list_ssd_drives() if self.is_windows else []

        shares_map: Dict[str, DetectedNetworkShare] = {}
        if self.is_windows:
            for share in self.win_discoverer.list_network_shares(probe_timeout=2.0 if probe_network else 0.5):
                shares_map[share.unc_path.lower()] = share

        s3_destinations, job_net_shares = self._collect_configured_s3_and_network()

        for extra_share in [*job_net_shares, *self._custom_unc_paths.values()]:
            key = extra_share.unc_path.lower()
            if key not in shares_map:
                if probe_network and self.is_windows:
                    ok, err = check_path_reachable(extra_share.unc_path, timeout=2.0)
                    extra_share = extra_share.model_copy(update={"online": ok, "error": err})
                shares_map[key] = extra_share

        network_shares = sorted(
            shares_map.values(),
            key=lambda s: (not s.online, s.unc_path.lower()),
        )

        return StorageInventoryResponse(
            platform=platform.system(),
            is_windows=self.is_windows,
            ssd_drives=ssd_drives,
            network_shares=network_shares,
            s3_destinations=s3_destinations,
        )

    def resolve_ssd_root(
        self,
        volume_serial: Optional[str] = None,
        volume_label: Optional[str] = None,
        drive_letter: Optional[str] = None,
    ) -> Optional[DetectedSSDDevice]:
        """Resolve a configured SSD destination to a currently mounted drive."""
        drives = self.win_discoverer.list_ssd_drives() if self.is_windows else []

        if volume_serial:
            target_serial = volume_serial.strip().upper()
            for dev in drives:
                if dev.volume_serial.upper() == target_serial:
                    return dev

        if volume_label:
            target_label = volume_label.strip().lower()
            for dev in drives:
                if dev.volume_label.strip().lower() == target_label:
                    return dev

        if drive_letter:
            target_letter = drive_letter.strip().rstrip("\\").upper()
            if not target_letter.endswith(":"):
                target_letter = f"{target_letter}:"
            for dev in drives:
                if dev.drive_letter.upper() == target_letter:
                    return dev
            # Fallback if drive letter exists on local filesystem (including tests / non-Windows)
            candidate = Path(f"{target_letter}\\")
            if candidate.exists():
                return DetectedSSDDevice(
                    id=f"ssd:{target_letter.rstrip(':')}",
                    drive_letter=target_letter,
                    root_path=str(candidate),
                    volume_label=target_letter,
                    online=True,
                )

        return None

    def test_network_share(
        self,
        unc_path: str,
        username: Optional[str] = None,
        password: Optional[str] = None,
        timeout: float = 4.0,
    ) -> DetectedNetworkShare:
        normalized = normalize_unc_path(unc_path)
        if not is_valid_unc_path(normalized):
            server, share = split_unc_path(normalized)
            return DetectedNetworkShare(
                id=f"net:{normalized.lower()}",
                unc_path=normalized,
                server_name=server,
                share_name=share,
                source_kind="configured",
                online=False,
                error=f"Invalid UNC path '{unc_path}'. Expected format like \\\\server\\share",
            )

        if self.is_windows:
            ok, err = self.win_discoverer.connect_network_share(
                normalized,
                username=username,
                password=password,
                timeout=timeout,
            )
        else:
            ok, err = check_path_reachable(normalized, timeout=timeout)

        return self.register_custom_network_share(normalized, online=ok, error=err)


class StorageWatcher:
    """Monitors plugged SSDs / Windows network shares and broadcasts UI updates over Socket.IO."""

    def __init__(
        self,
        discovery: StorageDiscoveryService,
        poll_interval: float = 2.5,
        network_refresh_every: int = 12,
    ) -> None:
        self.discovery = discovery
        self.poll_interval = poll_interval
        self.network_refresh_every = network_refresh_every
        self._task: Optional[asyncio.Task] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._last_signature: Optional[str] = None
        self._last_bitmask: Optional[int] = None

    def _signature_of(self, inventory: StorageInventoryResponse) -> str:
        payload = inventory.model_dump(mode="json", exclude={"updated_at"})
        return repr(payload)

    async def refresh_and_emit(self, force_emit: bool = False) -> StorageInventoryResponse:
        inventory = await asyncio.to_thread(self.discovery.get_inventory, True)
        sig = self._signature_of(inventory)
        if force_emit or sig != self._last_signature:
            self._last_signature = sig
            try:
                from core.websocket import sio

                await sio.emit("storage-devices-updated", inventory.model_dump(mode="json"))
            except Exception as exc:
                logger.debug("Failed to emit storage-devices-updated: %s", exc)
        return inventory

    async def _run_loop(self) -> None:
        assert self._stop_event is not None
        tick = 0
        while not self._stop_event.is_set():
            try:
                current_bitmask = (
                    await asyncio.to_thread(self.discovery.win_discoverer.get_drive_bitmask)
                    if self.discovery.is_windows
                    else None
                )
                bitmask_changed = current_bitmask != self._last_bitmask
                periodic_network_check = (tick % self.network_refresh_every) == 0

                if bitmask_changed or periodic_network_check:
                    self._last_bitmask = current_bitmask
                    await self.refresh_and_emit(force_emit=False)

                tick += 1
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Storage watcher tick error: %s", exc)

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                continue

    def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._run_loop(), name="storage-device-watcher")

    async def stop(self) -> None:
        if self._stop_event:
            self._stop_event.set()
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        self._stop_event = None


storage_discovery = StorageDiscoveryService()
storage_watcher = StorageWatcher(storage_discovery)
