from __future__ import annotations

import logging
import mimetypes
import os
from pathlib import Path
import threading
from typing import Annotated, Any, Dict, List, Literal, Optional, Union

from pydantic import BaseModel, Field, model_validator

from drive_sync import SyncSummary, compute_file_md5
from storage.discovery import (
    StorageDiscoveryService,
    check_path_reachable,
    normalize_unc_path,
    storage_discovery,
)

logger = logging.getLogger(__name__)

FILESYSTEM_COPY_CHUNK_SIZE = 8 * 1024 * 1024  # 8 MiB
S3_MULTIPART_THRESHOLD = 32 * 1024 * 1024    # 32 MiB
S3_MULTIPART_CHUNKSIZE = 16 * 1024 * 1024    # 16 MiB


def _slugify(value: str) -> str:
    slug = "".join(c if c.isalnum() else "_" for c in value.lower()).strip("_")
    while "__" in slug:
        slug = slug.replace("__", "_")
    return slug or "dest"


class GDriveDestinationConfig(BaseModel):
    """Google Drive destination configuration."""

    type: Literal["gdrive"] = "gdrive"
    id: Optional[str] = None
    name: Optional[str] = None
    credentials_file: Optional[str] = "credentials.json"
    token_file: Optional[str] = "token.json"
    parent_id: Optional[str] = None
    gdrive_parent_folder_id: Optional[str] = None
    target_folder: Optional[str] = None
    enabled: bool = True

    @model_validator(mode="before")
    @classmethod
    def harmonize_fields(cls, data: Any) -> Any:
        if isinstance(data, dict):
            pid = data.get("parent_id")
            if pid is None or (isinstance(pid, str) and not pid.strip()):
                pid = data.get("gdrive_parent_folder_id")
            if isinstance(pid, str):
                pid = pid.strip() or None
            data["parent_id"] = pid
            data["gdrive_parent_folder_id"] = pid
        return data

    @model_validator(mode="after")
    def finalize_defaults(self) -> "GDriveDestinationConfig":
        pid = self.parent_id or self.gdrive_parent_folder_id
        if isinstance(pid, str):
            pid = pid.strip() or None
        self.parent_id = pid
        self.gdrive_parent_folder_id = pid
        if not self.name:
            self.name = self.target_folder or (f"Google Drive ({pid[:8]}...)" if pid else "Google Drive")
        if not self.id:
            self.id = f"gdrive_{_slugify(self.name)}"
        return self


class S3DestinationConfig(BaseModel):
    """Amazon S3 or S3-compatible object storage destination configuration."""

    type: Literal["s3"] = "s3"
    id: Optional[str] = None
    name: Optional[str] = None
    bucket: str = Field(description="Target S3 bucket name")
    prefix: str = Field(default="", description="Optional base key prefix inside the bucket")
    region: Optional[str] = Field(default=None, description="AWS region (e.g. ap-southeast-1)")
    endpoint_url: Optional[str] = Field(
        default=None,
        description="Optional custom endpoint URL for MinIO, Cloudflare R2, Backblaze B2, etc.",
    )
    access_key_id: Optional[str] = Field(default=None, description="AWS/S3 access key ID (supports ${ENV_VAR})")
    secret_access_key: Optional[str] = Field(default=None, description="AWS/S3 secret access key (supports ${ENV_VAR})")
    session_token: Optional[str] = Field(default=None, description="Optional AWS session token")
    profile_name: Optional[str] = Field(default=None, description="Optional AWS shared credentials profile")
    storage_class: Optional[str] = Field(default=None, description="Optional S3 storage class (e.g. STANDARD_IA, GLACIER)")
    enabled: bool = True

    @model_validator(mode="after")
    def finalize_defaults(self) -> "S3DestinationConfig":
        self.prefix = (self.prefix or "").strip().strip("/")
        if self.endpoint_url is not None:
            self.endpoint_url = self.endpoint_url.strip() or None
        if not self.name:
            self.name = f"S3 ({self.bucket}/{self.prefix})" if self.prefix else f"S3 ({self.bucket})"
        if not self.id:
            self.id = f"s3_{_slugify(self.bucket)}_{_slugify(self.prefix or 'root')}"
        return self


class SSDDestinationConfig(BaseModel):
    """Plugged-in SSD / local removable drive destination resolved via Windows API."""

    type: Literal["ssd"] = "ssd"
    id: Optional[str] = None
    name: Optional[str] = None
    volume_serial: Optional[str] = Field(
        default=None,
        description="Windows volume serial (e.g. A4B2-91C0) so drive letter shifts do not break backups",
    )
    volume_label: Optional[str] = Field(default=None, description="Optional volume label hint")
    drive_letter: Optional[str] = Field(default=None, description="Drive letter hint or root path (e.g. F:)")
    subfolder: str = Field(default="", description="Subfolder on the SSD drive")
    when_unavailable: Literal["skip", "fail"] = Field(
        default="skip",
        description="Behavior when SSD is unplugged during a scheduled/manual run",
    )
    enabled: bool = True

    @model_validator(mode="after")
    def finalize_defaults(self) -> "SSDDestinationConfig":
        self.subfolder = (self.subfolder or "").strip().strip("\\/")
        if self.drive_letter:
            dl = self.drive_letter.strip().rstrip("\\/")
            if len(dl) == 1 and dl.isalpha():
                dl = f"{dl.upper()}:"
            self.drive_letter = dl
        if not self.name:
            ident = self.volume_label or self.drive_letter or self.volume_serial or "SSD"
            self.name = f"SSD ({ident})"
        if not self.id:
            ident = self.volume_serial or self.drive_letter or self.volume_label or "ssd"
            self.id = f"ssd_{_slugify(ident)}"
        return self


class NetworkDestinationConfig(BaseModel):
    """Windows Network (LAN / SMB UNC) folder destination."""

    type: Literal["network"] = "network"
    id: Optional[str] = None
    name: Optional[str] = None
    unc_path: str = Field(description=r"UNC network share path (e.g. \\192.168.1.50\Backups)")
    subfolder: str = Field(default="", description="Subfolder inside the network share")
    username: Optional[str] = Field(default=None, description="Optional SMB username")
    password: Optional[str] = Field(default=None, description="Optional SMB password")
    when_unavailable: Literal["skip", "fail"] = Field(
        default="fail",
        description="Behavior when network folder is unreachable",
    )
    enabled: bool = True

    @model_validator(mode="after")
    def finalize_defaults(self) -> "NetworkDestinationConfig":
        self.unc_path = normalize_unc_path(self.unc_path)
        self.subfolder = (self.subfolder or "").strip().strip("\\/")
        if not self.name:
            self.name = f"LAN ({self.unc_path})"
        if not self.id:
            self.id = f"network_{_slugify(self.unc_path)}"
        return self


DestinationConfig = Annotated[
    Union[
        GDriveDestinationConfig,
        S3DestinationConfig,
        SSDDestinationConfig,
        NetworkDestinationConfig,
    ],
    Field(discriminator="type"),
]


def _join_s3_prefix(*parts: Optional[str]) -> str:
    cleaned = [p.strip("/") for p in parts if p and p.strip("/")]
    return "/".join(cleaned)


def build_s3_client(cfg: S3DestinationConfig) -> Any:
    """Create a boto3 S3 client from S3DestinationConfig."""
    import boto3
    from botocore.config import Config

    session_kwargs: Dict[str, Any] = {}
    if cfg.profile_name:
        session_kwargs["profile_name"] = cfg.profile_name
    if cfg.region:
        session_kwargs["region_name"] = cfg.region
    if cfg.access_key_id:
        session_kwargs["aws_access_key_id"] = cfg.access_key_id
    if cfg.secret_access_key:
        session_kwargs["aws_secret_access_key"] = cfg.secret_access_key
    if cfg.session_token:
        session_kwargs["aws_session_token"] = cfg.session_token

    session = boto3.session.Session(**session_kwargs)
    client_kwargs: Dict[str, Any] = {
        "config": Config(
            retries={"max_attempts": 5, "mode": "standard"},
            connect_timeout=15,
            read_timeout=120,
        )
    }
    if cfg.endpoint_url:
        client_kwargs["endpoint_url"] = cfg.endpoint_url

    return session.client("s3", **client_kwargs)


def test_s3_connection(cfg: S3DestinationConfig) -> Dict[str, Any]:
    """Verify bucket access and credentials via S3 head_bucket."""
    try:
        client = build_s3_client(cfg)
        client.head_bucket(Bucket=cfg.bucket)
        return {
            "ok": True,
            "bucket": cfg.bucket,
            "prefix": cfg.prefix,
            "region": cfg.region,
            "endpoint_url": cfg.endpoint_url,
            "message": f"Connected to bucket '{cfg.bucket}'",
        }
    except Exception as exc:
        return {
            "ok": False,
            "bucket": cfg.bucket,
            "prefix": cfg.prefix,
            "region": cfg.region,
            "endpoint_url": cfg.endpoint_url,
            "error": str(exc),
        }


class _S3ProgressLogger:
    """Thread-safe progress callback for boto3 TransferConfig uploads."""

    def __init__(self, filename: str, total_size: int, log: logging.Logger) -> None:
        self.filename = filename
        self.total_size = max(total_size, 1)
        self.log = log
        self._seen = 0
        self._last_bucket = -1
        self._lock = threading.Lock()

    def __call__(self, bytes_amount: int) -> None:
        with self._lock:
            self._seen += bytes_amount
            pct = min(100, int((self._seen / self.total_size) * 100))
            bucket = pct // 10
            if bucket != self._last_bucket:
                self._last_bucket = bucket
                self.log.info("Uploading '%s' to S3: %d%%", self.filename, pct)


class S3SyncEngine:
    """Handles backup synchronization to an S3 or S3-compatible bucket."""

    def __init__(
        self,
        config: S3DestinationConfig,
        client: Any = None,
        log: Optional[logging.Logger] = None,
    ) -> None:
        self.config = config
        self.client = client or build_s3_client(config)
        self.log = log or logger

    def build_target_prefix(
        self,
        month_name: Optional[str] = None,
        day_name: Optional[str] = None,
    ) -> str:
        return _join_s3_prefix(self.config.prefix, month_name, day_name)

    def list_objects_in_prefix(self, prefix: str) -> Dict[str, Dict[str, Any]]:
        """List non-directory objects directly under `<prefix>/`, keyed by filename."""
        search_prefix = f"{prefix.strip('/')}/" if prefix.strip("/") else ""
        paginator = self.client.get_paginator("list_objects_v2")
        items: Dict[str, Dict[str, Any]] = {}

        for page in paginator.paginate(
            Bucket=self.config.bucket,
            Prefix=search_prefix,
            Delimiter="/",
        ):
            for obj in page.get("Contents", []):
                key = obj.get("Key", "")
                if not key or key.endswith("/"):
                    continue
                name = key[len(search_prefix):] if search_prefix and key.startswith(search_prefix) else key.rsplit("/", 1)[-1]
                if "/" in name or not name:
                    continue
                items[name] = obj

        return items

    def sync_file(
        self,
        local_file: Path,
        target_prefix: str,
        remote_objects: Dict[str, Dict[str, Any]],
        summary: SyncSummary,
        force_upload: bool = False,
    ) -> str:
        """Upload or update a single local file to S3. Returns 'uploaded' | 'updated' | 'skipped'."""
        from boto3.s3.transfer import TransferConfig

        filename = local_file.name
        summary.files_scanned += 1
        file_size = local_file.stat().st_size
        local_md5 = compute_file_md5(local_file)
        object_key = _join_s3_prefix(target_prefix, filename)

        existing = remote_objects.get(filename)
        if existing and not force_upload:
            try:
                head = self.client.head_object(Bucket=self.config.bucket, Key=object_key)
                remote_md5 = (head.get("Metadata") or {}).get("local-md5")
                if remote_md5 and remote_md5.lower() == local_md5.lower():
                    self.log.info(
                        "Skipping '%s' on S3 (local MD5 %s matches object metadata)",
                        filename,
                        local_md5[:8],
                    )
                    summary.files_skipped += 1
                    return "skipped"
            except Exception as exc:
                self.log.debug("head_object check skipped for %s: %s", object_key, exc)

        mime_type, _ = mimetypes.guess_type(str(local_file))
        extra_args: Dict[str, Any] = {
            "ContentType": mime_type or "application/octet-stream",
            "Metadata": {"local-md5": local_md5},
        }
        if self.config.storage_class:
            extra_args["StorageClass"] = self.config.storage_class

        transfer_cfg = TransferConfig(
            multipart_threshold=S3_MULTIPART_THRESHOLD,
            multipart_chunksize=S3_MULTIPART_CHUNKSIZE,
            max_concurrency=4,
            use_threads=True,
        )

        action = "Updating" if existing else "Uploading"
        self.log.info(
            "%s '%s' (%d bytes) -> s3://%s/%s",
            action,
            filename,
            file_size,
            self.config.bucket,
            object_key,
        )

        progress = _S3ProgressLogger(filename, file_size, self.log)
        self.client.upload_file(
            Filename=str(local_file),
            Bucket=self.config.bucket,
            Key=object_key,
            ExtraArgs=extra_args,
            Callback=progress,
            Config=transfer_cfg,
        )

        if existing:
            summary.files_updated += 1
            status = "updated"
        else:
            summary.files_uploaded += 1
            status = "uploaded"

        summary.bytes_transferred += file_size
        remote_objects[filename] = {"Key": object_key, "Size": file_size}
        return status


class FilesystemSyncEngine:
    """Handles backup synchronization to local SSD drives or Windows LAN network folders."""

    def __init__(
        self,
        log: Optional[logging.Logger] = None,
        discovery: Optional[StorageDiscoveryService] = None,
    ) -> None:
        self.log = log or logger
        self.discovery = discovery or storage_discovery

    def resolve_ssd_target_dir(
        self,
        cfg: SSDDestinationConfig,
        month_name: Optional[str] = None,
        day_name: Optional[str] = None,
    ) -> Optional[Path]:
        device = self.discovery.resolve_ssd_root(
            volume_serial=cfg.volume_serial,
            volume_label=cfg.volume_label,
            drive_letter=cfg.drive_letter,
        )
        if not device or not device.online:
            return None

        target = Path(device.root_path)
        if cfg.subfolder:
            target = target / cfg.subfolder
        if month_name:
            target = target / month_name
        if day_name:
            target = target / day_name
        return target

    def resolve_network_target_dir(
        self,
        cfg: NetworkDestinationConfig,
        month_name: Optional[str] = None,
        day_name: Optional[str] = None,
    ) -> Optional[Path]:
        base = normalize_unc_path(cfg.unc_path)

        if self.discovery.is_windows:
            share = self.discovery.test_network_share(
                base,
                username=cfg.username,
                password=cfg.password,
                timeout=4.0,
            )
            if not share.online:
                return None
        else:
            ok, _ = check_path_reachable(base, timeout=2.5)
            if not ok:
                return None

        target = Path(base)
        if cfg.subfolder:
            target = target / cfg.subfolder
        if month_name:
            target = target / month_name
        if day_name:
            target = target / day_name
        return target

    def list_existing_files(self, target_dir: Path) -> Dict[str, Path]:
        if not target_dir.exists():
            return {}
        return {
            entry.name: entry
            for entry in target_dir.iterdir()
            if entry.is_file() and not entry.name.endswith(".gdbackup.tmp")
        }

    def copy_file(
        self,
        local_file: Path,
        target_dir: Path,
        existing_files: Dict[str, Path],
        summary: SyncSummary,
        force_upload: bool = False,
    ) -> str:
        """Atomically copy local_file into target_dir. Returns 'uploaded' | 'updated' | 'skipped'."""
        filename = local_file.name
        summary.files_scanned += 1
        file_size = local_file.stat().st_size
        target_dir.mkdir(parents=True, exist_ok=True)
        dest_file = target_dir / filename

        existed = filename in existing_files and dest_file.exists()
        if existed and not force_upload:
            if dest_file.stat().st_size == file_size:
                if compute_file_md5(dest_file).lower() == compute_file_md5(local_file).lower():
                    self.log.info("Skipping '%s' (identical file already in '%s')", filename, target_dir)
                    summary.files_skipped += 1
                    return "skipped"

        tmp_file = target_dir / f".{filename}.gdbackup.tmp"
        action = "Updating" if existed else "Copying"
        self.log.info("%s '%s' (%d bytes) -> '%s'", action, filename, file_size, dest_file)

        copied = 0
        last_bucket = -1
        total_for_pct = max(file_size, 1)
        try:
            with open(local_file, "rb") as src, open(tmp_file, "wb") as dst:
                while chunk := src.read(FILESYSTEM_COPY_CHUNK_SIZE):
                    dst.write(chunk)
                    copied += len(chunk)
                    pct = min(100, int((copied / total_for_pct) * 100))
                    bucket = pct // 10
                    if bucket != last_bucket:
                        last_bucket = bucket
                        self.log.info("Copying '%s': %d%%", filename, pct)
            os.replace(tmp_file, dest_file)
        except Exception:
            if tmp_file.exists():
                try:
                    tmp_file.unlink()
                except OSError:
                    pass
            raise

        summary.bytes_transferred += file_size
        existing_files[filename] = dest_file
        if existed:
            summary.files_updated += 1
            return "updated"
        summary.files_uploaded += 1
        return "uploaded"
