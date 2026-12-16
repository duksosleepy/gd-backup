from datetime import datetime, timedelta, timezone
import fnmatch
import logging
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Union
import yaml

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from pydantic import BaseModel, Field, field_validator, model_validator

from auth import get_drive_service, gmail_send_message
from config import settings
from core import Pipeline, Trigger, get_logger, register_pipeline
from core.pipeline.tasks import Task
from drive_sync import DriveSyncEngine, SyncSummary
from storage.destinations import (
    DestinationConfig,
    FilesystemSyncEngine,
    GDriveDestinationConfig,
    NetworkDestinationConfig,
    S3DestinationConfig,
    S3SyncEngine,
    SSDDestinationConfig,
    _slugify,
)


logger = logging.getLogger(__name__)


UTC_PLUS_7 = timezone(timedelta(hours=7))


def current_month_folder_name(fmt: str = "%m", now: Optional[datetime] = None) -> str:
    """Month folder name based on the current date in UTC+7."""
    return (now or datetime.now(UTC_PLUS_7)).astimezone(UTC_PLUS_7).strftime(fmt)


def current_day_folder_name(fmt: str = "%d", now: Optional[datetime] = None) -> str:
    """Day folder name based on the current date in UTC+7."""
    return (now or datetime.now(UTC_PLUS_7)).astimezone(UTC_PLUS_7).strftime(fmt)


class SourceFolderConfig(BaseModel):
    """Configuration for an individual backup source directory."""

    path: str = Field(description="Directory path on host system")
    pattern: str = Field(default="*.zip", description="File pattern to match (e.g. *.zip)")
    name: Optional[str] = Field(default=None, description="Display name for this backup source")

    @model_validator(mode="after")
    def set_default_name(self) -> "SourceFolderConfig":
        if not self.name and self.path:
            clean_path = self.path.rstrip("\\/").replace("\\", "/")
            parts = [p for p in clean_path.split("/") if p]
            self.name = parts[-1] if parts else "source"
        return self


class JobConfig(BaseModel):
    """Configuration for an automated backup job."""

    id: str = Field(description="Unique pipeline identifier (e.g. L60SANGTAM)")
    name: str = Field(description="Human-readable job name")
    description: Optional[str] = Field(
        default=None,
        description="Detailed description of what this job backs up",
    )
    sources: List[SourceFolderConfig] = Field(
        default_factory=list,
        description="List of source folders to include in this backup job",
    )
    destinations: List[DestinationConfig] = Field(
        default_factory=list,
        description="Multi-destination targets for this backup job (gdrive, s3, ssd, network)",
    )
    credentials_file: Optional[str] = Field(
        default="credentials.json",
        description="Path to Google Cloud OAuth client secret JSON credentials file",
    )
    token_file: Optional[str] = Field(
        default="token.json",
        description="Path to Google Drive OAuth user token file",
    )
    destination_email: Optional[str] = Field(
        default=None,
        description="Destination email address to notify when the job finishes",
    )
    parent_id: Optional[str] = Field(
        default=None,
        description="Optional Google Drive parent folder ID (e.g. from folder URL)",
    )
    gdrive_parent_folder_id: Optional[str] = Field(
        default=None,
        description="Optional Google Drive parent folder ID (alias for parent_id)",
    )
    target_folder: Optional[str] = Field(
        default=None,
        description="Optional legacy destination folder name on Google Drive",
    )
    month_folder_format: Optional[str] = Field(
        default="%m",
        description="strftime format of the per-month subfolder (UTC+7). Empty disables it.",
    )
    day_folder_format: Optional[str] = Field(
        default="%d",
        description="strftime format of the per-day subfolder (UTC+7). Empty disables it.",
    )
    expected_daily_files: Optional[int] = Field(
        default=None,
        description="Expected number of files in the day folder (defaults to number of sources, e.g. 2). If day folder already has this many files, upload flow is skipped.",
    )
    schedule_hours: Optional[int] = Field(
        default=24,
        description="Scheduled interval in hours (used if cron is not set)",
    )
    cron: Optional[str] = Field(
        default=None,
        description="Optional cron schedule expression (e.g. '0 2 * * *')",
    )
    run_on_startup: bool = Field(
        default=False,
        description="Whether to also trigger this job immediately when the server starts",
    )
    enabled: bool = Field(default=True, description="Whether this job is active")

    def effective_destinations(self) -> List[DestinationConfig]:
        """Return configured destinations, or synthesize the legacy Google Drive destination."""
        if self.destinations:
            return [d for d in self.destinations if d.enabled]
        return [
            GDriveDestinationConfig(
                id="gdrive_default",
                name=self.target_folder or "Google Drive",
                credentials_file=self.credentials_file or "credentials.json",
                token_file=self.token_file or "token.json",
                parent_id=self.parent_id or self.gdrive_parent_folder_id,
                gdrive_parent_folder_id=self.gdrive_parent_folder_id or self.parent_id,
                target_folder=self.target_folder,
            )
        ]

    @model_validator(mode="before")
    @classmethod
    def harmonize_parent_id(cls, data: Any) -> Any:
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
    def sync_parent_id(self) -> "JobConfig":
        pid = self.parent_id or self.gdrive_parent_folder_id
        if isinstance(pid, str):
            pid = pid.strip() or None
        self.parent_id = pid
        self.gdrive_parent_folder_id = pid
        return self

    @field_validator("sources", mode="before")
    def parse_sources(cls, v):
        """Allow sources to be passed as list of strings or dicts."""
        if not isinstance(v, list):
            return v
        parsed = []
        for item in v:
            if isinstance(item, str):
                parsed.append(SourceFolderConfig(path=item))
            elif isinstance(item, dict):
                parsed.append(SourceFolderConfig(**item))
            elif isinstance(item, SourceFolderConfig):
                parsed.append(item)
        return parsed


class JobsFileConfig(BaseModel):
    """Root structure of the jobs configuration file."""

    jobs: List[JobConfig] = Field(default_factory=list)


class JobRunParams(BaseModel):
    """Parameters exposed in the Web UI for manual trigger executions."""

    gdrive_parent_folder_id: Optional[str] = Field(
        default=None,
        title="Folder parent id",
        description="Optional override for parent Google Drive folder ID",
    )
    credentials_file: Optional[str] = Field(
        default=None,
        title="Credential file",
        description="Optional override for client secrets JSON file",
    )
    destination_email: Optional[str] = Field(
        default=None,
        title="Destination email",
        description="Optional override for recipient email address",
    )
    destinations_filter: Optional[str] = Field(
        default=None,
        title="Destinations filter",
        description="Optional comma-separated destination IDs to run (leave blank for all)",
    )
    force_upload: bool = Field(
        default=False,
        title="Force upload",
        description="Bypass folder file count/existence checks and force upload",
    )

    @model_validator(mode="before")
    @classmethod
    def harmonize_input_parent_id(cls, data: Any) -> Any:
        if isinstance(data, dict):
            pid = data.get("parent_id")
            if pid is not None and "gdrive_parent_folder_id" not in data:
                data["gdrive_parent_folder_id"] = pid
        return data

    @property
    def parent_id(self) -> Optional[str]:
        return self.gdrive_parent_folder_id


def make_job_run_params_class(job: JobConfig) -> type[JobRunParams]:
    """Create a JobRunParams subclass with job-specific defaults for the Web UI."""
    gdrive_dest = next(
        (d for d in job.effective_destinations() if isinstance(d, GDriveDestinationConfig)),
        None,
    )
    default_parent = (
        (gdrive_dest.parent_id or gdrive_dest.gdrive_parent_folder_id)
        if gdrive_dest
        else (job.parent_id or job.gdrive_parent_folder_id or None)
    )
    default_creds = (
        (gdrive_dest.credentials_file or job.credentials_file or "credentials.json")
        if gdrive_dest
        else (job.credentials_file or "credentials.json")
    )
    default_email = job.destination_email

    class ConfiguredJobRunParams(JobRunParams):
        gdrive_parent_folder_id: Optional[str] = Field(
            default=default_parent,
            title="Folder parent id",
            description="Optional override for parent Google Drive folder ID",
        )
        credentials_file: Optional[str] = Field(
            default=default_creds,
            title="Credential file",
            description="Optional override for client secrets JSON file",
        )
        destination_email: Optional[str] = Field(
            default=default_email,
            title="Destination email",
            description="Optional override for recipient email address",
        )

    ConfiguredJobRunParams.__name__ = f"{job.id}RunParams"
    return ConfiguredJobRunParams


def find_latest_matching_file(directory: Path, pattern: str = "*.zip") -> Path:
    """Find the latest modified file in a directory matching the specified pattern.

    Performs case-insensitive matching (e.g. matches both .zip and .ZIP).

    Raises:
        FileNotFoundError: If directory does not exist or contains no matching files.
        NotADirectoryError: If directory path is not a directory.
    """
    if not directory.exists():
        raise FileNotFoundError(f"Source directory does not exist: {directory}")
    if not directory.is_dir():
        raise NotADirectoryError(f"Source path is not a directory: {directory}")

    matching_files = [
        f
        for f in directory.iterdir()
        if f.is_file() and fnmatch.fnmatch(f.name.lower(), pattern.lower())
    ]

    if not matching_files:
        raise FileNotFoundError(
            f"No files matching pattern '{pattern}' found in {directory}"
        )

    return max(matching_files, key=lambda f: f.stat().st_mtime)


def make_source_backup_task(job: JobConfig, source: SourceFolderConfig) -> Task:
    """Create an orchestrator task that uploads the latest file from a single source folder."""
    task_name = source.name or Path(source.path).name or "Source Backup"
    task_slug = "".join(c if c.isalnum() else "_" for c in task_name.lower()).strip("_")
    task_id = f"{job.id.lower()}_{task_slug}"

    def run_backup_source(params: Optional[JobRunParams] = None) -> dict:
        try:
            log = get_logger()
        except Exception:
            log = logger
        log.info("=" * 60)
        log.info("[%s] Processing source: %s", job.name, task_name)
        log.info("Source directory: %s", source.path)
        log.info("Pattern filter: %s", source.pattern)

        source_dir = Path(source.path)
        latest_file = find_latest_matching_file(source_dir, source.pattern)

        file_size_bytes = latest_file.stat().st_size
        file_size_mb = file_size_bytes / (1024 * 1024)
        mtime_str = datetime.fromtimestamp(latest_file.stat().st_mtime).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        log.info(
            "Found latest backup: '%s' (Size: %.2f MB, Modified: %s)",
            latest_file.name,
            file_size_mb,
            mtime_str,
        )

        # Reload latest config from disk if available to pick up live updates
        current_job = job
        try:
            latest_jobs = load_all_jobs()
            matching = next((j for j in latest_jobs if j.id == job.id), None)
            if matching:
                current_job = matching
        except Exception as e:
            log.warning("Could not reload latest job config from disk: %s", e)

        user_parent_id = None
        if params and params.gdrive_parent_folder_id and params.gdrive_parent_folder_id.strip():
            user_parent_id = params.gdrive_parent_folder_id.strip()

        job_parent_id = None
        if current_job.parent_id and current_job.parent_id.strip():
            job_parent_id = current_job.parent_id.strip()
        elif current_job.gdrive_parent_folder_id and current_job.gdrive_parent_folder_id.strip():
            job_parent_id = current_job.gdrive_parent_folder_id.strip()

        settings_parent_id = None
        if settings.gdrive_folder_id and settings.gdrive_folder_id.strip():
            settings_parent_id = settings.gdrive_folder_id.strip()

        effective_parent_id = user_parent_id or job_parent_id or settings_parent_id

        # If user explicitly supplied a parent folder ID and it differs from job config, persist it
        if user_parent_id and user_parent_id != job_parent_id:
            try:
                saved_path = update_job_parent_id_in_file(job.id, user_parent_id)
                if saved_path:
                    log.info(
                        "[%s] Persisted new parent_id '%s' to configuration file (%s)",
                        current_job.name,
                        user_parent_id,
                        saved_path,
                    )
                    current_job.parent_id = user_parent_id
                    current_job.gdrive_parent_folder_id = user_parent_id
            except Exception as e:
                log.warning("Failed to persist parent_id to configuration file: %s", e)

        effective_creds_file = (
            params.credentials_file
            if params and params.credentials_file
            else (current_job.credentials_file or str(settings.credentials_file))
        )
        effective_token_file = current_job.token_file or str(settings.token_file)

        # Connect to Google Drive API
        log.info("Connecting to Google Drive API using credentials '%s'...", effective_creds_file)
        service = get_drive_service(
            settings,
            credentials_file=effective_creds_file,
            token_file=effective_token_file,
        )
        engine = DriveSyncEngine(service=service, log=log)

        # If a Drive folder ID was given (UI / job / settings), that folder is
        # the destination parent. Otherwise fall back to named target folder if set.
        if effective_parent_id:
            backup_folder_id = effective_parent_id
            log.info("Using given Google Drive parent folder ID: %s", backup_folder_id)
        elif current_job.target_folder:
            backup_folder_id = engine.get_or_create_subfolder(
                folder_name=current_job.target_folder,
                parent_id=None,
            )
            log.info(
                "Destination Google Drive parent folder '%s' ID: %s",
                current_job.target_folder,
                backup_folder_id,
            )
        else:
            backup_folder_id = None
            log.info("No parent folder ID specified; storing directly in Google Drive root.")

        # Put the file in a folder named after the current month (UTC+7),
        # reusing it if it already exists.
        month_name = None
        if current_job.month_folder_format:
            month_name = current_month_folder_name(current_job.month_folder_format)
            backup_folder_id = engine.get_or_create_subfolder(
                folder_name=month_name,
                parent_id=backup_folder_id,
            )
            log.info("Month folder '%s' ID: %s", month_name, backup_folder_id)

        # Put the file in a nested folder named after the day of current date (UTC+7),
        # reusing it if it already exists -> parent folder -> month -> day (e.g. abc/11/20)
        day_name = None
        if current_job.day_folder_format:
            day_name = current_day_folder_name(current_job.day_folder_format)
            backup_folder_id = engine.get_or_create_subfolder(
                folder_name=day_name,
                parent_id=backup_folder_id,
            )
            log.info("Day folder '%s' ID: %s", day_name, backup_folder_id)

        # Check existing files in the destination month/day folder
        remote_files = engine.list_remote_files(backup_folder_id)

        # Count non-folder files already in this folder
        remote_file_items = [
            f
            for f in remote_files.values()
            if f.get("mimeType") != "application/vnd.google-apps.folder"
        ]
        remote_file_count = len(remote_file_items)

        # Target threshold: expected_daily_files or number of sources (minimum 2)
        expected_count = (
            current_job.expected_daily_files
            if current_job.expected_daily_files is not None
            else (len(current_job.sources) if current_job.sources else 2)
        )
        if expected_count < 2 and (not current_job.sources or len(current_job.sources) >= 2):
            expected_count = 2

        folder_label = (
            f"{month_name}/{day_name}"
            if month_name and day_name
            else (day_name or month_name or "destination folder")
        )

        force_upload = getattr(params, "force_upload", False) if params else False

        if not force_upload:
            # Check 1: If 2 (or expected_count) files are already in this month/day folder, skip send file flow
            if remote_file_count >= expected_count:
                log.info(
                    "[%s] Google Drive folder '%s' already contains %d files (expected %d). "
                    "Skipping send file to Google Drive flow for '%s'.",
                    current_job.name,
                    folder_label,
                    remote_file_count,
                    expected_count,
                    latest_file.name,
                )
                return {
                    "source": task_name,
                    "file": latest_file.name,
                    "size_mb": round(file_size_mb, 2),
                    "size_bytes": file_size_bytes,
                    "modified_time": mtime_str,
                    "google_drive_folder": current_job.target_folder,
                    "google_drive_folder_id": backup_folder_id,
                    "month_folder": month_name,
                    "day_folder": day_name,
                    "status": "skipped",
                    "reason": f"Folder already contains {remote_file_count} files (threshold: {expected_count})",
                }

            # Check 2: If this specific file is already present in this month/day folder, skip send file flow
            existing_file = remote_files.get(latest_file.name)
            if (
                existing_file
                and existing_file.get("mimeType") != "application/vnd.google-apps.folder"
            ):
                log.info(
                    "[%s] File '%s' already exists in Google Drive folder '%s'. "
                    "Skipping send file to Google Drive flow.",
                    current_job.name,
                    latest_file.name,
                    folder_label,
                )
                return {
                    "source": task_name,
                    "file": latest_file.name,
                    "size_mb": round(file_size_mb, 2),
                    "size_bytes": file_size_bytes,
                    "modified_time": mtime_str,
                    "google_drive_folder": current_job.target_folder,
                    "google_drive_folder_id": backup_folder_id,
                    "month_folder": month_name,
                    "day_folder": day_name,
                    "status": "skipped",
                    "reason": f"File '{latest_file.name}' already exists in destination folder",
                }

        # Sync the file to Drive
        summary = SyncSummary(
            source_path=str(latest_file),
            target_folder_id=backup_folder_id,
        )
        engine.sync_file(
            local_file=latest_file,
            parent_folder_id=backup_folder_id,
            remote_files=remote_files,
            summary=summary,
        )

        status_str = (
            "uploaded"
            if summary.files_uploaded
            else ("updated" if summary.files_updated else "skipped")
        )
        log.info("[%s] Finished backup for '%s': %s", current_job.name, task_name, status_str)

        return {
            "source": task_name,
            "file": latest_file.name,
            "size_mb": round(file_size_mb, 2),
            "size_bytes": file_size_bytes,
            "modified_time": mtime_str,
            "google_drive_folder": current_job.target_folder,
            "google_drive_folder_id": backup_folder_id,
            "month_folder": month_name,
            "day_folder": day_name,
            "status": status_str,
        }

    return Task(
        id=task_id,
        name=f"Backup {task_name}",
        description=f"Uploads latest {source.pattern} from {source.path} to Google Drive",
        run=run_backup_source,
    )


def format_file_size(size_bytes: int | float) -> str:
    """Format file size in bytes to human-readable string (GB, MB, KB, B)."""
    if size_bytes >= 1024 * 1024 * 1024:
        val = size_bytes / (1024 * 1024 * 1024)
        formatted = f"{val:.2f}"
        if formatted.endswith(".00"):
            formatted = formatted[:-3]
        elif formatted.endswith("0"):
            formatted = formatted[:-1]
        return f"{formatted}GB"
    elif size_bytes >= 1024 * 1024:
        val = size_bytes / (1024 * 1024)
        formatted = f"{val:.2f}"
        if formatted.endswith(".00"):
            formatted = formatted[:-3]
        elif formatted.endswith("0"):
            formatted = formatted[:-1]
        return f"{formatted}MB"
    elif size_bytes >= 1024:
        val = size_bytes / 1024
        formatted = f"{val:.2f}"
        if formatted.endswith(".00"):
            formatted = formatted[:-3]
        elif formatted.endswith("0"):
            formatted = formatted[:-1]
        return f"{formatted}KB"
    return f"{size_bytes}B"


def build_backup_email_content(
    files: List[dict],
    completion_time: Optional[datetime] = None,
    destination_results: Optional[List[dict]] = None,
) -> str:
    """Build the Vietnamese email body for completed backup jobs.

    Format:
    Backup của ngày ... đã hoàn thành vào lúc ...
    Với ... file:
    A: ...GB
    B: ...MB
    ...
    """
    now = completion_time or datetime.now(UTC_PLUS_7)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc).astimezone(UTC_PLUS_7)
    else:
        now = now.astimezone(UTC_PLUS_7)

    date_str = now.strftime("%d/%m/%Y")
    time_str = now.strftime("%H:%M:%S")

    lines = [
        f"Backup của ngày {date_str} đã hoàn thành vào lúc {time_str}",
        f"Với {len(files)} file:",
    ]
    for item in files:
        file_name = item.get("file") or item.get("name") or "unknown"
        size_bytes = item.get("size_bytes")
        if size_bytes is None and item.get("size_mb") is not None:
            size_bytes = int(item["size_mb"] * 1024 * 1024)
        size_str = format_file_size(size_bytes or 0)
        lines.append(f"{file_name}: {size_str}")

    if destination_results:
        lines.append("")
        lines.append("Destinations:")
        for res in destination_results:
            dest_label = res.get("destination") or res.get("destination_id") or "destination"
            dest_type = res.get("type", "")
            status = res.get("status", "unknown")
            reason = res.get("reason")
            suffix = f" ({reason})" if reason else ""
            lines.append(f"- [{dest_type}] {dest_label}: {status}{suffix}")

    return "\n".join(lines)


def _compute_expected_daily_count(job: JobConfig) -> int:
    expected_count = (
        job.expected_daily_files
        if job.expected_daily_files is not None
        else (len(job.sources) if job.sources else 2)
    )
    if expected_count < 2 and (not job.sources or len(job.sources) >= 2):
        expected_count = 2
    return expected_count


def _discover_latest_source_files(job: JobConfig, log: logging.Logger) -> List[dict]:
    discovered: List[dict] = []
    for src in job.sources:
        task_name = src.name or Path(src.path).name or "Source Backup"
        source_dir = Path(src.path)
        latest_file = find_latest_matching_file(source_dir, src.pattern)
        stat = latest_file.stat()
        size_bytes = stat.st_size
        size_mb = size_bytes / (1024 * 1024)
        mtime_str = datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S")
        log.info(
            "Discovered source '%s' latest file '%s' (%.2f MB, Modified: %s)",
            task_name,
            latest_file.name,
            size_mb,
            mtime_str,
        )
        discovered.append(
            {
                "source": task_name,
                "file": latest_file.name,
                "path": str(latest_file),
                "size_mb": round(size_mb, 2),
                "size_bytes": size_bytes,
                "modified_time": mtime_str,
            }
        )
    return discovered


def make_discover_sources_task(job: JobConfig) -> Task:
    """Create a task that locates the latest matching backup file in each job source."""
    task_id = f"{job.id.lower()}_discover_sources"

    def run_discover(params: Optional[JobRunParams] = None) -> dict:
        try:
            log = get_logger()
        except Exception:
            log = logger

        current_job = job
        try:
            latest_jobs = load_all_jobs()
            matching = next((j for j in latest_jobs if j.id == job.id), None)
            if matching:
                current_job = matching
        except Exception as exc:
            log.warning("Could not reload latest job config from disk: %s", exc)

        log.info("=" * 60)
        log.info("[%s] Discovering latest files across %d sources...", current_job.name, len(current_job.sources))
        files = _discover_latest_source_files(current_job, log)
        return {"files": files}

    return Task(
        id=task_id,
        name=f"{job.name} Discover Sources",
        description=f"Finds latest matching files across {len(job.sources)} source folder(s)",
        run=run_discover,
    )


def _run_gdrive_destination(
    current_job: JobConfig,
    dest: GDriveDestinationConfig,
    discovered_files: List[dict],
    params: Optional[JobRunParams],
    log: logging.Logger,
) -> dict:
    user_parent_id = (
        params.gdrive_parent_folder_id.strip()
        if params and params.gdrive_parent_folder_id and params.gdrive_parent_folder_id.strip()
        else None
    )
    dest_parent_id = dest.parent_id or dest.gdrive_parent_folder_id or current_job.parent_id
    settings_parent_id = settings.gdrive_folder_id.strip() if settings.gdrive_folder_id and settings.gdrive_folder_id.strip() else None
    effective_parent_id = user_parent_id or dest_parent_id or settings_parent_id

    effective_creds_file = (
        params.credentials_file
        if params and params.credentials_file
        else (dest.credentials_file or current_job.credentials_file or str(settings.credentials_file))
    )
    effective_token_file = dest.token_file or current_job.token_file or str(settings.token_file)

    service = get_drive_service(
        settings,
        credentials_file=effective_creds_file,
        token_file=effective_token_file,
    )
    engine = DriveSyncEngine(service=service, log=log)

    if effective_parent_id:
        backup_folder_id: Optional[str] = effective_parent_id
    elif dest.target_folder or current_job.target_folder:
        target_name = dest.target_folder or current_job.target_folder or current_job.name
        backup_folder_id = engine.get_or_create_subfolder(folder_name=target_name, parent_id=None)
    else:
        backup_folder_id = None

    month_name = current_month_folder_name(current_job.month_folder_format) if current_job.month_folder_format else None
    if month_name:
        backup_folder_id = engine.get_or_create_subfolder(folder_name=month_name, parent_id=backup_folder_id)

    day_name = current_day_folder_name(current_job.day_folder_format) if current_job.day_folder_format else None
    if day_name:
        backup_folder_id = engine.get_or_create_subfolder(folder_name=day_name, parent_id=backup_folder_id)

    remote_files = engine.list_remote_files(backup_folder_id)
    expected_count = _compute_expected_daily_count(current_job)
    force_upload = getattr(params, "force_upload", False) if params else False

    file_results: List[dict] = []
    statuses: List[str] = []

    for item in discovered_files:
        local_file = Path(item["path"])
        remote_file_items = [
            f for f in remote_files.values() if f.get("mimeType") != "application/vnd.google-apps.folder"
        ]
        if not force_upload:
            if len(remote_file_items) >= expected_count:
                log.info("[%s][%s] Folder already has %d files (expected %d); skipping '%s'.", current_job.name, dest.name, len(remote_file_items), expected_count, local_file.name)
                statuses.append("skipped")
                file_results.append({"file": local_file.name, "status": "skipped", "reason": "daily_count_reached"})
                continue
            existing = remote_files.get(local_file.name)
            if existing and existing.get("mimeType") != "application/vnd.google-apps.folder":
                log.info("[%s][%s] File '%s' already exists; skipping.", current_job.name, dest.name, local_file.name)
                statuses.append("skipped")
                file_results.append({"file": local_file.name, "status": "skipped", "reason": "already_exists"})
                continue

        summary = SyncSummary(source_path=str(local_file), target_folder_id=backup_folder_id)
        engine.sync_file(local_file=local_file, parent_folder_id=backup_folder_id, remote_files=remote_files, summary=summary)
        status_str = "uploaded" if summary.files_uploaded else ("updated" if summary.files_updated else "skipped")
        if status_str in ("uploaded", "updated"):
            remote_files[local_file.name] = {"id": local_file.name, "name": local_file.name, "mimeType": "application/octet-stream"}
        statuses.append(status_str)
        file_results.append({"file": local_file.name, "status": status_str})

    overall = "uploaded" if "uploaded" in statuses else ("updated" if "updated" in statuses else "skipped")
    return {
        "destination_id": dest.id,
        "destination": dest.name,
        "type": dest.type,
        "status": overall,
        "google_drive_folder_id": backup_folder_id,
        "files": file_results,
    }


def _run_s3_destination(
    current_job: JobConfig,
    dest: S3DestinationConfig,
    discovered_files: List[dict],
    params: Optional[JobRunParams],
    log: logging.Logger,
) -> dict:
    engine = S3SyncEngine(config=dest, log=log)
    month_name = current_month_folder_name(current_job.month_folder_format) if current_job.month_folder_format else None
    day_name = current_day_folder_name(current_job.day_folder_format) if current_job.day_folder_format else None
    target_prefix = engine.build_target_prefix(month_name=month_name, day_name=day_name)

    remote_objects = engine.list_objects_in_prefix(target_prefix)
    expected_count = _compute_expected_daily_count(current_job)
    force_upload = getattr(params, "force_upload", False) if params else False

    file_results: List[dict] = []
    statuses: List[str] = []

    for item in discovered_files:
        local_file = Path(item["path"])
        if not force_upload:
            if len(remote_objects) >= expected_count:
                log.info(
                    "[%s][%s] s3://%s/%s already has %d objects (expected %d); skipping '%s'.",
                    current_job.name,
                    dest.name,
                    dest.bucket,
                    target_prefix,
                    len(remote_objects),
                    expected_count,
                    local_file.name,
                )
                statuses.append("skipped")
                file_results.append({"file": local_file.name, "status": "skipped", "reason": "daily_count_reached"})
                continue
            if local_file.name in remote_objects:
                log.info(
                    "[%s][%s] Object '%s' already exists in s3://%s/%s; skipping.",
                    current_job.name,
                    dest.name,
                    local_file.name,
                    dest.bucket,
                    target_prefix,
                )
                statuses.append("skipped")
                file_results.append({"file": local_file.name, "status": "skipped", "reason": "already_exists"})
                continue

        summary = SyncSummary(source_path=str(local_file), target_folder_id=target_prefix)
        status_str = engine.sync_file(
            local_file=local_file,
            target_prefix=target_prefix,
            remote_objects=remote_objects,
            summary=summary,
            force_upload=force_upload,
        )
        statuses.append(status_str)
        file_results.append({"file": local_file.name, "status": status_str})

    overall = "uploaded" if "uploaded" in statuses else ("updated" if "updated" in statuses else "skipped")
    return {
        "destination_id": dest.id,
        "destination": dest.name,
        "type": dest.type,
        "bucket": dest.bucket,
        "prefix": target_prefix,
        "status": overall,
        "files": file_results,
    }


def _run_filesystem_destination(
    current_job: JobConfig,
    dest: Union[SSDDestinationConfig, NetworkDestinationConfig],
    discovered_files: List[dict],
    params: Optional[JobRunParams],
    log: logging.Logger,
) -> dict:
    engine = FilesystemSyncEngine(log=log)
    month_name = current_month_folder_name(current_job.month_folder_format) if current_job.month_folder_format else None
    day_name = current_day_folder_name(current_job.day_folder_format) if current_job.day_folder_format else None

    if isinstance(dest, SSDDestinationConfig):
        target_dir = engine.resolve_ssd_target_dir(dest, month_name=month_name, day_name=day_name)
    else:
        target_dir = engine.resolve_network_target_dir(dest, month_name=month_name, day_name=day_name)

    if target_dir is None:
        reason = f"Destination '{dest.name}' ({dest.type}) is unavailable/offline"
        if dest.when_unavailable == "skip":
            log.warning("[%s] %s; skipping per policy.", current_job.name, reason)
            return {
                "destination_id": dest.id,
                "destination": dest.name,
                "type": dest.type,
                "status": "skipped",
                "reason": reason,
                "files": [],
            }
        raise RuntimeError(reason)

    existing_files = engine.list_existing_files(target_dir)
    expected_count = _compute_expected_daily_count(current_job)
    force_upload = getattr(params, "force_upload", False) if params else False

    file_results: List[dict] = []
    statuses: List[str] = []

    for item in discovered_files:
        local_file = Path(item["path"])
        if not force_upload:
            if len(existing_files) >= expected_count:
                log.info(
                    "[%s][%s] Folder '%s' already has %d files (expected %d); skipping '%s'.",
                    current_job.name,
                    dest.name,
                    target_dir,
                    len(existing_files),
                    expected_count,
                    local_file.name,
                )
                statuses.append("skipped")
                file_results.append({"file": local_file.name, "status": "skipped", "reason": "daily_count_reached"})
                continue
            if local_file.name in existing_files:
                log.info("[%s][%s] File '%s' already exists in '%s'; skipping.", current_job.name, dest.name, local_file.name, target_dir)
                statuses.append("skipped")
                file_results.append({"file": local_file.name, "status": "skipped", "reason": "already_exists"})
                continue

        summary = SyncSummary(source_path=str(local_file), target_folder_id=str(target_dir))
        status_str = engine.copy_file(
            local_file=local_file,
            target_dir=target_dir,
            existing_files=existing_files,
            summary=summary,
            force_upload=force_upload,
        )
        statuses.append(status_str)
        file_results.append({"file": local_file.name, "status": status_str})

    overall = "uploaded" if "uploaded" in statuses else ("updated" if "updated" in statuses else "skipped")
    return {
        "destination_id": dest.id,
        "destination": dest.name,
        "type": dest.type,
        "target_path": str(target_dir),
        "status": overall,
        "files": file_results,
    }


def make_destination_backup_task(
    job: JobConfig,
    dest: DestinationConfig,
    discover_task: Task,
    index: int = 0,
) -> Task:
    """Create an orchestrator task that syncs discovered source files to one destination."""
    dest_slug = _slugify(dest.id or dest.name or f"{dest.type}_{index}")
    task_id = f"{job.id.lower()}_dest_{index}_{dest_slug}"

    def run_destination(
        params: Optional[JobRunParams] = None,
        context: Optional[Any] = None,
    ) -> dict:
        try:
            log = get_logger()
        except Exception:
            log = logger

        current_job = job
        current_dest = dest
        try:
            latest_jobs = load_all_jobs()
            matching = next((j for j in latest_jobs if j.id == job.id), None)
            if matching:
                current_job = matching
                matched_dest = next(
                    (d for d in current_job.effective_destinations() if d.id == dest.id),
                    None,
                )
                if matched_dest:
                    current_dest = matched_dest
        except Exception as exc:
            log.warning("Could not reload latest job config from disk: %s", exc)

        # Optional per-run destination filter
        filter_raw = getattr(params, "destinations_filter", None) if params else None
        if filter_raw and filter_raw.strip():
            tokens = {t.strip().lower() for t in filter_raw.split(",") if t.strip()}
            if tokens and (current_dest.id or "").lower() not in tokens and current_dest.type.lower() not in tokens:
                log.info("[%s][%s] Skipped by destinations_filter (%s).", current_job.name, current_dest.name, filter_raw)
                return {
                    "destination_id": current_dest.id,
                    "destination": current_dest.name,
                    "type": current_dest.type,
                    "status": "skipped",
                    "reason": "Filtered out by manual run parameters",
                    "files": [],
                }

        discovered_files: List[dict] = []
        if context and hasattr(context, "get_output_data"):
            try:
                discover_out = context.get_output_data(discover_task.id)
                if isinstance(discover_out, dict):
                    discovered_files = discover_out.get("files") or []
            except Exception as exc:
                log.warning("Could not read discovered files from %s: %s", discover_task.id, exc)

        if not discovered_files:
            discovered_files = _discover_latest_source_files(current_job, log)

        log.info("=" * 60)
        log.info("[%s] Syncing %d file(s) to [%s] %s", current_job.name, len(discovered_files), current_dest.type.upper(), current_dest.name)

        if isinstance(current_dest, GDriveDestinationConfig):
            return _run_gdrive_destination(current_job, current_dest, discovered_files, params, log)
        elif isinstance(current_dest, S3DestinationConfig):
            return _run_s3_destination(current_job, current_dest, discovered_files, params, log)
        elif isinstance(current_dest, (SSDDestinationConfig, NetworkDestinationConfig)):
            return _run_filesystem_destination(current_job, current_dest, discovered_files, params, log)
        raise ValueError(f"Unsupported destination type: {getattr(current_dest, 'type', None)}")

    return Task(
        id=task_id,
        name=f"Backup -> {dest.name or dest.type}",
        description=f"Syncs latest source files to {dest.type} destination '{dest.name}'",
        run=run_destination,
    )


def make_email_notification_task(
    job: JobConfig,
    source_tasks: List[Task],
    discover_task: Optional[Task] = None,
) -> Task:
    """Create an orchestrator task that sends a completion notification email via Gmail API."""
    task_id = f"{job.id.lower()}_email_notification"
    task_name = f"{job.name} Email Notification"

    def run_send_email(
        params: Optional[JobRunParams] = None,
        context: Optional[Any] = None,
    ) -> dict:
        try:
            log = get_logger()
        except Exception:
            log = logger

        log.info("=" * 60)
        log.info("[%s] Preparing backup completion email notification...", job.name)

        # Reload latest config from disk if available to pick up live updates
        current_job = job
        try:
            latest_jobs = load_all_jobs()
            matching = next((j for j in latest_jobs if j.id == job.id), None)
            if matching:
                current_job = matching
        except Exception as e:
            log.warning("Could not reload latest job config from disk: %s", e)

        dest_email = None
        if params and params.destination_email and params.destination_email.strip():
            dest_email = params.destination_email.strip()
        elif current_job.destination_email:
            dest_email = current_job.destination_email

        if not dest_email:
            log.info("[%s] No destination email configured. Skipping email notification.", current_job.name)
            return {"status": "skipped", "reason": "No destination email configured"}

        file_items: List[dict] = []
        destination_results: List[dict] = []

        if discover_task is not None:
            if context and hasattr(context, "get_output_data"):
                try:
                    discover_out = context.get_output_data(discover_task.id)
                    if isinstance(discover_out, dict) and discover_out.get("files"):
                        file_items = list(discover_out["files"])
                except Exception as e:
                    log.warning("Could not retrieve discover output for %s: %s", discover_task.id, e)

                for dest_task in source_tasks:
                    try:
                        dest_out = context.get_output_data(dest_task.id)
                        if isinstance(dest_out, dict):
                            destination_results.append(dest_out)
                    except Exception as e:
                        log.warning("Could not retrieve destination output for %s: %s", dest_task.id, e)

        if not file_items:
            if discover_task is not None:
                for src_cfg in current_job.sources:
                    try:
                        src_dir = Path(src_cfg.path)
                        latest_f = find_latest_matching_file(src_dir, src_cfg.pattern)
                        f_size = latest_f.stat().st_size
                        file_items.append({
                            "name": src_cfg.name,
                            "file": latest_f.name,
                            "size_mb": round(f_size / (1024 * 1024), 2),
                            "size_bytes": f_size,
                        })
                    except Exception as e:
                        log.warning("[%s] Could not locate latest file for %s: %s", current_job.name, src_cfg.name, e)
                        file_items.append({
                            "name": src_cfg.name,
                            "file": src_cfg.name or "unknown",
                            "size_mb": 0,
                            "size_bytes": 0,
                        })
            else:
                for src_task, src_cfg in zip(source_tasks, current_job.sources):
                    task_output = None
                    if context and hasattr(context, "get_output_data"):
                        try:
                            task_output = context.get_output_data(src_task.id)
                        except Exception as e:
                            log.warning("Could not retrieve task output for %s: %s", src_task.id, e)

                    if isinstance(task_output, dict) and task_output.get("file"):
                        file_items.append({
                            "name": src_cfg.name,
                            "file": task_output.get("file"),
                            "size_mb": task_output.get("size_mb"),
                            "size_bytes": task_output.get("size_bytes"),
                        })
                    else:
                        try:
                            src_dir = Path(src_cfg.path)
                            latest_f = find_latest_matching_file(src_dir, src_cfg.pattern)
                            f_size = latest_f.stat().st_size
                            file_items.append({
                                "name": src_cfg.name,
                                "file": latest_f.name,
                                "size_mb": round(f_size / (1024 * 1024), 2),
                                "size_bytes": f_size,
                            })
                        except Exception as e:
                            log.warning("[%s] Could not locate latest file for %s: %s", current_job.name, src_cfg.name, e)
                            file_items.append({
                                "name": src_cfg.name,
                                "file": src_cfg.name or "unknown",
                                "size_mb": 0,
                                "size_bytes": 0,
                            })

        now = datetime.now(UTC_PLUS_7)
        email_content = build_backup_email_content(
            file_items,
            completion_time=now,
            destination_results=destination_results or None,
        )
        date_str = now.strftime("%d/%m/%Y")
        subject = f"[{current_job.name}] Backup của ngày {date_str} đã hoàn thành"

        log.info("[%s] Sending backup completion email to %s", current_job.name, dest_email)
        log.info("Subject: %s", subject)
        log.info("Body:\n%s", email_content)

        gdrive_dest = next(
            (d for d in current_job.effective_destinations() if isinstance(d, GDriveDestinationConfig)),
            None,
        )
        effective_creds_file = (
            params.credentials_file
            if params and params.credentials_file
            else (
                (gdrive_dest.credentials_file if gdrive_dest else None)
                or current_job.credentials_file
                or str(settings.credentials_file)
            )
        )
        effective_token_file = (
            (gdrive_dest.token_file if gdrive_dest else None)
            or current_job.token_file
            or str(settings.token_file)
        )

        send_result = gmail_send_message(
            to=dest_email,
            subject=subject,
            content=email_content,
            credentials_file=effective_creds_file,
            token_file=effective_token_file,
        )

        if send_result:
            msg_id = send_result.get("id") if isinstance(send_result, dict) else send_result
            log.info("[%s] Email sent successfully! Message Id: %s", current_job.name, msg_id)
            return {
                "status": "sent",
                "message_id": msg_id,
                "to": dest_email,
                "content": email_content,
            }
        else:
            log.error("[%s] Failed to send email to %s via Gmail API", current_job.name, dest_email)
            return {
                "status": "failed",
                "to": dest_email,
                "error": "Failed to send email via Gmail API",
                "content": email_content,
            }

    return Task(
        id=task_id,
        name=task_name,
        description=f"Sends backup completion notification email to {job.destination_email} via Gmail API",
        run=run_send_email,
    )


def create_job_pipeline(job: JobConfig) -> Pipeline:
    """Construct a runnable Pipeline for the specified JobConfig."""
    if not job.sources:
        raise ValueError(f"Job '{job.id}' has no source directories configured.")

    if job.destinations:
        enabled_destinations = [d for d in job.destinations if d.enabled]
        if not enabled_destinations:
            raise ValueError(f"Job '{job.id}' has no enabled destinations configured.")

        discover_task = make_discover_sources_task(job)
        dest_tasks: List[Task] = [
            make_destination_backup_task(job, dest, discover_task=discover_task, index=idx)
            for idx, dest in enumerate(enabled_destinations)
        ]

        for dest_task in dest_tasks:
            discover_task >> dest_task

        tasks: List[Task] = [discover_task, *dest_tasks]

        if job.destination_email:
            email_task = make_email_notification_task(job, dest_tasks, discover_task=discover_task)
            for dest_task in dest_tasks:
                dest_task >> email_task
            tasks.append(email_task)

        fail_fast = False
        default_desc = f"Automated multi-destination backup for {job.name} ({', '.join(d.type for d in enabled_destinations)})."
    else:
        # Legacy sequential single-destination (Google Drive) mode
        source_tasks: List[Task] = [make_source_backup_task(job, src) for src in job.sources]
        for i in range(len(source_tasks) - 1):
            source_tasks[i] >> source_tasks[i + 1]

        tasks = list(source_tasks)

        if job.destination_email:
            email_task = make_email_notification_task(job, source_tasks)
            for src_task in source_tasks:
                src_task >> email_task
            tasks.append(email_task)

        fail_fast = True
        default_desc = f"Automated backup for {job.name} uploading to Google Drive."

    # Configure schedule trigger
    triggers: List[Trigger] = []
    if job.cron:
        trigger_name = "Daily at 5:00 AM" if job.cron == "0 5 * * *" else f"Cron ({job.cron})"
        trigger_desc = "Automated backup every day at 5:00 AM" if job.cron == "0 5 * * *" else f"Scheduled via cron expression: {job.cron}"
        triggers.append(
            Trigger(
                id="cron_trigger",
                name=trigger_name,
                description=trigger_desc,
                schedule=CronTrigger.from_crontab(job.cron, timezone=UTC_PLUS_7),
            )
        )
    elif job.schedule_hours and job.schedule_hours > 0:
        triggers.append(
            Trigger(
                id="scheduled_sync",
                name=f"Interval ({job.schedule_hours}h)",
                description=f"Automated backup every {job.schedule_hours} hours",
                schedule=IntervalTrigger(hours=job.schedule_hours),
            )
        )

    return Pipeline(
        id=job.id,
        name=job.name,
        description=job.description or default_desc,
        tasks=tasks,
        params=make_job_run_params_class(job),
        triggers=triggers,
        fail_fast=fail_fast,
    )


DEFAULT_JOBS_YAML = """# GD Backup Jobs Configuration
# Add any number of custom backup jobs below.
jobs:
  - id: "L60SANGTAM"
    name: "L60SANGTAM"
    description: "Backup latest .zip from L60SANGTAM_HRM and L60SANGTAM databases to Google Drive"
    credentials_file: "credentials.json"
    token_file: "token.json"
    destination_email: "nguyenvankhan.itc@mail.com"
    parent_id: ""
    cron: "0 5 * * *" # Daily at 5:00 AM
    enabled: true
    sources:
      - name: "L60SANGTAM_HRM"
        path: 'E:\\\\LINKQ\\\\Database\\\\BACKUP\\\\SQL2017EN\\\\L60SANGTAM_HRM'
        pattern: "*.zip"
      - name: "L60SANGTAM"
        path: 'E:\\\\LINKQ\\\\Database\\\\BACKUP\\\\SQL2017EN\\\\L60SANGTAM'
        pattern: "*.zip"
"""


def get_active_jobs_file(config_path: Optional[Path] = None) -> Path:
    """Determine the active jobs configuration file path (jobs.yml)."""
    if config_path and config_path.exists():
        return config_path

    default_path = Path("jobs.yml")
    if not default_path.exists():
        default_path.write_text(DEFAULT_JOBS_YAML, encoding="utf-8")
    return default_path


def update_job_parent_id_in_file(
    job_id: str, new_parent_id: str, config_path: Optional[Path] = None
) -> Optional[Path]:
    """Update or insert parent_id for a given job in jobs.yml file.

    Preserves formatting and comments by performing targeted line updates.
    """
    target_file = get_active_jobs_file(config_path)
    if not target_file or not target_file.exists():
        return None

    content = target_file.read_text(encoding="utf-8")
    lines = content.splitlines(keepends=True)

    job_start = -1
    job_end = len(lines)
    in_target_job = False

    for i, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("- id:") or stripped.startswith("id:"):
            val = stripped.split(":", 1)[1].strip().strip("\"'")
            if val == job_id:
                in_target_job = True
                job_start = i
            elif in_target_job:
                job_end = i
                break

    if not in_target_job:
        return None

    found_idx = -1
    token_file_idx = -1
    creds_file_idx = -1
    for idx in range(job_start, job_end):
        l_strip = lines[idx].strip()
        if l_strip.startswith("parent_id:") or l_strip.startswith("gdrive_parent_folder_id:"):
            found_idx = idx
            break
        if l_strip.startswith("token_file:"):
            token_file_idx = idx
        elif l_strip.startswith("credentials_file:"):
            creds_file_idx = idx

    indent = "    "
    new_line = f'{indent}parent_id: "{new_parent_id}"\n'

    if found_idx != -1:
        lines[found_idx] = new_line
    elif token_file_idx != -1:
        lines.insert(token_file_idx + 1, new_line)
    elif creds_file_idx != -1:
        lines.insert(creds_file_idx + 1, new_line)
    else:
        lines.insert(job_start + 1, new_line)

    target_file.write_text("".join(lines), encoding="utf-8")
    return target_file


def update_job_destination_email_in_file(
    job_id: str, new_email: str, config_path: Optional[Path] = None
) -> Optional[Path]:
    """Update or insert destination_email for a given job in jobs.yml file.

    Preserves formatting and comments by performing targeted line updates.
    """
    target_file = get_active_jobs_file(config_path)
    if not target_file or not target_file.exists():
        return None

    content = target_file.read_text(encoding="utf-8")
    lines = content.splitlines(keepends=True)

    job_start = -1
    job_end = len(lines)
    in_target_job = False

    for i, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("- id:") or stripped.startswith("id:"):
            val = stripped.split(":", 1)[1].strip().strip("\"'")
            if val == job_id:
                in_target_job = True
                job_start = i
            elif in_target_job:
                job_end = i
                break

    if not in_target_job:
        return None

    found_idx = -1
    token_file_idx = -1
    creds_file_idx = -1
    for idx in range(job_start, job_end):
        l_strip = lines[idx].strip()
        if l_strip.startswith("destination_email:"):
            found_idx = idx
            break
        if l_strip.startswith("token_file:"):
            token_file_idx = idx
        elif l_strip.startswith("credentials_file:"):
            creds_file_idx = idx

    indent = "    "
    new_line = f'{indent}destination_email: "{new_email}"\n'

    if found_idx != -1:
        lines[found_idx] = new_line
    elif token_file_idx != -1:
        lines.insert(token_file_idx + 1, new_line)
    elif creds_file_idx != -1:
        lines.insert(creds_file_idx + 1, new_line)
    else:
        lines.insert(job_start + 1, new_line)

    target_file.write_text("".join(lines), encoding="utf-8")
    return target_file


_ENV_PLACEHOLDER_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _expand_env_vars(value: Any) -> Any:
    """Recursively expand ${ENV_VAR} placeholders in loaded YAML data."""
    if isinstance(value, dict):
        return {k: _expand_env_vars(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env_vars(item) for item in value]
    if isinstance(value, str):
        # If the entire string is a single unset ${VAR}, return None so optional fields fall back cleanly
        full_match = _ENV_PLACEHOLDER_RE.fullmatch(value.strip())
        if full_match:
            env_val = os.environ.get(full_match.group(1))
            return env_val if env_val is not None else None
        return _ENV_PLACEHOLDER_RE.sub(lambda m: os.environ.get(m.group(1), ""), value)
    return value


def load_all_jobs(
    config_path: Optional[Path] = None,
    include_disabled: bool = False,
) -> List[JobConfig]:
    """Load configured backup jobs from jobs.yml."""
    target_file = get_active_jobs_file(config_path)
    raw_text = target_file.read_text(encoding="utf-8")
    parsed = yaml.safe_load(raw_text) or {}
    expanded = _expand_env_vars(parsed)

    file_config = JobsFileConfig.model_validate(expanded)
    if include_disabled:
        return list(file_config.jobs)
    return [j for j in file_config.jobs if j.enabled]


def _serialize_destination_for_yaml(dest: DestinationConfig) -> Dict[str, Any]:
    data = dest.model_dump(exclude_none=True)
    # Keep YAML concise by omitting default enabled=True unless False
    if data.get("enabled") is True:
        data.pop("enabled", None)
    return data


def add_or_update_job_destination_in_file(
    job_id: str,
    destination: DestinationConfig,
    config_path: Optional[Path] = None,
) -> Optional[Path]:
    """Add or update a destination entry inside a job's `destinations` list in jobs.yml."""
    target_file = get_active_jobs_file(config_path)
    if not target_file or not target_file.exists():
        return None

    raw = yaml.safe_load(target_file.read_text(encoding="utf-8")) or {}
    jobs_list = raw.get("jobs") or []
    target_job_dict = next((j for j in jobs_list if isinstance(j, dict) and j.get("id") == job_id), None)
    if target_job_dict is None:
        return None

    dest_list = target_job_dict.get("destinations")
    if not isinstance(dest_list, list) or not dest_list:
        # Preserve legacy Google Drive destination before appending new destinations
        dest_list = []
        if any(
            target_job_dict.get(k) is not None
            for k in ("parent_id", "gdrive_parent_folder_id", "credentials_file", "token_file", "target_folder")
        ):
            legacy_gdrive = GDriveDestinationConfig(
                id="gdrive_default",
                name=target_job_dict.get("target_folder") or "Google Drive",
                credentials_file=target_job_dict.get("credentials_file") or "credentials.json",
                token_file=target_job_dict.get("token_file") or "token.json",
                parent_id=target_job_dict.get("parent_id") or target_job_dict.get("gdrive_parent_folder_id"),
                target_folder=target_job_dict.get("target_folder"),
            )
            dest_list.append(_serialize_destination_for_yaml(legacy_gdrive))

    serialized = _serialize_destination_for_yaml(destination)
    updated = False
    for idx, existing in enumerate(dest_list):
        if isinstance(existing, dict) and existing.get("id") == destination.id:
            dest_list[idx] = serialized
            updated = True
            break
    if not updated:
        dest_list.append(serialized)

    target_job_dict["destinations"] = dest_list
    target_file.write_text(
        yaml.safe_dump(raw, sort_keys=False, allow_unicode=True, default_flow_style=False),
        encoding="utf-8",
    )
    return target_file


def remove_job_destination_in_file(
    job_id: str,
    destination_id: str,
    config_path: Optional[Path] = None,
) -> bool:
    """Remove a destination entry by ID from a job's `destinations` list in jobs.yml."""
    target_file = get_active_jobs_file(config_path)
    if not target_file or not target_file.exists():
        return False

    raw = yaml.safe_load(target_file.read_text(encoding="utf-8")) or {}
    jobs_list = raw.get("jobs") or []
    target_job_dict = next((j for j in jobs_list if isinstance(j, dict) and j.get("id") == job_id), None)
    if target_job_dict is None:
        return False

    dest_list = target_job_dict.get("destinations")
    if not isinstance(dest_list, list):
        return False

    new_list = [d for d in dest_list if not (isinstance(d, dict) and d.get("id") == destination_id)]
    if len(new_list) == len(dest_list):
        return False

    target_job_dict["destinations"] = new_list
    target_file.write_text(
        yaml.safe_dump(raw, sort_keys=False, allow_unicode=True, default_flow_style=False),
        encoding="utf-8",
    )
    return True


def reload_job_pipeline(job_id: str, config_path: Optional[Path] = None) -> Optional[Pipeline]:
    """Reload a job from jobs.yml and replace its registered pipeline in the orchestrator."""
    jobs_list = load_all_jobs(config_path=config_path)
    job = next((j for j in jobs_list if j.id == job_id), None)
    if job is None:
        return None
    pipeline = create_job_pipeline(job)
    return register_pipeline(pipeline, replace=True)
