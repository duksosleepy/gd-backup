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
from pydantic import BaseModel, Field, field_validator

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

    def model_post_init(self, __context: Any) -> None:
        if not self.name and self.path:
            clean_path = self.path.rstrip("\\/").replace("\\", "/")
            parts = [p for p in clean_path.split("/") if p]
            self.name = parts[-1] if parts else "source"


class JobConfig(BaseModel):
    """Configuration for an automated multi-destination backup job."""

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
        description="List of backup destinations (gdrive, s3, ssd, network)",
    )
    destination_email: Optional[str] = Field(
        default=None,
        description="Destination email address to notify when the job finishes",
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
        description="Expected number of files in the day folder (defaults to number of sources, minimum 2). If day folder already has this many files, upload flow is skipped.",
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

    def enabled_destinations(self) -> List[DestinationConfig]:
        """Return enabled destinations configured for this job."""
        return [d for d in self.destinations if d.enabled]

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

    parent_id: Optional[str] = Field(
        default=None,
        title="Folder parent id",
        description="Optional override for Google Drive parent folder ID",
    )
    credentials_file: Optional[str] = Field(
        default=None,
        title="Credential file",
        description="Optional override for Google OAuth client secrets JSON file",
    )
    destination_email: Optional[str] = Field(
        default=None,
        title="Destination email",
        description="Optional override for recipient email address",
    )
    destinations_filter: Optional[str] = Field(
        default=None,
        title="Destinations filter",
        description="Optional comma-separated destination IDs or types to run (leave blank for all)",
    )
    force_upload: bool = Field(
        default=False,
        title="Force upload",
        description="Bypass folder file count/existence checks and force upload",
    )


def make_job_run_params_class(job: JobConfig) -> type[JobRunParams]:
    """Create a JobRunParams subclass with job-specific defaults for the Web UI."""
    gdrive_dest = next(
        (d for d in job.enabled_destinations() if isinstance(d, GDriveDestinationConfig)),
        None,
    )
    default_parent = gdrive_dest.parent_id if gdrive_dest else None
    default_creds = (gdrive_dest.credentials_file or "credentials.json") if gdrive_dest else None
    default_email = job.destination_email

    class ConfiguredJobRunParams(JobRunParams):
        parent_id: Optional[str] = Field(
            default=default_parent,
            title="Folder parent id",
            description="Optional override for Google Drive parent folder ID",
        )
        credentials_file: Optional[str] = Field(
            default=default_creds,
            title="Credential file",
            description="Optional override for Google OAuth client secrets JSON file",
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
    """Build the Vietnamese email body for completed backup jobs."""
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
        params.parent_id.strip()
        if params and params.parent_id and params.parent_id.strip()
        else None
    )
    settings_parent_id = (
        settings.gdrive_folder_id.strip()
        if settings.gdrive_folder_id and settings.gdrive_folder_id.strip()
        else None
    )
    effective_parent_id = user_parent_id or dest.parent_id or settings_parent_id

    if user_parent_id and user_parent_id != dest.parent_id:
        try:
            updated_dest = dest.model_copy(update={"parent_id": user_parent_id})
            add_or_update_job_destination_in_file(current_job.id, updated_dest)
            dest = updated_dest
        except Exception as exc:
            log.warning("Failed to persist parent_id to jobs.yml: %s", exc)

    effective_creds_file = (
        params.credentials_file
        if params and params.credentials_file
        else (dest.credentials_file or str(settings.credentials_file))
    )
    effective_token_file = dest.token_file or str(settings.token_file)

    service = get_drive_service(
        settings,
        credentials_file=effective_creds_file,
        token_file=effective_token_file,
    )
    engine = DriveSyncEngine(service=service, log=log)

    backup_folder_id: Optional[str] = effective_parent_id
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
                log.info(
                    "[%s][%s] Folder already has %d files (expected %d); skipping '%s'.",
                    current_job.name,
                    dest.name,
                    len(remote_file_items),
                    expected_count,
                    local_file.name,
                )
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
                    (d for d in current_job.enabled_destinations() if d.id == dest.id),
                    None,
                )
                if matched_dest:
                    current_dest = matched_dest
        except Exception as exc:
            log.warning("Could not reload latest job config from disk: %s", exc)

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
    dest_tasks: List[Task],
    discover_task: Task,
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

        if context and hasattr(context, "get_output_data"):
            try:
                discover_out = context.get_output_data(discover_task.id)
                if isinstance(discover_out, dict) and discover_out.get("files"):
                    file_items = list(discover_out["files"])
            except Exception as e:
                log.warning("Could not retrieve discover output for %s: %s", discover_task.id, e)

            for dest_task in dest_tasks:
                try:
                    dest_out = context.get_output_data(dest_task.id)
                    if isinstance(dest_out, dict):
                        destination_results.append(dest_out)
                except Exception as e:
                    log.warning("Could not retrieve destination output for %s: %s", dest_task.id, e)

        if not file_items:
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
            (d for d in current_job.enabled_destinations() if isinstance(d, GDriveDestinationConfig)),
            None,
        )
        effective_creds_file = (
            params.credentials_file
            if params and params.credentials_file
            else ((gdrive_dest.credentials_file if gdrive_dest else None) or str(settings.credentials_file))
        )
        effective_token_file = (
            (gdrive_dest.token_file if gdrive_dest else None) or str(settings.token_file)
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
    """Construct a runnable multi-destination Pipeline for the specified JobConfig."""
    if not job.sources:
        raise ValueError(f"Job '{job.id}' has no source directories configured.")

    enabled_destinations = job.enabled_destinations()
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

    dest_summary = ", ".join(d.type for d in enabled_destinations)
    return Pipeline(
        id=job.id,
        name=job.name,
        description=job.description or f"Automated multi-destination backup for {job.name} ({dest_summary}).",
        tasks=tasks,
        params=make_job_run_params_class(job),
        triggers=triggers,
        fail_fast=False,
    )


DEFAULT_JOBS_YAML = """# GD Backup Jobs Configuration
# Add any number of custom backup jobs below.
jobs:
  - id: "L60SANGTAM"
    name: "L60SANGTAM"
    description: "Backup latest .zip from L60SANGTAM_HRM and L60SANGTAM databases"
    destination_email: "nguyenvankhan.itc@mail.com"
    cron: "0 5 * * *" # Daily at 5:00 AM
    enabled: true
    sources:
      - name: "L60SANGTAM_HRM"
        path: 'E:\\\\LINKQ\\\\Database\\\\BACKUP\\\\SQL2017EN\\\\L60SANGTAM_HRM'
        pattern: "*.zip"
      - name: "L60SANGTAM"
        path: 'E:\\\\LINKQ\\\\Database\\\\BACKUP\\\\SQL2017EN\\\\L60SANGTAM'
        pattern: "*.zip"
    destinations:
      - type: "gdrive"
        id: "gdrive_default"
        name: "Google Drive"
        credentials_file: "credentials.json"
        token_file: "token.json"
        parent_id: ""
"""


def get_active_jobs_file(config_path: Optional[Path] = None) -> Path:
    """Determine the active jobs configuration file path (jobs.yml)."""
    if config_path and config_path.exists():
        return config_path

    default_path = Path("jobs.yml")
    if not default_path.exists():
        default_path.write_text(DEFAULT_JOBS_YAML, encoding="utf-8")
    return default_path


def update_job_destination_email_in_file(
    job_id: str, new_email: str, config_path: Optional[Path] = None
) -> Optional[Path]:
    """Update or insert destination_email for a given job in jobs.yml file."""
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
    for idx in range(job_start, job_end):
        if lines[idx].strip().startswith("destination_email:"):
            found_idx = idx
            break

    new_line = f'    destination_email: "{new_email}"\n'
    if found_idx != -1:
        lines[found_idx] = new_line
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
    if not isinstance(dest_list, list):
        dest_list = []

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
