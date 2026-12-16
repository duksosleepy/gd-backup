import asyncio
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from core.api.authentication import NeedsAuth
from storage.destinations import (
    DestinationConfig,
    S3DestinationConfig,
    test_s3_connection,
)
from storage.discovery import (
    DetectedNetworkShare,
    StorageInventoryResponse,
    storage_discovery,
    storage_watcher,
)

router = APIRouter(prefix="/storage", tags=["Storage"], dependencies=[NeedsAuth])

_REDACTED_KEYS = {"secret_access_key", "session_token", "password"}


def reload_job_pipeline(job_id: str):
    from jobs import reload_job_pipeline as _reload_job_pipeline

    return _reload_job_pipeline(job_id)


def _sanitize_destination(dest: DestinationConfig) -> Dict[str, Any]:
    data = dest.model_dump(mode="json")
    for key in _REDACTED_KEYS:
        if key in data and data[key]:
            data[key] = "***"
    return data


class NetworkShareTestRequest(BaseModel):
    unc_path: str = Field(description=r"Windows UNC path (e.g. \\192.168.1.50\Backups)")
    username: Optional[str] = None
    password: Optional[str] = None


class S3TestRequest(BaseModel):
    job_id: Optional[str] = None
    destination_id: Optional[str] = None
    bucket: Optional[str] = None
    prefix: str = ""
    region: Optional[str] = None
    endpoint_url: Optional[str] = None
    access_key_id: Optional[str] = None
    secret_access_key: Optional[str] = None
    profile_name: Optional[str] = None


class JobDestinationSummary(BaseModel):
    id: str
    name: str
    enabled: bool
    destinations: List[Dict[str, Any]]


@router.get("/devices", description="Discover plugged SSDs, Windows LAN shares, and configured S3 destinations")
async def get_storage_devices() -> StorageInventoryResponse:
    return await asyncio.to_thread(storage_discovery.get_inventory, True)


@router.post("/refresh", description="Rescan storage devices and broadcast updates over WebSocket")
async def refresh_storage_devices() -> StorageInventoryResponse:
    return await storage_watcher.refresh_and_emit(force_emit=True)


@router.post("/network/test", description="Test and register a Windows network (UNC) folder")
async def test_network_share(body: NetworkShareTestRequest) -> DetectedNetworkShare:
    result = await asyncio.to_thread(
        storage_discovery.test_network_share,
        body.unc_path,
        body.username,
        body.password,
    )
    await storage_watcher.refresh_and_emit(force_emit=True)
    return result


@router.post("/s3/test", description="Test connectivity to an S3 or S3-compatible bucket")
async def test_s3_destination(body: S3TestRequest) -> Dict[str, Any]:
    from jobs import load_all_jobs

    s3_cfg: Optional[S3DestinationConfig] = None

    if body.job_id:
        jobs = load_all_jobs(include_disabled=True)
        job = next((j for j in jobs if j.id == body.job_id), None)
        if not job:
            raise HTTPException(404, f"Job '{body.job_id}' not found")
        for dest in job.effective_destinations():
            if isinstance(dest, S3DestinationConfig) and (
                not body.destination_id or dest.id == body.destination_id
            ):
                s3_cfg = dest
                break
        if not s3_cfg:
            raise HTTPException(404, f"S3 destination '{body.destination_id}' not found in job '{body.job_id}'")
    elif body.bucket:
        s3_cfg = S3DestinationConfig(
            bucket=body.bucket,
            prefix=body.prefix,
            region=body.region,
            endpoint_url=body.endpoint_url,
            access_key_id=body.access_key_id,
            secret_access_key=body.secret_access_key,
            profile_name=body.profile_name,
        )
    else:
        raise HTTPException(422, "Provide either job_id (with optional destination_id) or bucket.")

    return await asyncio.to_thread(test_s3_connection, s3_cfg)


@router.get("/jobs", description="List jobs and their configured destinations (secrets redacted)")
async def list_job_destinations() -> List[JobDestinationSummary]:
    from jobs import load_all_jobs

    jobs = load_all_jobs(include_disabled=True)
    return [
        JobDestinationSummary(
            id=job.id,
            name=job.name,
            enabled=job.enabled,
            destinations=[_sanitize_destination(d) for d in job.effective_destinations()],
        )
        for job in jobs
    ]


@router.post("/jobs/{job_id}/destinations", description="Attach or update a destination on a job in jobs.yml")
async def attach_job_destination(job_id: str, destination: DestinationConfig) -> JobDestinationSummary:
    from jobs import add_or_update_job_destination_in_file, load_all_jobs

    updated_path = add_or_update_job_destination_in_file(job_id, destination)
    if not updated_path:
        raise HTTPException(404, f"Job '{job_id}' not found in jobs.yml")

    reload_job_pipeline(job_id)
    await storage_watcher.refresh_and_emit(force_emit=True)

    jobs = load_all_jobs(include_disabled=True)
    job = next((j for j in jobs if j.id == job_id), None)
    if not job:
        raise HTTPException(404, f"Job '{job_id}' not found after update")

    return JobDestinationSummary(
        id=job.id,
        name=job.name,
        enabled=job.enabled,
        destinations=[_sanitize_destination(d) for d in job.effective_destinations()],
    )


@router.delete("/jobs/{job_id}/destinations/{destination_id}", description="Remove a destination from a job in jobs.yml")
async def delete_job_destination(job_id: str, destination_id: str) -> Dict[str, Any]:
    from jobs import remove_job_destination_in_file

    removed = remove_job_destination_in_file(job_id, destination_id)
    if not removed:
        raise HTTPException(404, f"Destination '{destination_id}' not found on job '{job_id}'")

    reload_job_pipeline(job_id)
    await storage_watcher.refresh_and_emit(force_emit=True)
    return {"ok": True, "job_id": job_id, "destination_id": destination_id}
