from pathlib import Path
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
import pytest

from core.api import app
from drive_sync import SyncSummary, compute_file_md5
from jobs import (
    JobConfig,
    add_or_update_job_destination_in_file,
    create_job_pipeline,
    load_all_jobs,
    make_destination_backup_task,
    make_discover_sources_task,
    remove_job_destination_in_file,
)
from storage.destinations import (
    FilesystemSyncEngine,
    GDriveDestinationConfig,
    NetworkDestinationConfig,
    S3DestinationConfig,
    S3SyncEngine,
    SSDDestinationConfig,
)
from storage.discovery import DetectedSSDDevice, StorageDiscoveryService


def test_load_multi_destination_job_with_env_expansion(tmp_path, monkeypatch):
    monkeypatch.setenv("TEST_S3_KEY", "AKIA_TEST_123")
    monkeypatch.setenv("TEST_S3_SECRET", "SECRET_XYZ")

    yml = tmp_path / "jobs.yml"
    yml.write_text(
        """jobs:
  - id: "MULTI_JOB"
    name: "Multi Job"
    cron: "0 5 * * *"
    destination_email: "ops@example.com"
    sources:
      - name: "DB1"
        path: "/tmp/db1"
        pattern: "*.zip"
    destinations:
      - type: "gdrive"
        name: "Primary Drive"
        parent_id: "FOLDER_123"
      - type: "s3"
        name: "AWS S3"
        bucket: "my-backup-bucket"
        prefix: "MULTI_JOB"
        region: "ap-southeast-1"
        access_key_id: "${TEST_S3_KEY}"
        secret_access_key: "${TEST_S3_SECRET}"
        storage_class: "STANDARD_IA"
      - type: "ssd"
        name: "Samsung T7"
        volume_serial: "A4B2-91C0"
        subfolder: "Backups"
        when_unavailable: "skip"
      - type: "network"
        name: "Office NAS"
        unc_path: '\\\\192.168.1.50\\Backups'
        subfolder: "DB"
        when_unavailable: "fail"
""",
        encoding="utf-8",
    )

    jobs = load_all_jobs(yml)
    assert len(jobs) == 1
    job = jobs[0]
    assert len(job.destinations) == 4
    assert isinstance(job.destinations[0], GDriveDestinationConfig)
    assert isinstance(job.destinations[1], S3DestinationConfig)
    assert job.destinations[1].access_key_id == "AKIA_TEST_123"
    assert job.destinations[1].secret_access_key == "SECRET_XYZ"
    assert isinstance(job.destinations[2], SSDDestinationConfig)
    assert job.destinations[2].volume_serial == "A4B2-91C0"
    assert isinstance(job.destinations[3], NetworkDestinationConfig)
    assert job.destinations[3].unc_path == r"\\192.168.1.50\Backups"


def test_create_multi_destination_pipeline_fanout_and_fail_fast_false():
    job = JobConfig(
        id="MULTI",
        name="Multi Backup",
        destination_email="ops@example.com",
        sources=[r"/tmp/src1", r"/tmp/src2"],
        destinations=[
            GDriveDestinationConfig(id="gd1", parent_id="PID1"),
            S3DestinationConfig(id="s3_1", bucket="bkt", prefix="p"),
            SSDDestinationConfig(id="ssd_1", volume_serial="1111-2222"),
        ],
    )

    pipeline = create_job_pipeline(job)
    assert pipeline.fail_fast is False
    # 1 discover + 3 destination tasks + 1 email = 5 tasks
    assert len(pipeline.tasks) == 5

    discover_id = "multi_discover_sources"
    email_id = "multi_email_notification"
    dest_ids = [t.id for t in pipeline.tasks if "_dest_" in t.id]
    assert len(dest_ids) == 3

    for dest_id in dest_ids:
        assert discover_id in pipeline.upstream_of(dest_id)
        assert email_id in pipeline.downstream_of(dest_id)


def test_s3_sync_engine_upload_and_md5_skip(tmp_path):
    local_file = tmp_path / "db_2026.zip"
    local_file.write_bytes(b"zip-payload-content")
    local_md5 = compute_file_md5(local_file)

    mock_client = MagicMock()
    paginator = MagicMock()
    paginator.paginate.return_value = [{"Contents": []}]
    mock_client.get_paginator.return_value = paginator

    cfg = S3DestinationConfig(bucket="my-bucket", prefix="L60", storage_class="STANDARD_IA")
    engine = S3SyncEngine(config=cfg, client=mock_client)

    prefix = engine.build_target_prefix("12", "17")
    assert prefix == "L60/12/17"

    remote_objects = engine.list_objects_in_prefix(prefix)
    summary = SyncSummary(source_path=str(local_file))
    status = engine.sync_file(local_file, prefix, remote_objects, summary)

    assert status == "uploaded"
    assert summary.files_uploaded == 1
    mock_client.upload_file.assert_called_once()
    upload_kwargs = mock_client.upload_file.call_args.kwargs
    assert upload_kwargs["Bucket"] == "my-bucket"
    assert upload_kwargs["Key"] == "L60/12/17/db_2026.zip"
    assert upload_kwargs["ExtraArgs"]["Metadata"]["local-md5"] == local_md5
    assert upload_kwargs["ExtraArgs"]["StorageClass"] == "STANDARD_IA"

    # Second run: object exists with matching local-md5 metadata -> skips
    mock_client.upload_file.reset_mock()
    mock_client.head_object.return_value = {"Metadata": {"local-md5": local_md5}}
    summary2 = SyncSummary(source_path=str(local_file))
    status2 = engine.sync_file(local_file, prefix, remote_objects, summary2)
    assert status2 == "skipped"
    assert summary2.files_skipped == 1
    mock_client.upload_file.assert_not_called()

    # Force upload overwrites even when metadata matches
    summary3 = SyncSummary(source_path=str(local_file))
    status3 = engine.sync_file(local_file, prefix, remote_objects, summary3, force_upload=True)
    assert status3 == "updated"
    assert summary3.files_updated == 1
    mock_client.upload_file.assert_called_once()


def test_filesystem_engine_ssd_copy_and_unavailable_policy(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    backup_file = src_dir / "hrm_2026.zip"
    backup_file.write_bytes(b"backup-data-123")

    ssd_mount = tmp_path / "ssd_mount"
    ssd_mount.mkdir()

    fake_win = MagicMock()
    fake_win.is_available.return_value = True
    fake_win.list_ssd_drives.return_value = [
        DetectedSSDDevice(
            id="ssd:A4B2-91C0",
            drive_letter="F:",
            root_path=str(ssd_mount),
            volume_label="BackupSSD",
            volume_serial="A4B2-91C0",
            is_ssd=True,
            online=True,
        )
    ]
    discovery = StorageDiscoveryService(win_discoverer=fake_win)
    fs_engine = FilesystemSyncEngine(discovery=discovery)

    ssd_cfg = SSDDestinationConfig(
        volume_serial="A4B2-91C0",
        subfolder="DB_Backups",
        when_unavailable="skip",
    )
    target_dir = fs_engine.resolve_ssd_target_dir(ssd_cfg, month_name="12", day_name="17")
    assert target_dir == ssd_mount / "DB_Backups" / "12" / "17"

    existing = fs_engine.list_existing_files(target_dir)
    summary = SyncSummary(source_path=str(backup_file))
    status = fs_engine.copy_file(backup_file, target_dir, existing, summary)
    assert status == "uploaded"
    copied_file = target_dir / "hrm_2026.zip"
    assert copied_file.exists()
    assert copied_file.read_bytes() == b"backup-data-123"

    # Unplugged SSD with when_unavailable='skip' returns skipped without raising
    fake_win.list_ssd_drives.return_value = []
    monkeypatch.setattr("storage.destinations.storage_discovery", discovery)

    job = JobConfig(
        id="SSD_JOB",
        name="SSD Job",
        sources=[str(src_dir)],
        destinations=[ssd_cfg],
    )
    discover_task = make_discover_sources_task(job)
    dest_task = make_destination_backup_task(job, ssd_cfg, discover_task=discover_task)
    res_skip = dest_task.run()
    assert res_skip["status"] == "skipped"

    # Unplugged SSD with when_unavailable='fail' raises RuntimeError
    ssd_fail_cfg = SSDDestinationConfig(
        volume_serial="A4B2-91C0",
        subfolder="DB_Backups",
        when_unavailable="fail",
    )
    dest_fail_task = make_destination_backup_task(job, ssd_fail_cfg, discover_task=discover_task)
    with pytest.raises(RuntimeError, match="unavailable"):
        dest_fail_task.run()


def test_add_and_remove_job_destination(tmp_path):
    yml = tmp_path / "jobs.yml"
    yml.write_text(
        """jobs:
  - id: "L60SANGTAM"
    name: "L60SANGTAM"
    sources:
      - path: 'E:\\Test'
    destinations:
      - type: "gdrive"
        id: "gdrive_default"
        credentials_file: "credentials.json"
        token_file: "token.json"
        parent_id: "DRIVE_ROOT_1"
""",
        encoding="utf-8",
    )

    ssd_dest = SSDDestinationConfig(
        id="ssd_a4b2_91c0",
        name="Samsung T7",
        volume_serial="A4B2-91C0",
        drive_letter="F:",
        subfolder="Backups",
    )
    add_or_update_job_destination_in_file("L60SANGTAM", ssd_dest, config_path=yml)

    jobs = load_all_jobs(yml)
    assert len(jobs) == 1
    dests = jobs[0].destinations
    assert len(dests) == 2
    assert dests[0].type == "gdrive"
    assert dests[0].parent_id == "DRIVE_ROOT_1"
    assert dests[1].type == "ssd"
    assert dests[1].volume_serial == "A4B2-91C0"

    removed = remove_job_destination_in_file("L60SANGTAM", "ssd_a4b2_91c0", config_path=yml)
    assert removed is True
    jobs_after = load_all_jobs(yml)
    assert len(jobs_after[0].destinations) == 1
    assert jobs_after[0].destinations[0].type == "gdrive"


def test_storage_api_endpoints_and_secret_redaction(tmp_path, monkeypatch):
    yml = tmp_path / "jobs.yml"
    yml.write_text(
        """jobs:
  - id: "TEST_API_JOB"
    name: "Test API Job"
    sources:
      - path: "/tmp/src"
    destinations:
      - type: "s3"
        id: "s3_primary"
        bucket: "bucket-1"
        secret_access_key: "SUPER_SECRET"
""",
        encoding="utf-8",
    )

    import core.api.routers.storage as storage_router_mod
    import jobs as jobs_mod

    monkeypatch.setattr(jobs_mod, "get_active_jobs_file", lambda config_path=None: yml)
    monkeypatch.setattr(storage_router_mod, "reload_job_pipeline", lambda job_id: None)

    client = TestClient(app)

    # 1. GET /api/storage/devices
    resp_devices = client.get("/api/storage/devices")
    assert resp_devices.status_code == 200
    body = resp_devices.json()
    assert "ssd_drives" in body
    assert "network_shares" in body
    assert len(body["s3_destinations"]) == 1
    assert body["s3_destinations"][0]["bucket"] == "bucket-1"

    # 2. GET /api/storage/jobs redacts secret_access_key
    resp_jobs = client.get("/api/storage/jobs")
    assert resp_jobs.status_code == 200
    jobs_data = resp_jobs.json()
    assert jobs_data[0]["destinations"][0]["secret_access_key"] == "***"

    # 3. POST /api/storage/jobs/{job_id}/destinations attaches an SSD
    resp_attach = client.post(
        "/api/storage/jobs/TEST_API_JOB/destinations",
        json={
            "type": "ssd",
            "id": "ssd_test",
            "name": "External SSD",
            "volume_serial": "DEAD-BEEF",
            "drive_letter": "F:",
            "subfolder": "DB",
        },
    )
    assert resp_attach.status_code == 200
    assert len(resp_attach.json()["destinations"]) == 2

    # 4. DELETE /api/storage/jobs/{job_id}/destinations/{dest_id}
    resp_del = client.delete("/api/storage/jobs/TEST_API_JOB/destinations/ssd_test")
    assert resp_del.status_code == 200
    assert resp_del.json()["ok"] is True

    # 5. POST /api/storage/network/test rejects invalid UNC cleanly
    resp_net = client.post("/api/storage/network/test", json={"unc_path": "not-a-unc-path"})
    assert resp_net.status_code == 200
    assert resp_net.json()["online"] is False
    assert "Invalid UNC" in resp_net.json()["error"]
