from pathlib import Path
import time
from unittest.mock import MagicMock
import pytest

from jobs import (
    JobConfig,
    JobRunParams,
    SourceFolderConfig,
    create_job_pipeline,
    find_latest_matching_file,
    load_all_jobs,
    make_destination_backup_task,
    make_discover_sources_task,
    make_job_run_params_class,
)
from storage.destinations import GDriveDestinationConfig


def test_source_folder_config_defaults():
    src = SourceFolderConfig(path=r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM_HRM")
    assert src.pattern == "*.zip"
    assert src.name == "L60SANGTAM_HRM"

    custom = SourceFolderConfig(
        path=r"E:\Custom\Path",
        pattern="*.bak",
        name="CustomDB",
    )
    assert custom.pattern == "*.bak"
    assert custom.name == "CustomDB"


def test_job_config_with_gdrive_destination():
    job = JobConfig(
        id="L60SANGTAM",
        name="L60SANGTAM",
        schedule_hours=12,
        sources=[
            r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM_HRM",
            r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM",
        ],
        destinations=[
            GDriveDestinationConfig(
                credentials_file="my_creds.json",
                token_file="my_token.json",
                parent_id="FOLDER_1",
            )
        ],
    )
    assert job.id == "L60SANGTAM"
    assert len(job.sources) == 2
    assert job.sources[0].name == "L60SANGTAM_HRM"
    assert job.sources[1].name == "L60SANGTAM"
    assert len(job.destinations) == 1
    assert job.destinations[0].credentials_file == "my_creds.json"
    assert job.destinations[0].token_file == "my_token.json"
    assert job.destinations[0].parent_id == "FOLDER_1"


def test_find_latest_matching_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        find_latest_matching_file(tmp_path / "missing", "*.zip")

    test_dir = tmp_path / "backups"
    test_dir.mkdir()
    with pytest.raises(FileNotFoundError):
        find_latest_matching_file(test_dir, "*.zip")

    file1 = test_dir / "backup_2026_01_01.zip"
    file1.write_text("old")

    time.sleep(0.05)

    file2 = test_dir / "backup_2026_01_02.ZIP"
    file2.write_text("new")

    file3 = test_dir / "backup_2026_01_03.txt"
    file3.write_text("txt")

    latest = find_latest_matching_file(test_dir, "*.zip")
    assert latest.name == "backup_2026_01_02.ZIP"


def test_create_job_pipeline():
    job = JobConfig(
        id="L60SANGTAM",
        name="L60SANGTAM",
        schedule_hours=24,
        sources=[
            SourceFolderConfig(
                name="L60SANGTAM_HRM",
                path=r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM_HRM",
            ),
            SourceFolderConfig(
                name="L60SANGTAM",
                path=r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM",
            ),
        ],
        destinations=[GDriveDestinationConfig(id="gd_main", parent_id="PID_1")],
    )
    pipeline = create_job_pipeline(job)
    assert pipeline.id == "L60SANGTAM"
    assert pipeline.name == "L60SANGTAM"
    assert pipeline.fail_fast is False
    assert len(pipeline.tasks) == 2
    assert pipeline.tasks[0].id == "l60sangtam_discover_sources"
    assert pipeline.tasks[1].id == "l60sangtam_dest_0_gd_main"
    assert pipeline.downstream_of(pipeline.tasks[0].id) == {pipeline.tasks[1].id}
    assert len(pipeline.triggers) == 1
    assert pipeline.triggers[0].id == "scheduled_sync"


def test_create_job_pipeline_with_cron():
    job = JobConfig(
        id="L60SANGTAM",
        name="L60SANGTAM",
        cron="0 5 * * *",
        sources=[
            SourceFolderConfig(
                name="L60SANGTAM_HRM",
                path=r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM_HRM",
            ),
            SourceFolderConfig(
                name="L60SANGTAM",
                path=r"E:\LINKQ\Database\BACKUP\SQL2017EN\L60SANGTAM",
            ),
        ],
        destinations=[GDriveDestinationConfig(id="gd_main")],
    )
    pipeline = create_job_pipeline(job)
    assert pipeline.id == "L60SANGTAM"
    assert len(pipeline.triggers) == 1
    assert pipeline.triggers[0].id == "cron_trigger"
    assert "Daily at 5:00 AM" in pipeline.triggers[0].name


def test_load_all_jobs_from_jobs_yml_root():
    jobs = load_all_jobs(Path("jobs.yml"))
    assert len(jobs) >= 1
    l60 = next((j for j in jobs if j.id == "L60SANGTAM"), None)
    assert l60 is not None
    assert l60.name == "L60SANGTAM"
    assert l60.cron == "0 5 * * *"
    assert len(l60.sources) == 2
    assert len(l60.destinations) >= 1
    assert l60.destinations[0].type == "gdrive"
    assert l60.destinations[0].credentials_file == "credentials.json"


def test_current_month_folder_name_utc7():
    from datetime import datetime, timezone
    from jobs import current_month_folder_name

    now = datetime(2026, 10, 31, 20, 0, tzinfo=timezone.utc)
    assert current_month_folder_name("%m", now) == "11"


def test_current_day_folder_name_utc7():
    from datetime import datetime, timezone
    from jobs import current_day_folder_name

    now = datetime(2026, 11, 19, 20, 0, tzinfo=timezone.utc)
    assert current_day_folder_name("%d", now) == "20"


def test_month_and_day_folder_hierarchy():
    from drive_sync import DriveSyncEngine

    service = MagicMock()
    service.files().list().execute.side_effect = [
        {"files": [{"id": "MONTH_ID", "name": "11"}]},
        {"files": [{"id": "DAY_ID", "name": "20"}]},
    ]
    engine = DriveSyncEngine(service=service)

    month_id = engine.get_or_create_subfolder("11", "PARENT_ID")
    assert month_id == "MONTH_ID"

    day_id = engine.get_or_create_subfolder("20", month_id)
    assert day_id == "DAY_ID"


def test_job_run_params_fields():
    fields = JobRunParams.model_fields
    assert "parent_id" in fields
    assert "credentials_file" in fields
    assert "destinations_filter" in fields
    assert "force_upload" in fields
    assert "gdrive_parent_folder_id" not in fields
    assert "target_folder" not in fields
    assert fields["parent_id"].title == "Folder parent id"
    assert fields["credentials_file"].title == "Credential file"


def test_make_job_run_params_class_defaults():
    job = JobConfig(
        id="JOB_DEFAULT_TEST",
        name="Job Default Test",
        sources=[r"E:\Test"],
        destinations=[
            GDriveDestinationConfig(
                parent_id="PRESET_FOLDER_ID",
                credentials_file="custom_creds.json",
            )
        ],
    )
    param_cls = make_job_run_params_class(job)
    assert param_cls.model_fields["parent_id"].default == "PRESET_FOLDER_ID"
    assert param_cls.model_fields["credentials_file"].default == "custom_creds.json"

    instance = param_cls()
    assert instance.parent_id == "PRESET_FOLDER_ID"


def test_automated_and_manual_run_parent_id_consistency(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "backup_2026.zip").write_text("content")

    config_file = tmp_path / "jobs.yml"
    config_file.write_text(
        f"""jobs:
  - id: "L60SANGTAM"
    name: "L60SANGTAM"
    sources:
      - path: "{str(src_dir)}"
        pattern: "*.zip"
    destinations:
      - type: "gdrive"
        id: "gdrive_default"
        parent_id: "FOLDER_CONSISTENT_123"
""",
        encoding="utf-8",
    )

    mock_service = MagicMock()
    mock_service.files().list().execute.return_value = {"files": []}
    mock_engine = MagicMock()
    mock_engine.get_or_create_subfolder.side_effect = lambda folder_name, parent_id: f"{parent_id}/{folder_name}"
    mock_engine.list_remote_files.return_value = {}
    mock_engine.sync_file.return_value = {"status": "uploaded"}

    monkeypatch.setattr("jobs.get_drive_service", lambda *args, **kwargs: mock_service)
    monkeypatch.setattr("jobs.DriveSyncEngine", lambda *args, **kwargs: mock_engine)
    monkeypatch.setattr("jobs.get_active_jobs_file", lambda config_path=None: config_file)

    gd_dest = GDriveDestinationConfig(id="gdrive_default", parent_id="FOLDER_CONSISTENT_123")
    job = JobConfig(
        id="L60SANGTAM",
        name="L60SANGTAM",
        sources=[SourceFolderConfig(path=str(src_dir), pattern="*.zip")],
        destinations=[gd_dest],
    )
    discover_task = make_discover_sources_task(job)
    task = make_destination_backup_task(job, gd_dest, discover_task=discover_task)

    # 1. Automated run reads parent_id from jobs.yml
    task.run(params=None)
    first_call_parent_id = mock_engine.get_or_create_subfolder.call_args_list[0][1]["parent_id"]
    assert first_call_parent_id == "FOLDER_CONSISTENT_123"

    mock_engine.get_or_create_subfolder.reset_mock()

    # 2. Manual run with explicit parent_id override persists it into jobs.yml
    manual_params = JobRunParams(parent_id="NEW_MANUAL_FOLDER_789")
    task.run(params=manual_params)
    first_call_manual = mock_engine.get_or_create_subfolder.call_args_list[0][1]["parent_id"]
    assert first_call_manual == "NEW_MANUAL_FOLDER_789"

    saved_jobs = load_all_jobs(config_file)
    assert saved_jobs[0].destinations[0].parent_id == "NEW_MANUAL_FOLDER_789"

    mock_engine.get_or_create_subfolder.reset_mock()

    # 3. Subsequent automated run picks up persisted parent_id
    task.run(params=None)
    first_call_subsequent = mock_engine.get_or_create_subfolder.call_args_list[0][1]["parent_id"]
    assert first_call_subsequent == "NEW_MANUAL_FOLDER_789"


def test_job_scheduler_registration_and_trigger_active():
    from core import register_pipeline, orchestrator

    job = JobConfig(
        id="SCHED_TEST_JOB",
        name="Scheduler Test Job",
        cron="0 5 * * *",
        sources=[r"E:\Test"],
        destinations=[GDriveDestinationConfig(id="gd", parent_id="PID_TEST")],
    )
    pipeline = create_job_pipeline(job)
    assert len(pipeline.triggers) == 1
    assert pipeline.triggers[0].id == "cron_trigger"

    registered = register_pipeline(pipeline)
    assert registered.id == "SCHED_TEST_JOB"

    job_entry = orchestrator.get_job("SCHED_TEST_JOB", "cron_trigger")
    assert job_entry is not None
    assert job_entry.id == "SCHED_TEST_JOB: cron_trigger"


def test_month_day_folder_skip_when_two_files_exist(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "db_backup_20261120.zip").write_text("dummy backup")

    mock_service = MagicMock()
    mock_engine = MagicMock()
    mock_engine.get_or_create_subfolder.side_effect = lambda folder_name, parent_id: f"{parent_id}/{folder_name}"
    mock_engine.list_remote_files.return_value = {
        "file1.zip": {"id": "1", "name": "file1.zip", "mimeType": "application/zip"},
        "file2.zip": {"id": "2", "name": "file2.zip", "mimeType": "application/zip"},
    }

    monkeypatch.setattr("jobs.get_drive_service", lambda *args, **kwargs: mock_service)
    monkeypatch.setattr("jobs.DriveSyncEngine", lambda *args, **kwargs: mock_engine)

    gd_dest = GDriveDestinationConfig(id="gd", parent_id="ROOT_PID")
    job = JobConfig(
        id="TEST_GDRIVE_SKIP_1",
        name="TEST_GDRIVE_SKIP_1",
        sources=[SourceFolderConfig(path=str(src_dir), pattern="*.zip")],
        destinations=[gd_dest],
    )
    discover_task = make_discover_sources_task(job)
    task = make_destination_backup_task(job, gd_dest, discover_task=discover_task)

    res = task.run()
    assert res["status"] == "skipped"
    assert res["files"][0]["reason"] == "daily_count_reached"
    mock_engine.sync_file.assert_not_called()


def test_month_day_folder_skip_when_file_already_in_folder(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "db_backup_20261120.zip").write_text("dummy backup")

    mock_service = MagicMock()
    mock_engine = MagicMock()
    mock_engine.get_or_create_subfolder.side_effect = lambda folder_name, parent_id: f"{parent_id}/{folder_name}"
    mock_engine.list_remote_files.return_value = {
        "db_backup_20261120.zip": {
            "id": "1",
            "name": "db_backup_20261120.zip",
            "mimeType": "application/zip",
        },
    }

    monkeypatch.setattr("jobs.get_drive_service", lambda *args, **kwargs: mock_service)
    monkeypatch.setattr("jobs.DriveSyncEngine", lambda *args, **kwargs: mock_engine)

    gd_dest = GDriveDestinationConfig(id="gd", parent_id="ROOT_PID")
    job = JobConfig(
        id="TEST_GDRIVE_SKIP_1",
        name="TEST_GDRIVE_SKIP_1",
        expected_daily_files=2,
        sources=[SourceFolderConfig(path=str(src_dir), pattern="*.zip")],
        destinations=[gd_dest],
    )
    discover_task = make_discover_sources_task(job)
    task = make_destination_backup_task(job, gd_dest, discover_task=discover_task)

    res = task.run()
    assert res["status"] == "skipped"
    assert res["files"][0]["reason"] == "already_exists"
    mock_engine.sync_file.assert_not_called()


def test_month_day_folder_uploads_when_less_than_two_files_and_new_file(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "db_backup_20261120.zip").write_text("dummy backup")

    mock_service = MagicMock()
    mock_engine = MagicMock()
    mock_engine.get_or_create_subfolder.side_effect = lambda folder_name, parent_id: f"{parent_id}/{folder_name}"
    mock_engine.list_remote_files.return_value = {
        "hrm_backup_20261120.zip": {
            "id": "1",
            "name": "hrm_backup_20261120.zip",
            "mimeType": "application/zip",
        },
    }

    def mock_sync(local_file, parent_folder_id, remote_files, summary):
        summary.files_uploaded += 1

    mock_engine.sync_file.side_effect = mock_sync

    monkeypatch.setattr("jobs.get_drive_service", lambda *args, **kwargs: mock_service)
    monkeypatch.setattr("jobs.DriveSyncEngine", lambda *args, **kwargs: mock_engine)

    gd_dest = GDriveDestinationConfig(id="gd", parent_id="ROOT_PID")
    job = JobConfig(
        id="TEST_GDRIVE_SKIP_1",
        name="TEST_GDRIVE_SKIP_1",
        expected_daily_files=2,
        sources=[SourceFolderConfig(path=str(src_dir), pattern="*.zip")],
        destinations=[gd_dest],
    )
    discover_task = make_discover_sources_task(job)
    task = make_destination_backup_task(job, gd_dest, discover_task=discover_task)

    res = task.run()
    assert res["status"] == "uploaded"
    mock_engine.sync_file.assert_called_once()


def test_month_day_folder_subfolders_ignored_in_file_count(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "db_backup_20261120.zip").write_text("dummy backup")

    mock_service = MagicMock()
    mock_engine = MagicMock()
    mock_engine.get_or_create_subfolder.side_effect = lambda folder_name, parent_id: f"{parent_id}/{folder_name}"
    mock_engine.list_remote_files.return_value = {
        "subfolder1": {"id": "f1", "name": "subfolder1", "mimeType": "application/vnd.google-apps.folder"},
        "subfolder2": {"id": "f2", "name": "subfolder2", "mimeType": "application/vnd.google-apps.folder"},
    }

    def mock_sync(local_file, parent_folder_id, remote_files, summary):
        summary.files_uploaded += 1

    mock_engine.sync_file.side_effect = mock_sync

    monkeypatch.setattr("jobs.get_drive_service", lambda *args, **kwargs: mock_service)
    monkeypatch.setattr("jobs.DriveSyncEngine", lambda *args, **kwargs: mock_engine)

    gd_dest = GDriveDestinationConfig(id="gd", parent_id="ROOT_PID")
    job = JobConfig(
        id="TEST_GDRIVE_SKIP_1",
        name="TEST_GDRIVE_SKIP_1",
        sources=[SourceFolderConfig(path=str(src_dir), pattern="*.zip")],
        destinations=[gd_dest],
    )
    discover_task = make_discover_sources_task(job)
    task = make_destination_backup_task(job, gd_dest, discover_task=discover_task)

    res = task.run()
    assert res["status"] == "uploaded"
    mock_engine.sync_file.assert_called_once()


def test_month_day_folder_force_upload_bypasses_check(tmp_path, monkeypatch):
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "db_backup_20261120.zip").write_text("dummy backup")

    mock_service = MagicMock()
    mock_engine = MagicMock()
    mock_engine.get_or_create_subfolder.side_effect = lambda folder_name, parent_id: f"{parent_id}/{folder_name}"
    mock_engine.list_remote_files.return_value = {
        "file1.zip": {"id": "1", "name": "file1.zip", "mimeType": "application/zip"},
        "file2.zip": {"id": "2", "name": "file2.zip", "mimeType": "application/zip"},
    }

    def mock_sync(local_file, parent_folder_id, remote_files, summary):
        summary.files_uploaded += 1

    mock_engine.sync_file.side_effect = mock_sync

    monkeypatch.setattr("jobs.get_drive_service", lambda *args, **kwargs: mock_service)
    monkeypatch.setattr("jobs.DriveSyncEngine", lambda *args, **kwargs: mock_engine)

    gd_dest = GDriveDestinationConfig(id="gd", parent_id="ROOT_PID")
    job = JobConfig(
        id="TEST_GDRIVE_SKIP_1",
        name="TEST_GDRIVE_SKIP_1",
        sources=[SourceFolderConfig(path=str(src_dir), pattern="*.zip")],
        destinations=[gd_dest],
    )
    discover_task = make_discover_sources_task(job)
    task = make_destination_backup_task(job, gd_dest, discover_task=discover_task)

    params = JobRunParams(force_upload=True)
    res = task.run(params=params)
    assert res["status"] == "uploaded"
    mock_engine.sync_file.assert_called_once()
