from fastapi.testclient import TestClient

import backup
from core import orchestrator, register_pipeline
from jobs import JobConfig, create_job_pipeline
from storage.destinations import GDriveDestinationConfig


def test_pipeline_registration():
    pipelines = orchestrator.pipelines
    assert "L60SANGTAM" in pipelines

    l60 = pipelines["L60SANGTAM"]
    assert l60.name == "L60SANGTAM"
    assert len(l60.tasks) == 3
    assert l60.tasks[0].id == "l60sangtam_discover_sources"
    assert l60.tasks[1].id.startswith("l60sangtam_dest_0_")
    assert l60.tasks[2].id == "l60sangtam_email_notification"
    assert len(l60.triggers) == 1


def test_api_list_pipelines():
    client = TestClient(backup.app)
    response = client.get("/api/pipelines/")
    assert response.status_code == 200

    data = response.json()
    assert isinstance(data, list)
    assert len(data) >= 1

    l60 = next((p for p in data if p["id"] == "L60SANGTAM"), None)
    assert l60 is not None
    assert l60["name"] == "L60SANGTAM"
    assert len(l60["tasks"]) == 3


def test_api_l60sangtam_schema():
    client = TestClient(backup.app)
    response = client.get("/api/pipelines/L60SANGTAM/input-schema")
    assert response.status_code == 200

    schema = response.json()
    assert "properties" in schema
    assert "parent_id" in schema["properties"]
    assert "credentials_file" in schema["properties"]
    assert "destination_email" in schema["properties"]
    assert "destinations_filter" in schema["properties"]
    assert "gdrive_parent_folder_id" not in schema["properties"]
    assert "target_folder" not in schema["properties"]
    assert schema["properties"]["parent_id"]["title"] == "Folder parent id"
    assert schema["properties"]["credentials_file"]["title"] == "Credential file"
    assert schema["properties"]["destination_email"]["title"] == "Destination email"
    assert schema["properties"]["destination_email"]["default"] == "nguyenvankhan.itc@mail.com"


def test_api_configured_job_parent_id_schema():
    custom_job = JobConfig(
        id="CUSTOM_PIPELINE_TEST",
        name="Custom Pipeline Test",
        sources=[r"E:\Test"],
        destinations=[GDriveDestinationConfig(parent_id="PRECONFIGURED_PARENT_ID")],
    )
    register_pipeline(create_job_pipeline(custom_job))

    client = TestClient(backup.app)
    response = client.get("/api/pipelines/CUSTOM_PIPELINE_TEST/input-schema")
    assert response.status_code == 200

    schema = response.json()
    assert schema["properties"]["parent_id"]["default"] == "PRECONFIGURED_PARENT_ID"


def test_web_spa_root():
    client = TestClient(backup.app)
    response = client.get("/")
    assert response.status_code == 200
    assert "text/html" in response.headers.get("content-type", "")
    assert "<div id=\"root\"></div>" in response.text
