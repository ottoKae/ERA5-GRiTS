import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from era5grits.cli import main
from era5grits.config import Config
from era5grits.local_status import status
from era5grits.storage import product_manifest, reusable_product, unit_identity
from test_config_pipeline import hourly_asset


def make_config(root):
    return Config.model_validate({
        "output_root": root, "region": "pilot", "product": "surface", "variables": ["t2m"],
        "start": "2024-01-01T00:00:00Z", "end": "2024-01-02T00:00:00Z",
        "bbox": [110.25, 31.25, 116.75, 36.5],
    })


def write_plan(root, config):
    assets = [hourly_asset("https://example.test/source.nc",
                           start=config.start.isoformat(), end=config.end.isoformat())]
    plan = root / "plans" / f"{config.request_id}.json"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(json.dumps({"schema_version": "era5grits-plan-1",
                                "assets": [asset.model_dump(mode="json") for asset in assets]}), encoding="utf-8")
    return plan, assets


def catalog_record(unit_id, path):
    return {"schema_version": "era5grits-catalog-2", "request_id": "previous-request", "region": "pilot",
            "product": "surface", "variable": "t2m", "start": "2024-01-01T00:00:00+00:00",
            "end_exclusive": "2024-01-02T00:00:00+00:00", "unit_id": unit_id,
            "path": path, "source": "NSF NCAR GDEX whole-file s3"}


def write_catalog(root, records):
    pq.write_table(pa.Table.from_pylist(records), root / "catalog.parquet")


def make_receipt(root, record, identity, *, columns=27):
    store = root / record["path"]
    store.mkdir(parents=True, exist_ok=True)
    marker = {"provenance": {"unit_identity": identity}, "dimensions": {"latitude": 22, "longitude": columns}}
    (store / ".complete.json").write_text(json.dumps(marker), encoding="utf-8")
    manifest = root / "products" / f"{record['unit_id']}.json"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(json.dumps({"identity": identity, "record": record, "files": product_manifest(store)}),
                        encoding="utf-8")


def test_status_reads_frozen_plan_and_publication_receipts(tmp_path):
    config = make_config(tmp_path)
    _, assets = write_plan(tmp_path, config)
    expected_id, identity = unit_identity(config, "t2m", config.start, config.end, assets)
    record = catalog_record(expected_id, f"products/{expected_id}/t2m.zarr")
    make_receipt(tmp_path, record, identity)
    write_catalog(tmp_path, [record])

    result = status(config)

    assert result["status"] == "complete"
    assert result["target_units"] == 1
    assert result["counts"] == {"registered": 1}
    assert result["units"][0]["candidates"][0]["unit_id"] == expected_id
    assert result["units"][0]["expected_unit_id"] == expected_id
    assert result["scope"] == "frozen_request_only"


def test_status_follows_reused_product_after_region_rename(tmp_path):
    config = make_config(tmp_path)
    _, assets = write_plan(tmp_path, config)
    expected_id, identity = unit_identity(config, "t2m", config.start, config.end, assets)
    record = catalog_record(expected_id, f"products/{expected_id}/t2m/20240101T00_20240102T00.zarr")
    make_receipt(tmp_path, record, identity)
    write_catalog(tmp_path, [record])

    renamed = config.model_copy(update={"region": "renamed"})
    write_plan(tmp_path, renamed)
    assert status(renamed)["counts"] == {"registered": 1}


def test_legacy_grid_with_matching_hash_but_missing_column_is_not_reusable(tmp_path):
    config = make_config(tmp_path)
    _, assets = write_plan(tmp_path, config)
    unit_id, identity = unit_identity(config, "t2m", config.start, config.end, assets)
    record = catalog_record(unit_id, f"products/{unit_id}/t2m.zarr")
    make_receipt(tmp_path, record, identity, columns=26)
    write_catalog(tmp_path, [record])

    assert status(config)["status"] == "incomplete"
    with pytest.raises(ValueError, match="Grid coverage mismatch"):
        reusable_product(tmp_path, unit_id, identity)


def test_status_keeps_overlapping_routes_visible_as_ambiguous(tmp_path):
    config = make_config(tmp_path)
    write_plan(tmp_path, config)
    records = [catalog_record("source-a", "products/source-a/t2m.zarr"),
               catalog_record("source-b", "products/source-b/t2m.zarr")]
    write_catalog(tmp_path, records)

    result = status(config)

    assert result["status"] == "incomplete"
    assert result["counts"] == {"ambiguous_product": 1}
    assert {item["unit_id"] for item in result["units"][0]["candidates"]} == {"source-a", "source-b"}


def test_status_does_not_count_a_different_unit_identity_as_complete(tmp_path):
    config = make_config(tmp_path)
    write_plan(tmp_path, config)
    record = catalog_record("different-grid-or-source", "products/other/t2m.zarr")
    write_catalog(tmp_path, [record])

    result = status(config)

    assert result["status"] == "incomplete"
    assert result["counts"] == {"identity_mismatch": 1}


def test_status_rejects_receipts_for_a_different_product_identity(tmp_path):
    config = make_config(tmp_path)
    _, assets = write_plan(tmp_path, config)
    expected_id, identity = unit_identity(config, "t2m", config.start, config.end, assets)
    record = catalog_record(expected_id, f"products/{expected_id}/t2m.zarr")
    make_receipt(tmp_path, record, {**identity, "grid": {"rows": [0, 1], "columns": [0, 1]}})
    write_catalog(tmp_path, [record])

    result = status(config)

    assert result["counts"] == {"registered_receipt_missing": 1}


def test_status_marks_reported_failure_without_network(tmp_path):
    config = make_config(tmp_path)
    write_plan(tmp_path, config)
    report = tmp_path / "reports" / f"{config.request_id}-process.json"
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps({"failures": [{"variable": "t2m",
        "start": config.start.isoformat(), "end_exclusive": config.end.isoformat()}]}), encoding="utf-8")

    result = status(config)

    assert result["counts"] == {"failed": 1}


def test_status_detects_unregistered_zarr_staging_product(tmp_path):
    config = make_config(tmp_path)
    _, assets = write_plan(tmp_path, config)
    unit_id, _ = unit_identity(config, "t2m", config.start, config.end, assets)
    staging = tmp_path / "products" / unit_id / "t2m" / "20240101T00_20240102T00.zarr.partial-crash"
    staging.mkdir(parents=True)

    assert status(config)["counts"] == {"partial": 1}

    other = config.model_copy(update={"region": "other", "bbox": (110.25, 31.25, 112, 33)})
    write_plan(tmp_path, other)
    assert status(other)["counts"] == {"pending": 1}


def test_status_does_not_report_another_requests_latest_run(tmp_path):
    config = make_config(tmp_path)
    write_plan(tmp_path, config)
    runs = tmp_path / "runs"
    (runs / "20240101T00-other").mkdir(parents=True)
    (runs / "20240101T01-current").mkdir(parents=True)
    (runs / "20240101T00-other" / "run.json").write_text(
        json.dumps({"request_id": "other-request"}), encoding="utf-8")
    (runs / "20240101T01-current" / "run.json").write_text(
        json.dumps({"request_id": config.request_id, "id": "current"}), encoding="utf-8")

    result = status(config)

    assert result["latest_run"] == {"request_id": config.request_id, "id": "current"}


def test_status_cli_reports_missing_frozen_plan(tmp_path, capsys):
    config = make_config(tmp_path / "output")
    config_path = tmp_path / "pilot.yaml"
    config_path.write_text(yaml.safe_dump(config.model_dump(mode="json")), encoding="utf-8")

    assert main(["status", "--config", str(config_path)]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["status"] == "plan_missing"
    assert output["target_units"] is None
