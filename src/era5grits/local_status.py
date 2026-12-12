"""Read-only progress report for a frozen local ERA5-GRiTS request."""

from datetime import UTC, datetime
import json

import pyarrow.parquet as pq
from researchdatahub.core.models import SourceAsset

from .config import Config, VARIABLES
from .pipeline import month_windows
from .storage import grid_size_matches, unit_identity


def status(config: Config) -> dict:
    root = config.output_root
    plan_path = root / "plans" / f"{config.request_id}.json"
    catalog_path = root / "catalog.parquet"
    catalog = pq.read_table(catalog_path).to_pylist() if catalog_path.is_file() else []
    report_path = root / "reports" / f"{config.request_id}-process.json"
    process_report = json.loads(report_path.read_text(encoding="utf-8")) if report_path.is_file() else {}
    cooldown = _cooldown(root)
    if not plan_path.is_file():
        return {
            "status": "plan_missing", "request_id": config.request_id,
            "output_root": str(root), "plan": str(plan_path),
            "target_units": None,
            "scope": "frozen_request_only",
            "scope_note": "This is one saved request, not a progress count for the global 224-entry inventory.",
            "catalogued_for_request": sum(record.get("request_id") == config.request_id for record in catalog),
            "message": "No frozen plan exists; status did not create one or access the network.",
            "cooldown": cooldown,
        }

    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    planned = _planned_units(root, plan, config)
    by_unit = {}
    for record in catalog:
        key = _catalog_key(record)
        by_unit.setdefault(key, []).append(record)

    states = []
    for variable, start, end, assets in planned:
        product = VARIABLES[variable][3]
        key = (variable, product, None, None) if product == "invariant" else (
            variable, product, _time_key(start.isoformat()), _time_key(end.isoformat()))
        selected = [asset for asset in assets
                    if asset.metadata.extensions["rda.variable_names"][0] == variable]
        expected_id, identity = unit_identity(config, variable, start, end, selected)
        # A reused unit keeps its original region label in the catalogue.
        candidates = [record for record in by_unit.get(key, [])
                      if record.get("region") == config.region or record.get("unit_id") == expected_id]
        matches = [record for record in candidates if record.get("unit_id") == expected_id]
        if len(candidates) > 1:
            state = "ambiguous_product"
        elif matches:
            state = "registered" if _publication_receipts_exist(root, matches[0], identity) else "registered_receipt_missing"
        elif candidates:
            state = "identity_mismatch"
        elif _has_partial(config, selected, expected_id, variable, start, end):
            state = "partial"
        elif _unit_failed(process_report, variable, start, end):
            state = "failed"
        else:
            state = "pending"
        item = {"variable": variable, "product": product, "start": start.isoformat(),
                "end_exclusive": end.isoformat(), "assets": len(selected), "state": state}
        item["expected_unit_id"] = expected_id
        if candidates:
            item["candidates"] = [{"unit_id": record.get("unit_id"), "path": record.get("path"),
                                   "source": record.get("source")} for record in candidates]
        states.append(item)

    counts = {}
    for item in states:
        counts[item["state"]] = counts.get(item["state"], 0) + 1
    latest_run = _latest_run(root, config.request_id)
    return {
        "status": "complete" if states and all(item["state"] == "registered" for item in states) else "incomplete",
        "request_id": config.request_id, "output_root": str(root), "plan": str(plan_path),
        "scope": "frozen_request_only",
        "scope_note": "Counts cover this saved request only, not the global 224-entry inventory.",
        "target_units": len(states), "counts": counts, "units": states,
        "process_report": process_report or None, "latest_run": latest_run,
        "cooldown": cooldown,
        "integrity_note": "Status matches the frozen product identity and publication receipts, but does not rehash Zarr chunks or independently verify scientific values.",
    }


def _planned_units(root, plan, config):
    if plan["schema_version"] == "era5grits-plan-2":
        periods = []
        for month in plan["months"]:
            monthly = json.loads((root / month["path"]).read_text(encoding="utf-8"))
            periods.append((datetime.fromisoformat(month["start"]), datetime.fromisoformat(month["end"]),
                            [SourceAsset.model_validate(asset) for asset in monthly["assets"]]))
    elif plan["schema_version"] == "era5grits-plan-1":
        assets = [SourceAsset.model_validate(asset) for asset in plan["assets"]]
        periods = [(start, end, [asset for asset in assets
                                if asset.time_slice.start < end and asset.time_slice.end > start])
                   for start, end in month_windows(config.start, config.end)]
    else:
        raise ValueError(f"Unsupported saved plan schema: {plan.get('schema_version')}")
    return [(variable, start, end, assets)
            for start, end, assets in periods for variable in config.variables]


def _catalog_key(record):
    variable = record.get("variable")
    product = record.get("product")
    if product == "invariant":
        return variable, product, None, None
    return variable, product, _time_key(record.get("start")), _time_key(record.get("end_exclusive"))


def _time_key(value):
    if value is None:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return (parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)).isoformat()


def _publication_receipts_exist(root, record, identity):
    path = root / record["path"]
    if not path.is_dir():
        return False
    complete = path / ".complete.json"
    manifest = root / "products" / f"{record['unit_id']}.json" if record.get("unit_id") else None
    if not complete.is_file() or manifest is None or not manifest.is_file():
        return False
    marker_data = json.loads(complete.read_text(encoding="utf-8"))
    manifest_data = json.loads(manifest.read_text(encoding="utf-8"))
    return (
        marker_data.get("provenance", {}).get("unit_identity") == identity
        and grid_size_matches(marker_data, identity["grid"])
        and manifest_data.get("identity") == identity
        and manifest_data.get("record", {}).get("unit_id") == record.get("unit_id")
        and manifest_data.get("record", {}).get("path") == record.get("path")
    )


def _has_partial(config, assets, expected_id, variable, start, end):
    root = config.output_root
    for asset in assets:
        directory = root / "raw" / asset.asset_id
        if directory.is_dir() and any(path.is_file() and ".part" in path.name
                                      for path in directory.iterdir()):
            return True
    period = "static" if config.product == "invariant" else f"{start:%Y%m%dT%H}_{end:%Y%m%dT%H}"
    staging = root / "products" / expected_id / variable
    if staging.is_dir() and any(staging.glob(f"{period}.zarr*")):
        return True
    legacy = root / config.region / config.product / config.request_id / variable
    return legacy.is_dir() and any(legacy.glob(f"{period}.zarr*"))


def _unit_failed(report, variable, start, end):
    return any(failure.get("variable") == variable
               and failure.get("start") == start.isoformat()
               and failure.get("end_exclusive") == end.isoformat()
               for failure in report.get("failures", []))


def _cooldown(root):
    path = root / "metadata" / "ncar" / "ncss-cooldown.json"
    if not path.is_file():
        return None
    state = json.loads(path.read_text(encoding="utf-8"))
    not_before = datetime.fromisoformat(state["not_before_utc"].replace("Z", "+00:00"))
    return {**state, "active": not_before.astimezone(UTC) > datetime.now(UTC)}


def _latest_run(root, request_id):
    runs = root / "runs"
    if not runs.is_dir():
        return None
    run_files = sorted(runs.glob("*/run.json"), reverse=True)
    for path in run_files:
        report = json.loads(path.read_text(encoding="utf-8"))
        if report.get("request_id") == request_id:
            return report
    return None
