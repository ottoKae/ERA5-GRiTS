"""Plan, fetch with RDH, build monthly cubes, and register successful products."""

from datetime import UTC, datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import importlib.metadata
from pathlib import Path
from threading import Lock
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from researchdatahub.config.models import TransferConfig
from researchdatahub.core.models import AcquisitionTask, SourceAsset
from researchdatahub.transfer.http import HttpTransportAdapter
from researchdatahub.transfer.events import TransferEventSink
from researchdatahub.transfer.retry import RetryPolicy

from . import RDH_COMMIT, RDH_URL, __version__
from .config import Config, VARIABLES
from .cube import build_cube, build_forecast_cube
from .source import discover, whole_file_window
from .transfer import RunBudget, ResourceMonitor, TransferScheduler, WholeFileTransferConfig, WholeFileTransport
from .bulk import (
    prepare_subset, prepare_subset_from_receipt, release_global, release_subsets,
    reusable_subset, reserve_pipeline_cache,
)
from .storage import unit_identity, reusable_product, product_manifest, read_completion, reserve_cache


def plan(config: Config) -> dict:
    path = config.output_root / "plans" / f"{config.request_id}.json"
    if path.exists():
        payload = json.loads(path.read_text(encoding="utf-8"))
        # A v1.0.0 LSP plan can extend a source 12 hours into the next file.
        # Check every saved month before starting even the first download.
        if config.product == "forecast_accumulated":
            for start, end, assets in planned_months(payload, config.output_root, config):
                validate_coverage(assets, config.model_copy(update={"start": start, "end": end}))
        return payload
    units = []
    static_assets = discover(config) if config.product == "invariant" else None
    if static_assets is not None:
        start = min(a.time_slice.start for a in static_assets)
        windows = [(start, start + timedelta(hours=1))]
    else:
        windows = month_windows(config.start, config.end)
    for start, end in windows:
        period = f"{start:%Y%m%dT%H}_{end:%Y%m%dT%H}"
        relative = Path("plans") / config.request_id / f"{period}.json"
        month_config = config.model_copy(update={"start": start, "end": end})
        if (config.output_root / relative).exists():
            monthly = json.loads((config.output_root / relative).read_text(encoding="utf-8"))
            assets = [SourceAsset.model_validate(a) for a in monthly["assets"]]
        else:
            assets = static_assets if static_assets is not None else discover(month_config)
            monthly = {"start": start.isoformat(), "end": end.isoformat(),
                       "assets": [a.model_dump(mode="json") for a in assets]}
        validate_coverage(assets, month_config)
        write_json(config.output_root / relative, monthly)
        units.append({"start": start.isoformat(), "end": end.isoformat(),
                      "path": relative.as_posix(), "asset_count": len(assets)})
    payload = {
        "schema_version": "era5grits-plan-2",
        "request_id": config.request_id,
        "created_at": datetime.now(UTC).isoformat(),
        "config": config.model_dump(mode="json"),
        "upstream": {"repository": RDH_URL, "commit": RDH_COMMIT},
        "asset_count": sum(unit["asset_count"] for unit in units),
        "months": units,
        **({"unit_kind": "invariant_source_reference"} if static_assets is not None else {}),
    }
    write_json(path, payload)
    return payload


def process(config: Config, *, budget=None, event_callback=None, read_timeout_seconds=180,
            max_attempts=5, stop_on_rate_limit=False, stop_on_failure=False,
            rate_limit_cooldown_seconds=0,
            success_interval_seconds=0) -> dict:
    if (stop_on_rate_limit or stop_on_failure) and max_attempts != 1:
        raise ValueError("stop-on-failure controls require max_attempts=1")
    if config.download_route != "ncss" and (stop_on_rate_limit or rate_limit_cooldown_seconds
                                              or stop_on_failure or success_interval_seconds):
        raise ValueError("NCSS runtime rate controls require download_route=ncss")
    budget = budget if budget is not None else RunBudget()
    root = config.output_root
    run_dir = root / "runs" / (datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid4().hex[:8])
    run = {"run_id": run_dir.name, "request_id": config.request_id,
           "started_at": datetime.now(UTC).isoformat(), "status": "running",
           "read_timeout_seconds": read_timeout_seconds,
           "runtime_controls": {"max_attempts": max_attempts,
                                "stop_on_rate_limit": stop_on_rate_limit,
                                "stop_on_failure": stop_on_failure,
                                "rate_limit_cooldown_seconds": rate_limit_cooldown_seconds,
                                "success_interval_seconds": success_interval_seconds},
           "config": config.model_dump(mode="json"),
           "progress_log": {"path": "progress.jsonl", "chunk_bytes": "new bytes written in this run"},
           "source_sha256": {p.name: file_sha256(p) for p in Path(__file__).parent.glob("*.py")},
           "versions": {name: importlib.metadata.version(name)
                        for name in ("researchdatahub", "xarray", "zarr", "dask", "psutil")}}
    write_json(run_dir / "run.json", run)
    monitor = ResourceMonitor(root, budget)
    progress_path = run_dir / "progress.jsonl"
    progress_handle = None
    progress_lock = Lock()
    progress_last = {}
    progress_baseline = {}

    def record_event(event):
        budget.on_transfer_event(event)
        if event.event_type in {"started", "resumed", "resume_rejected"}:
            offset = event.metadata.get("offset", 0) if event.event_type == "resumed" else 0
            with progress_lock:
                for key in [key for key in progress_last if key[0] == event.task_id]:
                    del progress_last[key]
                progress_baseline[event.task_id] = offset
        with (run_dir / "events.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(event.model_dump_json() + "\n")
        if event_callback is not None:
            event_callback(event)
        elif event.event_type in {"retry_scheduled", "failed"}:
            print(event.message, flush=True)

    def record_progress(update):
        budget.on_progress(update)
        key = (update.task_id, update.attempt)
        with progress_lock:
            previous = progress_last.get(key, progress_baseline.get(update.task_id, 0))
            entry = {
                "timestamp_utc": datetime.now(UTC).isoformat(),
                "task_id": update.task_id,
                "attempt": update.attempt,
                "destination": str(update.destination),
                "chunk_bytes": update.bytes_written - previous,
                "bytes_written": update.bytes_written,
                "expected_size": update.expected_size,
                "fraction": update.fraction,
                "elapsed_seconds": update.elapsed_seconds,
                "resumed": update.resumed,
            }
            progress_last[key] = update.bytes_written
            progress_baseline[update.task_id] = update.bytes_written
            progress_handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
            progress_handle.flush()

    try:
        progress_handle = progress_path.open("a", encoding="utf-8")
        with monitor:
            result = _process(config, budget=budget, event_callback=record_event,
                              run_dir=run_dir, monitor=monitor, progress_callback=record_progress,
                              read_timeout_seconds=read_timeout_seconds,
                              max_attempts=max_attempts, stop_on_rate_limit=stop_on_rate_limit,
                              stop_on_failure=stop_on_failure,
                              rate_limit_cooldown_seconds=rate_limit_cooldown_seconds,
                              success_interval_seconds=success_interval_seconds)
        run.update({key: result[key] for key in
                    ("status", "pause_reason", "resume_not_before_utc") if key in result})
        return result
    except BaseException as error:
        run.update(status="interrupted", error=f"{type(error).__name__}: {error}")
        raise
    finally:
        if progress_handle is not None:
            progress_handle.close()
        run.update(finished_at=datetime.now(UTC).isoformat(), budget=budget.snapshot(), resources=monitor.latest)
        write_json(run_dir / "run.json", run)


def _process(config, *, budget, event_callback, run_dir, monitor, progress_callback,
             read_timeout_seconds, max_attempts, stop_on_rate_limit, stop_on_failure,
             rate_limit_cooldown_seconds, success_interval_seconds):
    payload = plan(config)
    root = config.output_root
    scheduler = TransferScheduler(config.workers, max_attempts=max_attempts,
        stop_on_rate_limit=stop_on_rate_limit,
        stop_on_failure=stop_on_failure,
        rate_limit_cooldown_seconds=rate_limit_cooldown_seconds,
        success_interval_seconds=success_interval_seconds, budget=budget,
        cooldown_path=root / "metadata" / "ncar" / "ncss-cooldown.json")
    products = []
    failures = []
    asset_count = payload.get("asset_count", len(payload.get("assets", [])))
    progress_path = root / "reports" / f"{config.request_id}-process.json"
    result = {"request_id": config.request_id, "assets": asset_count,
              "products": products, "failures": failures, "status": "running"}
    if (stop_on_rate_limit or stop_on_failure) and scheduler.remaining_cooldown_seconds():
        result.update(status="paused", pause_reason="shared_cooldown_active",
                      resume_not_before_utc=scheduler.next_allowed_utc())
        write_json(progress_path, result)
        return result
    write_json(progress_path, result)
    bulk = config.download_route != 'ncss'
    transport_type = WholeFileTransport if bulk else HttpTransportAdapter
    transfer_config_type = WholeFileTransferConfig if bulk else TransferConfig
    transport_options = {"staging_root": root / "raw"} if bulk else {}
    transport = transport_type(
        config=transfer_config_type(max_response_bytes=(config.max_file_mb if bulk else config.max_response_mb) * 1024**2,
                              read_timeout_seconds=read_timeout_seconds, max_connections=config.workers),
        **transport_options,
        retry=RetryPolicy(max_attempts=1),
        event_sink=TransferEventSink(callback=event_callback or (lambda event: print(event.message, flush=True)
                                    if event.event_type in {"retry_scheduled", "failed"} else None)),
        on_progress=progress_callback if budget is not None else None,
    )
    try:
        for start, end, assets in planned_months(payload, root, config):
            for variable in config.variables:
                selected = [a for a in assets
                            if a.metadata.extensions["rda.variable_names"][0] == variable]
                if budget is not None:
                    budget.check()
                unit = unit_identity(config, variable, start, end, selected)
                existing = reusable_product(root, *unit)
                if existing is not None:
                    if bulk:
                        saved = json.loads((root / existing['provenance_path']).read_text(encoding='utf-8'))
                        release_subsets(config, unit, saved['provenance']['sources'])
                    budget.succeeded(unit[0])
                    products.append(existing)
                    register(root / "catalog.parquet", existing)
                    write_json(progress_path, result)
                    continue
                if not bulk:
                    reserve_cache(config, selected)
                print(f"Processing {variable} {start:%Y-%m-%dT%H} / {end:%Y-%m-%dT%H}: "
                      f"{len(selected)} source requests", flush=True)
                if bulk and config.stream_bulk:
                    receipts, failed = _stream_bulk_subsets(selected, config, transport, scheduler, budget)
                else:
                    receipts, failed = scheduler.run(
                        selected, lambda asset: (prepare_subset if bulk else fetch_asset)(
                            asset, config, transport, budget=budget))
                if failed:
                    failures.append({"variable": variable, "start": start.isoformat(),
                                     "end_exclusive": end.isoformat(), "assets": failed})
                    write_json(progress_path, result)
                    if scheduler.stopped_on_failure:
                        result.update(status="paused", pause_reason=scheduler.stop_reason,
                                      resume_not_before_utc=scheduler.next_allowed_utc())
                        return result
                    continue
                if budget is not None:
                    budget.check()
                grid = unit[1]["grid"]
                cells = (grid["rows"][1] - grid["rows"][0] + 1) * len(grid["columns"])
                # Reserve two decoded float64 equivalents for the current unit.
                monitor.output_reserve_bytes = int((end - start).total_seconds() / 3600) * cells * max(1, len(config.pressure_levels)) * 16
                monitor.sample()
                try:
                    record = publish_unit(config, variable, start, end,
                                          [receipts[a.asset_id] for a in selected], unit=unit, budget=budget)
                finally:
                    monitor.output_reserve_bytes = 0
                products.append(record)
                write_json(progress_path, result)
                if bulk:
                    release_subsets(config, unit, list(receipts.values()))
                if budget is not None:
                    budget.check()
        if budget is not None:
            budget.check()
        result["status"] = "incomplete" if failures else "complete"
        return result
    except BaseException:
        result["status"] = "interrupted"
        raise
    finally:
        transport.close()
        write_json(progress_path, result)
        transfer_report = {
            "events": [e.model_dump(mode="json") for e in transport.events.snapshot()],
            "older_events_dropped": transport.events.dropped,
            "scheduler_events": scheduler.events,
            **({"budget": budget.snapshot()} if budget is not None else {}),
        }
        write_json(root / "reports" / f"{config.request_id}-transfer.json", transfer_report)
        write_json(run_dir / "process.json", result)
        write_json(run_dir / "transfer.json", transfer_report)


def planned_months(payload: dict, root: Path, config: Config):
    if payload["schema_version"] == "era5grits-plan-2":
        for unit in payload["months"]:
            monthly = json.loads((root / unit["path"]).read_text(encoding="utf-8"))
            yield (datetime.fromisoformat(unit["start"]), datetime.fromisoformat(unit["end"]),
                   [SourceAsset.model_validate(a) for a in monthly["assets"]])
        return
    # Previously frozen plans keep their URLs and receipt identities on resume.
    assets = [SourceAsset.model_validate(a) for a in payload["assets"]]
    for start, end in month_windows(config.start, config.end):
        yield start, end, [a for a in assets if a.time_slice.start < end and a.time_slice.end > start]


def _stream_bulk_subsets(assets, config, transport, scheduler, budget):
    receipts = {}
    pending_assets = []
    for asset in assets:
        receipt = reusable_subset(asset, config)
        if receipt is None:
            pending_assets.append(asset)
        else:
            release_global(config.output_root, receipt['source_download'], receipt['subset_id'])
            receipts[asset.asset_id] = receipt
    if not pending_assets:
        return receipts, []

    reserve_pipeline_cache(config, pending_assets, max_inflight=config.workers + 3)
    pending_crops = []

    def collect_oldest():
        asset, future = pending_crops.pop(0)
        receipts[asset.asset_id] = future.result()

    def queue_crop(asset, download_receipt):
        if len(pending_crops) == 3:
            collect_oldest()
        pending_crops.append((asset, crop_pool.submit(
            prepare_subset_from_receipt, asset, config, download_receipt, budget=budget)))

    with ThreadPoolExecutor(max_workers=1) as crop_pool:
        try:
            _, failures = scheduler.run(
                pending_assets,
                lambda asset: fetch_asset(asset, config, transport, budget=budget),
                on_success=queue_crop,
            )
            while pending_crops:
                collect_oldest()
        finally:
            while pending_crops:
                collect_oldest()
    return receipts, failures


def publish_unit(config: Config, variable: str, start: datetime, end: datetime,
                 sources: list[dict], *, unit=None, budget=None) -> dict:
    root = config.output_root
    static = config.product == "invariant"
    period = "static" if static else f"{start:%Y%m%dT%H}_{end:%Y%m%dT%H}"
    relative = Path(config.region) / config.product / config.request_id / variable / f"{period}.zarr"
    if unit is not None:
        unit_id, identity = unit
        relative = Path("products") / unit_id / variable / f"{period}.zarr"
    destination = root / relative
    provenance = {
        "software": f"era5grits/{__version__}",
        "download_chain": {"repository": RDH_URL, "commit": RDH_COMMIT,
                           "modules": ["NCARAdapter", "HttpTransportAdapter"]},
        "source_dataset": "d633000", "request_id": config.request_id,
        "config": config.model_dump(mode="json", exclude={"output_root", "workers", "stream_bulk"}),
        "sources": sources,
        **({"unit_id": unit_id, "unit_identity": identity} if unit is not None else {}),
        "pressure_selection": "local selection from source pressure coordinates"
        if config.product == "pressure" else "not applicable",
        **({"temporal_semantics": "hourly accumulation since previous post-processing interval"}
           if config.product == "forecast_accumulated" else {}),
    }
    marker = destination / ".complete.json"
    if marker.exists():
        summary = read_completion(marker, identity if unit is not None else None)
        matches = (summary["provenance"].get("unit_identity") == identity if unit is not None
                   else summary["provenance"] == provenance)
        if not matches:
            raise ValueError(f"Existing cube provenance differs: {destination}")
    else:
        builder = build_forecast_cube if config.product == "forecast_accumulated" else build_cube
        summary = builder(
            [root / r["path"] for r in sources], destination,
            variable=variable, source_variable=VARIABLES[variable][0],
            start=start, end=end, bbox=config.bbox,
            pressure_levels=config.pressure_levels, provenance=provenance,
            storage_layout=config.storage_layout,
            check=budget.check if budget is not None else None,
            static=static,
        )
    provenance_path = Path("provenance") / config.request_id / variable / f"{period}.json"
    if unit is not None:
        provenance_path = Path("provenance") / f"{unit_id}.json"
    write_json(root / provenance_path, summary)
    grid = {key: summary[key] for key in ("longitude_range", "latitude_range")}
    grid["shape"] = [summary["dimensions"]["latitude"], summary["dimensions"]["longitude"]]
    grid_id = "era5-025-" + sha256(json.dumps(grid, sort_keys=True).encode()).hexdigest()[:12]
    record = {
        "schema_version": "era5grits-catalog-1", "request_id": config.request_id,
        "region": config.region, "grid_id": grid_id, "product": config.product,
        "variable": variable, "start": None if static else start.isoformat(),
        "end_exclusive": None if static else end.isoformat(),
        "time_count": 0 if static else summary["dimensions"]["time"],
        "path": relative.as_posix(), "provenance_path": provenance_path.as_posix(),
        "source": "NCAR GDEX THREDDS NCSS" if config.download_route == 'ncss' else f"NCAR GDEX whole-file {config.download_route}",
        "resolution_degrees": 0.25,
        "pressure_levels_hpa": json.dumps(list(config.pressure_levels)),
        **({"source_reference_time": summary["source_reference_time"], "temporal_semantics": "invariant"} if static else {}),
        **({"temporal_semantics": "forecast_accumulation_since_previous_post_processing",
            "forecast_reference_time": "forecast_reference_time",
            "forecast_period": "forecast_period", "time_bounds": "time_bounds"}
           if config.product == "forecast_accumulated" else {}),
    }
    if unit is not None:
        record.update(schema_version="era5grits-catalog-2", unit_id=unit_id,
                      layout="static" if static else config.storage_layout)
        write_json(root / "products" / f"{unit_id}.json", {
            "identity": identity, "record": record, "files": product_manifest(destination),
        })
        for receipt in sources:
            if receipt.get("cache_owner") == "era5grits-m2":
                path = (root / receipt["path"]).with_suffix(".receipt.json")
                write_json(path, {**receipt, "published_unit_id": unit_id})
    register(root / "catalog.parquet", record)
    print(f"Registered {relative.as_posix()}", flush=True)
    return record


def fetch_asset(asset: SourceAsset, config: Config, transport: HttpTransportAdapter, *, budget=None) -> dict:
    root = config.output_root
    relative = Path("raw") / asset.asset_id / asset.file_name
    destination = root / relative
    receipt_path = destination.with_suffix(".receipt.json")
    if receipt_path.exists():
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        if receipt["url"] != asset.origin_uri:
            raise ValueError(f"Cached file does not match its receipt: {destination}")
        if destination.exists():
            if file_sha256(destination) != receipt["sha256"]:
                raise ValueError(f"Cached file does not match its receipt: {destination}")
            return receipt
        if receipt.get("cache_owner") not in {"era5grits-m2", "era5grits-bulk-1"}:
            raise ValueError(f"Cached file does not match its receipt: {destination}")
    if destination.exists():
        raise ValueError(f"Unregistered raw file exists; inspect it before retrying: {destination}")
    task = AcquisitionTask(task_id=asset.asset_id, plan_id=config.request_id,
                           request_id=config.request_id, asset=asset)
    started = datetime.now(UTC)
    result = transport.transfer(asset, destination, task=task,
                                **({"cancel_event": budget.cancel_event} if budget is not None else {}))
    receipt = {
        "asset_id": asset.asset_id, "path": relative.as_posix(), "url": asset.origin_uri,
        "source_file": asset.metadata.extensions["rda.file_name"],
        "sha256": file_sha256(destination), "bytes": destination.stat().st_size,
        "retrieved_at": datetime.now(UTC).isoformat(),
        "elapsed_seconds": (datetime.now(UTC) - started).total_seconds(),
        "transfer_status": result.status.value, "license": asset.metadata.license,
        "upstream_commit": RDH_COMMIT,
        "cache_owner": "era5grits-m2" if config.download_route == 'ncss' else "era5grits-bulk-1",
        "catalog_entry_sha256": asset.metadata.extensions.get("era5grits.catalog_entry_sha256"),
    }
    write_json(receipt_path, receipt)
    return receipt


def validate_coverage(assets: list[SourceAsset], config: Config) -> None:
    for variable in config.variables:
        selected = [a for a in assets if a.metadata.extensions["rda.variable_names"][0] == variable]
        if config.product == "forecast_accumulated":
            _validate_forecast_slices(selected, variable, config)
            continue
        intervals = sorted((a.time_slice.start, a.time_slice.end) for a in selected)
        cursor = config.start
        for start, end in intervals:
            if start > cursor:
                raise ValueError(f"NCAR catalogue gap for {variable}: {cursor.isoformat()}")
            # RDH clips the final hourly sample to timestamp+1 second. Convert that
            # interval to the next hour for coverage accounting, without changing URLs.
            hour = end.replace(minute=0, second=0, microsecond=0)
            cursor = max(cursor, hour + timedelta(hours=1) if end > hour else end)
        if cursor < config.end:
            raise ValueError(f"NCAR catalogue ends early for {variable}: {cursor.isoformat()}")


def _validate_forecast_slices(assets: list[SourceAsset], variable: str, config: Config) -> None:
    cursor = config.start
    recovery = "Keep the existing archive and re-plan in a new output_root."
    assets.sort(key=lambda a: a.time_slice.start)
    for asset in assets:
        start, end = asset.time_slice.start, asset.time_slice.end
        first, stop = whole_file_window(asset.file_name, config.product)
        if start < max(first, config.start) or end > min(stop, config.end):
            raise ValueError(
                f"{variable} slice [{start.isoformat()}, {end.isoformat()}) outside the valid window "
                f"of {asset.file_name} for this request. {recovery}"
            )
        if start != cursor:
            if start > cursor:
                problem, lo, hi = "gap", cursor, start
            else:
                problem, lo, hi = "overlap", start, min(end, cursor)
            raise ValueError(
                f"{variable} {problem} at {asset.file_name} "
                f"[{lo.isoformat()}, {hi.isoformat()}). {recovery}"
            )
        cursor = end
    if cursor < config.end:
        last = assets[-1].file_name if assets else "empty plan"
        raise ValueError(f"{variable} gap after {last} [{cursor.isoformat()}, {config.end.isoformat()}). {recovery}")


def month_windows(start: datetime, end: datetime):
    while start < end:
        next_month = (start.replace(day=28) + timedelta(days=4)).replace(day=1, hour=0)
        stop = min(end, next_month)
        yield start, stop
        start = stop


def file_sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".partial")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def register(path: Path, record: dict) -> None:
    records = pq.read_table(path).to_pylist() if path.exists() else []
    records = [old for old in records if old["path"] != record["path"]] + [record]
    temporary = path.with_suffix(".partial.parquet")
    columns = dict.fromkeys(key for row in records for key in row)
    pq.write_table(pa.Table.from_pylist([{key: row.get(key) for key in columns} for row in records]), temporary)
    temporary.replace(path)
