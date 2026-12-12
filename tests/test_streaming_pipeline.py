"""Monthly publication and partial recovery with real HTTP, NetCDF and Zarr."""

from hashlib import sha256
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Barrier, Lock, Thread
import time

import numpy as np
import pyarrow.parquet as pq
import pytest
import xarray as xr

from era5grits import pipeline
from era5grits.config import PRESSURE_LEVELS
from era5grits.cli import main as cli_main
from era5grits.transfer import TransferScheduler
from era5grits.transfer import BudgetExceeded, RunBudget
from test_config_pipeline import hourly_asset, make_config
from test_bulk import bulk_server  # noqa: F401


@pytest.fixture
def monthly_server(tmp_path):
    bodies = {}
    requests = []
    failing = set()
    observations = []
    archive = tmp_path / "archive"

    for month, stamp in (("jan", "2020-01-31T23"), ("feb", "2020-02-01T00")):
        path = tmp_path / f"{month}.nc"
        xr.Dataset(
            {"VAR_2T": (("time", "latitude", "longitude"), np.full((1, 2, 2), 280, "f4")),
             "LSM": (("time", "latitude", "longitude"), np.array([[[0.875, 1], [1, 0.5]]], 'f4'), {"units": "(0-1)"}),
             "VIWVE": (("time", "latitude", "longitude"), np.full((1, 2, 2), -5.25, "f4"), {"units": "kg m**-1 s**-1"}),
             "VAR_2D": (("time", "latitude", "longitude"), np.full((1, 2, 2), 275, "f4"))},
            coords={"time": [np.datetime64(stamp, "h")],
                    "latitude": [30, 30.25], "longitude": [100, 100.25]},
        ).to_netcdf(path, format="NETCDF3_64BIT")
        bodies[month] = path.read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path == "/jan/once429.nc" and requests.count(self.path) == 1:
                self.send_response(429)
                self.send_header("Retry-After", "90")
                self.end_headers()
                return
            if self.path.startswith("/feb"):
                observations.append(bool(list(archive.rglob("20200131T23_20200201T00.zarr/.complete.json"))))
            body = b"retry" if self.path in failing else bodies[self.path.split("/")[1]]
            self.send_response(503 if self.path in failing else 200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Type", "application/x-netcdf")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", archive, requests, failing, observations
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def unit_asset(base, month, variable, start, end):
    url = f"{base}/{month}/{variable}.nc"
    asset = hourly_asset(url, start=start, end=end)
    return asset.model_copy(update={
        "asset_id": sha256(url.encode()).hexdigest()[:16],
        "file_name": f"{variable}.nc",
        "metadata": asset.metadata.model_copy(update={"extensions": {
            **asset.metadata.extensions, "rda.variable_names": [variable],
        }}),
    })


def test_vertical_integral_roundtrip_and_reuse(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, product='vertical_integral', variables=['viwve'],
                         start='2020-01-31T23:00:00Z', end='2020-02-01T00:00:00Z')
    asset = unit_asset(base, 'jan', 'viwve', config.start, config.end)
    asset = asset.model_copy(update={'metadata': asset.metadata.model_copy(update={'extensions': {
        **asset.metadata.extensions,
        'rda.file_name': 'e5.oper.an.vinteg.162_071_viwve.ll025sc.2020010100_2020013123.nc'}})})
    monkeypatch.setattr(pipeline, 'discover', lambda c: [asset])
    result = pipeline.process(config)
    record, = result['products']
    assert record['product'] == 'vertical_integral'
    with xr.open_zarr(root / record['path'], consolidated=False) as cube:
        assert cube.viwve.attrs['units'] == 'kg m**-1 s**-1'
        assert cube.attrs['temporal_semantics'] == 'instantaneous_analysis'
        np.testing.assert_array_equal(cube.viwve.values, np.full((1, 2, 2), -5.25, 'f4'))
    assert pipeline.process(config) == result
    assert requests == ['/jan/viwve.nc']


def test_invariant_is_published_once_and_reused_across_year_ranges(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, product='invariant', variables=['lsm'], start='2017-01-01', end='2026-01-01')
    asset = unit_asset(base, 'jan', 'lsm', '2020-01-31T23:00:00Z', '2020-01-31T23:00:01Z')
    monkeypatch.setattr(pipeline, 'discover', lambda c: [asset])
    frozen = pipeline.plan(config)
    assert frozen['asset_count'] == len(frozen['months']) == 1
    assert frozen['unit_kind'] == 'invariant_source_reference'
    result = pipeline.process(config)
    record, = result['products']
    assert record['path'].endswith('/lsm/static.zarr')
    assert record['time_count'] == 0 and record['start'] is None and record['end_exclusive'] is None
    assert record['temporal_semantics'] == 'invariant'
    assert record['source_reference_time'].startswith('2020-01-31T23')
    with xr.open_zarr(root / record['path'], consolidated=False) as cube:
        assert cube.lsm.dims == ('latitude', 'longitude')
        np.testing.assert_array_equal(cube.lsm.values, np.array([[1, 0.5], [0.875, 1]], 'f4'))
    raw = next((root / 'raw').glob('*/*.nc'))
    raw.unlink()
    changed = make_config(root, product='invariant', variables=['lsm'], start='2024-01-01', end='2025-01-01',
                          storage_layout='daily', workers=2, segment_hours=1)
    assert pipeline.process(changed)['products'] == result['products']
    assert requests == ['/jan/lsm.nc']
    assert pq.read_table(root / 'catalog.parquet').num_rows == 1
    manifest = json.loads((root / 'products' / f"{record['unit_id']}.json").read_text())
    assert 'start' not in manifest['identity'] and 'end_exclusive' not in manifest['identity']
    assert manifest['identity']['layout_version'] == 'zarr3-zstd5-static-1'


@pytest.mark.parametrize("route", ["ncss", "gdex"])
def test_missing_grid_edge_keeps_input_and_blocks_publication(bulk_server, tmp_path, monkeypatch, route):
    base, bodies, sizes, _ = bulk_server
    root = tmp_path / "archive"
    config = make_config(root, download_route=route, end="2020-01-01T01:00:00Z",
                         bbox=(100.25, 30, 100.75, 30.25))
    asset = hourly_asset(base + "/0.nc", config.start, config.end).model_copy(
        update={"file_name": "0.nc", "size_bytes": sizes["/0.nc"]})
    monkeypatch.setattr(pipeline, "discover", lambda _: [asset])

    # The source ends at 100.5 E and lacks the third requested column.
    with pytest.raises(ValueError, match="Grid coverage mismatch"):
        pipeline.process(config)
    assert not (root / "catalog.parquet").exists()
    assert not list(root.rglob(".complete.json"))
    assert (root / "raw" / asset.asset_id / asset.file_name).read_bytes() == bodies["/0.nc"]

    complete = config.model_copy(update={"bbox": (100, 30, 100.5, 30.25)})
    record, = pipeline.process(complete)["products"]
    with xr.open_zarr(root / record["path"], consolidated=False) as cube:
        np.testing.assert_array_equal(cube.global_row.values, [239, 240])
        np.testing.assert_array_equal(cube.global_col.values, [400, 401, 402])


def test_month_manifest_and_publication_precede_next_month(monthly_server, monkeypatch):
    base, root, requests, _, observations = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T01:00:00Z", workers=1)
    discovered = []

    def discover(month_config):
        discovered.append((month_config.start, month_config.end))
        month = "jan" if month_config.start.month == 1 else "feb"
        return [unit_asset(base, month, "t2m", month_config.start, month_config.end)]

    monkeypatch.setattr(pipeline, "discover", discover)
    plan = pipeline.plan(config)
    assert plan["schema_version"] == "era5grits-plan-2"
    assert "assets" not in plan
    assert plan["asset_count"] == 2
    assert len(plan["months"]) == len(discovered) == 2
    assert requests == []
    assert pipeline.plan(config) == plan
    assert len(discovered) == 2
    for unit in plan["months"]:
        saved = json.loads((root / unit["path"]).read_text(encoding="utf-8"))
        assert len(saved["assets"]) == 1

    result = pipeline.process(config)
    assert result["status"] == "complete"
    assert len(result["products"]) == 2
    assert observations == [True]
    assert pq.read_table(root / "catalog.parquet").num_rows == 2
    for record in result["products"]:
        with xr.open_zarr(root / record["path"], consolidated=False) as cube:
            np.testing.assert_array_equal(cube.t2m.values, np.full((1, 2, 2), 280, "f4"))
    count = len(requests)
    assert pipeline.process(config) == result
    assert len(requests) == count
    smaller_batch = config.model_copy(update={'end': discovered[0][1], 'workers': 2})
    assert pipeline.process(smaller_batch)['products'] == result['products'][:1]
    assert len(requests) == count


def test_cli_returns_failure_for_incomplete_units(monthly_server, monkeypatch, tmp_path):
    base, root, _, failing, _ = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T00:00:00Z")
    asset = unit_asset(base, "jan", "t2m", config.start, config.end)
    pipeline.write_json(root / "plans" / f"{config.request_id}.json", {
        "schema_version": "era5grits-plan-1", "assets": [asset.model_dump(mode="json")],
    })
    config_path = tmp_path / "config.yaml"
    config_path.write_text(config.model_dump_json(), encoding="utf-8")
    failing.add("/jan/t2m.nc")
    monkeypatch.setattr(pipeline, "TransferScheduler", lambda workers: TransferScheduler(workers, max_attempts=1))
    assert cli_main(["process", "--config", str(config_path)]) == 1


def test_interrupted_write_keeps_previous_month_and_resumes_without_download(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T01:00:00Z")

    def discover(month_config):
        month = "jan" if month_config.start.month == 1 else "feb"
        return [unit_asset(base, month, "t2m", month_config.start, month_config.end)]

    original_write = xr.Dataset.to_zarr

    def interrupted_write(dataset, store, *args, **kwargs):
        result = original_write(dataset, store, *args, **kwargs)
        if "20200201T00_20200201T01" in str(store):
            raise RuntimeError("Injected interruption before publication")
        return result

    monkeypatch.setattr(pipeline, "discover", discover)
    monkeypatch.setattr(xr.Dataset, "to_zarr", interrupted_write)
    with pytest.raises(RuntimeError, match="Injected interruption"):
        pipeline.process(config)
    progress_path = root / "reports" / f"{config.request_id}-process.json"
    partial = json.loads(progress_path.read_text(encoding="utf-8"))
    assert partial["status"] == "interrupted"
    assert len(partial["products"]) == 1
    assert pq.read_table(root / "catalog.parquet").num_rows == 1
    assert not list(root.rglob("20200201T00_20200201T01.zarr/.complete.json"))
    previous = root / partial["products"][0]["path"]
    before = {str(p): (p.stat().st_mtime_ns, sha256(p.read_bytes()).hexdigest())
              for p in previous.rglob("*") if p.is_file()}
    count = len(requests)

    monkeypatch.setattr(xr.Dataset, "to_zarr", original_write)
    resumed = pipeline.process(config)
    assert resumed["status"] == "complete"
    assert len(resumed["products"]) == 2
    assert len(requests) == count
    assert before == {str(p): (p.stat().st_mtime_ns, sha256(p.read_bytes()).hexdigest())
                      for p in previous.rglob("*") if p.is_file()}
    assert pq.read_table(root / "catalog.parquet").num_rows == 2


def test_failed_unit_is_reported_and_resume_only_fetches_missing(monthly_server, monkeypatch):
    base, root, requests, failing, _ = monthly_server
    config = make_config(root, variables=["t2m", "d2m"],
                         start="2020-01-31T23:00:00Z", end="2020-02-01T00:00:00Z", workers=1)
    assets = [unit_asset(base, "jan", var, config.start, config.end) for var in config.variables]
    pipeline.write_json(root / "plans" / f"{config.request_id}.json", {
        "schema_version": "era5grits-plan-1", "assets": [a.model_dump(mode="json") for a in assets],
    })
    def fast_scheduler(workers, **kwargs):
        kwargs.update(backoff_seconds=0.01, backoff_max_seconds=0.01, jitter=lambda: 0)
        return TransferScheduler(workers, **kwargs)

    monkeypatch.setattr(pipeline, "TransferScheduler", fast_scheduler)
    failing.add("/jan/t2m.nc")
    result = pipeline.process(config, max_attempts=2)
    assert result["status"] == "incomplete"
    assert len(result["failures"]) == 1
    assert [p["variable"] for p in result["products"]] == ["d2m"]
    assert requests.count("/jan/t2m.nc") == 2
    assert requests.count("/jan/d2m.nc") == 1
    progress = json.loads((root / "reports" / f"{config.request_id}-process.json").read_text(encoding="utf-8"))
    assert progress == result
    d2m = root / result["products"][0]["path"]
    original = {str(p): (p.stat().st_mtime_ns, sha256(p.read_bytes()).hexdigest())
                for p in d2m.rglob("*") if p.is_file()}

    failing.clear()
    repeated = pipeline.process(config, max_attempts=2)
    assert repeated["status"] == "complete"
    assert repeated["failures"] == []
    assert len(repeated["products"]) == 2
    assert requests.count("/jan/t2m.nc") == 3
    assert requests.count("/jan/d2m.nc") == 1
    assert original == {str(p): (p.stat().st_mtime_ns, sha256(p.read_bytes()).hexdigest())
                        for p in d2m.rglob("*") if p.is_file()}
    assert pq.read_table(root / "catalog.parquet").num_rows == 2


def test_process_budget_stops_then_reuses_downloaded_asset(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T00:00:00Z")
    asset = unit_asset(base, "jan", "t2m", config.start, config.end)
    monkeypatch.setattr(pipeline, "discover", lambda config: [asset])

    class StopAfterSuccess(RunBudget):
        def succeeded(self, asset_id):
            super().succeeded(asset_id)
            self.stop("controlled_interrupt")

    budget = StopAfterSuccess()
    events = []
    with pytest.raises(BudgetExceeded, match="controlled_interrupt"):
        pipeline.process(config, budget=budget, event_callback=events.append)
    assert budget.data_bytes > 0
    assert not (root / "catalog.parquet").exists()
    progress = json.loads((root / "reports" / f"{config.request_id}-process.json").read_text(encoding="utf-8"))
    assert progress["status"] == "interrupted"
    count = len(requests)
    recovered = RunBudget()
    result = pipeline.process(config, budget=recovered)
    assert result["status"] == "complete"
    assert recovered.data_bytes == 0
    assert len(requests) == count


def test_stream_bulk_overlaps_two_downloads_with_one_cropper(bulk_server, monkeypatch, tmp_path):
    base, _, sizes, state = bulk_server
    root = tmp_path / "streamed"
    config = make_config(
        root, download_route="s3", product="pressure", variables=["t"],
        pressure_levels=sorted(PRESSURE_LEVELS, reverse=True),
        start="2020-01-01T00:00:00Z", end="2020-01-01T02:00:00Z",
        workers=2, stream_bulk=True, raw_cache_mb=16,
    )
    assets = []
    for hour in range(2):
        start = config.start + timedelta(hours=hour)
        end = start + timedelta(hours=1)
        asset = hourly_asset(f"{base}/p{hour}.nc", start=start.isoformat(), end=end.isoformat())
        asset = asset.model_copy(update={
            "asset_id": f"pressure-{hour}", "file_name": f"p{hour}.nc",
            "size_bytes": sizes[f"/p{hour}.nc"],
            "metadata": asset.metadata.model_copy(update={"extensions": {
                **asset.metadata.extensions, "rda.file_name": f"p{hour}.nc",
                "rda.variable_names": ["t"],
            }}),
        })
        assets.append(asset)
    monkeypatch.setattr(pipeline, "discover", lambda _: assets)

    get_barrier = Barrier(2)
    get_lock = Lock()
    get_active = max_get_active = 0

    def observe_get(_path):
        nonlocal get_active, max_get_active
        with get_lock:
            get_active += 1
            max_get_active = max(max_get_active, get_active)
        try:
            get_barrier.wait(timeout=5)
            time.sleep(0.02)
        finally:
            with get_lock:
                get_active -= 1

    state["on_get"] = observe_get
    original_crop = pipeline.prepare_subset_from_receipt
    crop_active = max_crop_active = 0

    def observe_crop(*args, **kwargs):
        nonlocal crop_active, max_crop_active
        with get_lock:
            crop_active += 1
            max_crop_active = max(max_crop_active, crop_active)
        try:
            time.sleep(0.02)
            return original_crop(*args, **kwargs)
        finally:
            with get_lock:
                crop_active -= 1

    monkeypatch.setattr(pipeline, "prepare_subset_from_receipt", observe_crop)
    result = pipeline.process(config)
    assert result["status"] == "complete" and len(result["products"]) == 1
    assert max_get_active == 2
    assert max_crop_active == 1
    assert not list((root / "raw").rglob("*.nc"))
    assert not list((root / "subsets").glob("*/data.zarr"))
    with xr.open_zarr(root / result["products"][0]["path"], consolidated=False) as cube:
        expected = np.array([[[[5, 6], [9, 10]]], [[[25, 26], [29, 30]]]], dtype="f4")
        np.testing.assert_array_equal(cube.t.values, np.repeat(expected, 37, axis=1))


def test_stream_crop_finishes_after_payload_budget_stops_downloads(bulk_server, monkeypatch, tmp_path):
    base, _, sizes, _ = bulk_server
    root = tmp_path / "streamed"
    config = make_config(
        root, download_route="s3", product="pressure", variables=["t"],
        pressure_levels=sorted(PRESSURE_LEVELS, reverse=True),
        start="2020-01-01T00:00:00Z", end="2020-01-01T01:00:00Z",
        workers=1, stream_bulk=True, raw_cache_mb=8,
    )
    asset = hourly_asset(f"{base}/p0.nc", start=config.start.isoformat(),
                         end=config.end.isoformat())
    asset = asset.model_copy(update={
        "asset_id": "pressure-0", "file_name": "p0.nc", "size_bytes": sizes["/p0.nc"],
        "metadata": asset.metadata.model_copy(update={"extensions": {
            **asset.metadata.extensions, "rda.file_name": "p0.nc", "rda.variable_names": ["t"],
        }}),
    })
    monkeypatch.setattr(pipeline, "discover", lambda _: [asset])
    budget = RunBudget(max_data_bytes=sizes["/p0.nc"])

    with pytest.raises(BudgetExceeded, match="data_chunk_budget"):
        pipeline.process(config, budget=budget)

    markers = list((root / "subsets").glob("*/data.zarr/.complete.json"))
    assert len(markers) == 1
    assert not list((root / "subsets").glob("*/data.zarr.partial-*/.complete.json"))
    assert not list((root / "raw").rglob("*.nc"))


def test_stream_bulk_reserves_cache_before_any_get(bulk_server, monkeypatch, tmp_path):
    base, _, sizes, state = bulk_server
    config = make_config(
        tmp_path / "streamed", download_route="s3", product="pressure", variables=["t"],
        pressure_levels=sorted(PRESSURE_LEVELS, reverse=True),
        start="2020-01-01T00:00:00Z", end="2020-01-01T02:00:00Z",
        workers=2, stream_bulk=True, raw_cache_mb=1,
    )
    assets = []
    for hour in range(2):
        start = config.start + timedelta(hours=hour)
        asset = hourly_asset(f"{base}/p{hour}.nc", start=start.isoformat(),
                             end=(start + timedelta(hours=1)).isoformat())
        assets.append(asset.model_copy(update={
            "asset_id": f"pressure-{hour}", "file_name": f"p{hour}.nc",
            "size_bytes": sizes[f"/p{hour}.nc"],
            "metadata": asset.metadata.model_copy(update={"extensions": {
                **asset.metadata.extensions, "rda.file_name": f"p{hour}.nc",
                "rda.variable_names": ["t"],
            }}),
        }))
    monkeypatch.setattr(pipeline, "discover", lambda _: assets)
    with pytest.raises(ValueError, match="pipeline reservation exceeds"):
        pipeline.process(config)
    assert state["requests"] == []


def test_stop_during_publication_is_recorded_after_product_saved(monthly_server, monkeypatch):
    base, root, _, _, _ = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T00:00:00Z")
    asset = unit_asset(base, "jan", "t2m", config.start, config.end)
    monkeypatch.setattr(pipeline, "discover", lambda config: [asset])
    budget = RunBudget()
    real_publish = pipeline.publish_unit

    def publish_then_stop(*args, **kwargs):
        record = real_publish(*args, **kwargs)
        budget.stop("rss_sample_budget")
        return record

    monkeypatch.setattr(pipeline, "publish_unit", publish_then_stop)
    with pytest.raises(BudgetExceeded, match="rss_sample_budget"):
        pipeline.process(config, budget=budget)
    progress = json.loads((root / "reports" / f"{config.request_id}-process.json").read_text(encoding="utf-8"))
    assert progress["status"] == "interrupted"
    assert len(progress["products"]) == 1
    assert (root / progress["products"][0]["path"] / ".complete.json").exists()
