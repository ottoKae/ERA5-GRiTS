from datetime import UTC, datetime, timedelta
import json
import socket

import numpy as np
import pytest
import xarray as xr

from era5grits import open_cube, pipeline
from era5grits.config import Config
from era5grits.cube import build_forecast_cube
from era5grits.source import discover
from era5grits.storage import unit_identity
from test_bulk import bulk_server  # noqa: F401
from test_source import install_lsp_catalog


def write_forecast(path, initial_times, steps=(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12),
                   *, lat=(0, 0.25, 0.5), lon=(0, 0.25, 359.75), missing=None):
    shape = (len(initial_times), len(steps), len(lat), len(lon))
    values = np.arange(np.prod(shape), dtype="float32").reshape(shape) / 1000
    if missing is not None:
        values[missing] = np.nan
    dataset = xr.Dataset(
        {"LSP": (("forecast_initial_time", "forecast_hour", "latitude", "longitude"), values,
                 {"units": "m", "ecmwf_local_table": 128, "ecmwf_parameter": 142})},
        coords={
            "forecast_initial_time": np.asarray(initial_times, dtype="datetime64[ns]"),
            "forecast_hour": xr.DataArray(np.asarray(steps), dims="forecast_hour", attrs={"units": "hour"}),
            "latitude": np.asarray(lat),
            "longitude": np.asarray(lon),
        },
    )
    dataset.to_netcdf(path, engine="netcdf4")
    return values


def test_forecast_valid_time_keeps_run_step_and_hour_bounds(tmp_path):
    source = tmp_path / "forecast.nc"
    original = write_forecast(
        source, ("2023-12-31T18", "2024-01-01T06"))
    start = datetime(2024, 1, 1, tzinfo=UTC)
    summary = build_forecast_cube(
        [source], tmp_path / "cube.zarr", variable="lsp", source_variable="LSP",
        start=start, end=start + timedelta(hours=1), bbox=(-0.25, 0, 0.25, 0.5),
        provenance={"unit_identity": {"grid": {"rows": [358, 360], "columns": [0, 1, 1439]}}},
    )
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False, chunks=None) as cube:
        expected = original[0, 5, ::-1, :][:, [2, 0, 1]]
        np.testing.assert_array_equal(cube.lsp.values[0], expected)
        np.testing.assert_array_equal(cube.time.values, [np.datetime64("2024-01-01")])
        np.testing.assert_array_equal(cube.forecast_reference_time.values, [np.datetime64("2023-12-31T18")])
        np.testing.assert_array_equal(cube.forecast_period.values, [6])
        np.testing.assert_array_equal(cube.time_bounds.values, [[
            np.datetime64("2023-12-31T23"), np.datetime64("2024-01-01T00")]])
        assert cube.lsp.attrs["units"] == "m"
        assert cube.attrs["temporal_semantics"] == "forecast_accumulation_since_previous_post_processing"
    assert summary["dimensions"] == {"time": 1, "latitude": 3, "longitude": 3, "bounds": 2}


def test_forecast_full_day_uses_prior_and_current_06_18_runs(tmp_path):
    source = tmp_path / "forecast.nc"
    original = write_forecast(source, ("2023-12-31T18", "2024-01-01T06", "2024-01-01T18"))
    start = datetime(2024, 1, 1, tzinfo=UTC)
    summary = build_forecast_cube(
        [source], tmp_path / "cube.zarr", variable="lsp", source_variable="LSP",
        start=start, end=start + timedelta(days=1), bbox=(-0.25, 0, 0.25, 0.5),
    )
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False, chunks=None) as cube:
        expected_values = np.concatenate((original[0, 5:12], original[1, :12], original[2, :5]))
        expected_values = expected_values[:, ::-1, :][:, :, [2, 0, 1]]
        np.testing.assert_array_equal(cube.lsp.values, expected_values)
        np.testing.assert_array_equal(
            cube.time.values,
            np.arange(np.datetime64("2024-01-01"), np.datetime64("2024-01-02"),
                      np.timedelta64(1, "h")),
        )
        np.testing.assert_array_equal(
            cube.forecast_reference_time.values,
            np.repeat(np.asarray(["2023-12-31T18", "2024-01-01T06", "2024-01-01T18"],
                                 dtype="datetime64[ns]"), [7, 12, 5]),
        )
        np.testing.assert_array_equal(cube.forecast_period.values, [*range(6, 13), *range(1, 13), *range(1, 6)])
        np.testing.assert_array_equal(cube.time_bounds.values[:, 1], cube.time.values)
        np.testing.assert_array_equal(cube.time_bounds.values[:, 0], cube.time.values - np.timedelta64(1, "h"))
        assert cube.attrs["temporal_semantics"] == "forecast_accumulation_since_previous_post_processing"
    assert summary["dimensions"]["time"] == 24


@pytest.mark.parametrize("first,stop,slices,problem,root_plan", [
    (0, 24, [(0, 0, 19), (1, 7, 24)], "outside", True),
    (7, 8, [(0, 7, 8), (1, 7, 8)], "outside", True),
    (7, 8, [(0, 7, 8)], "outside", False),
    (0, 24, [(0, 0, 7), (1, 7, 24), (1, 7, 24)], "overlap", True),
    (0, 24, [(0, 0, 6), (1, 7, 24)], "gap", True),
    (0, 24, [(0, 0, 7)], "gap", False),
])
def test_invalid_frozen_lsp_slices_stop_before_transfer(
    tmp_path, monkeypatch, first, stop, slices, problem, root_plan
):
    install_lsp_catalog(monkeypatch)
    day = Config(output_root=tmp_path, product="forecast_accumulated", variables=["lsp"],
                 start="2017-01-01", end="2017-01-02", bbox=(-0.25, 0.25, 0, 0.5),
                 download_route="s3")
    sources = discover(day)
    config = day.model_copy(update={"start": day.start + timedelta(hours=first),
                                    "end": day.start + timedelta(hours=stop)})
    payload = pipeline.plan(config)
    path = tmp_path / payload["months"][0]["path"]
    monthly = json.loads(path.read_text(encoding="utf-8"))
    monthly["assets"] = []
    for index, lo, hi in slices:
        asset = sources[index].model_dump(mode="json")
        asset["time_slice"].update(start=(day.start + timedelta(hours=lo)).isoformat(),
                                   end=(day.start + timedelta(hours=hi)).isoformat())
        monthly["assets"].append(asset)
    pipeline.write_json(path, monthly)
    if not root_plan:
        (tmp_path / "plans" / f"{config.request_id}.json").unlink()
    saved = {p: p.read_bytes() for p in (tmp_path / "plans").rglob("*.json")}
    monkeypatch.setattr(socket.socket, "connect", lambda *args: pytest.fail("unexpected network access"))
    for operation in (pipeline.plan, pipeline.process):
        with pytest.raises(ValueError, match=rf"lsp.*{problem}.*output_root") as error:
            operation(config)
        assert ".nc" in str(error.value) and "2017-01-01T" in str(error.value)
    assert {p: p.read_bytes() for p in (tmp_path / "plans").rglob("*.json")} == saved
    assert not (tmp_path / "catalog.parquet").exists()


def test_invalid_second_lsp_month_blocks_first_download(tmp_path, monkeypatch):
    install_lsp_catalog(monkeypatch)
    config = Config(output_root=tmp_path, product="forecast_accumulated", variables=["lsp"],
                    start="2016-12-31T23:00:00Z", end="2017-01-01T08:00:00Z",
                    bbox=(-0.25, 0.25, 0, 0.5), download_route="s3")
    payload = pipeline.plan(config)
    path = tmp_path / payload["months"][1]["path"]
    monthly = json.loads(path.read_text(encoding="utf-8"))
    monthly["assets"][0]["time_slice"]["end"] = "2017-01-01T08:00:00Z"
    pipeline.write_json(path, monthly)
    monkeypatch.setattr(socket.socket, "connect", lambda *args: pytest.fail("unexpected network access"))
    with pytest.raises(ValueError, match="lsp.*outside.*2016121606_2017010106.*output_root"):
        pipeline.process(config)


def test_lsp_two_file_day_resumes_from_subset_and_reuses_offline(bulk_server, tmp_path, monkeypatch):
    base, bodies, sizes, state = bulk_server
    root = tmp_path / "archive"
    config = Config(output_root=root, product="forecast_accumulated", variables=["lsp"],
                    start="2017-01-01", end="2017-01-02", bbox=(-0.25, 0.25, 0, 0.5),
                    download_route="s3")
    prior = write_forecast(tmp_path / "prior.nc",
                           np.arange("2016-12-16T06", "2017-01-01T06", 12, dtype="datetime64[h]"),
                           missing=(-1, 11, 2, 2))
    current = write_forecast(tmp_path / "current.nc",
                             np.arange("2017-01-01T06", "2017-01-16T06", 12, dtype="datetime64[h]"),
                             missing=(0, 0, 1, 0))
    files = install_lsp_catalog(monkeypatch, {
        "20161216": (tmp_path / "prior.nc").stat().st_size,
        "20170101": (tmp_path / "current.nc").stat().st_size,
    })
    paths = ["/" + files[key].file_name for key in ("20161216", "20170101")]
    for path, name in zip(paths, ("prior.nc", "current.nc")):
        bodies[path] = (tmp_path / name).read_bytes()
        sizes[path] = len(bodies[path])

    def local_discover(request):
        assets = []
        for asset in discover(request):
            local = {"origin_uri": base + "/" + asset.file_name}
            assets.append(asset.model_copy(update={**local, "metadata": asset.metadata.model_copy(update=local)}))
        return assets

    def fail_second_head(path):
        if path == paths[0]:
            state["head_failures"] = 1

    monkeypatch.setattr(pipeline, "discover", local_discover)
    state["on_get"] = fail_second_head
    assert pipeline.plan(config)["asset_count"] == 2
    interrupted = pipeline.process(config, max_attempts=1)
    assert interrupted["status"] == "incomplete" and not interrupted["products"]
    assert not (root / "catalog.parquet").exists()
    assert [(m, p) for m, p, _ in state["requests"]] == [
        ("HEAD", paths[0]), ("GET", paths[0]), ("HEAD", paths[1]),
    ]
    subset, = (root / "subsets").glob("*/data.zarr")
    with xr.open_zarr(subset, consolidated=False, chunks=None) as saved:
        assert saved.sizes["time"] == 7
    assert not list((root / "raw").rglob("*.nc"))

    state["requests"].clear()
    state["on_get"] = None
    result = pipeline.process(config, max_attempts=1)
    assert result["status"] == "complete"
    assert [(m, p) for m, p, _ in state["requests"]] == [("HEAD", paths[1]), ("GET", paths[1])]
    assert not list((root / "subsets").glob("*/data.zarr"))
    assert not list((root / "raw").rglob("*.nc"))
    expected = np.concatenate((prior[-1, 5:], current[0], current[1, :5]))[:, :0:-1, :][:, :, [2, 0]]
    hours = np.arange("2017-01-01", "2017-01-02", dtype="datetime64[h]")
    with open_cube(root, ["lsp"], config.start, config.end, chunks=None) as cube:
        np.testing.assert_array_equal(cube.time.values, hours)
        np.testing.assert_array_equal(cube.lsp.values, expected)
        np.testing.assert_array_equal(cube.global_row.values, [358, 359])
        np.testing.assert_array_equal(cube.global_col.values, [1439, 0])
        assert cube.lsp.attrs["units"] == "m"
        runs = np.array(["2016-12-31T18", "2017-01-01T06", "2017-01-01T18"], dtype="datetime64[h]")
        np.testing.assert_array_equal(cube.forecast_reference_time.values, np.repeat(runs, [7, 12, 5]))
        np.testing.assert_array_equal(cube.forecast_period.values, [*range(6, 13), *range(1, 13), *range(1, 6)])
        np.testing.assert_array_equal(cube.time_bounds.values,
                                      np.column_stack((hours - np.timedelta64(1, "h"), hours)))

    receipts = {p: p.read_bytes() for p in (root / "raw").glob("*/*.receipt.json")}
    assert len(receipts) == 2
    for directory in ("subsets", "products", "provenance"):
        receipts.update({p: p.read_bytes() for p in (root / directory).glob("*.json")})
    state["requests"].clear()
    monkeypatch.setattr(socket.socket, "connect", lambda *args: pytest.fail("unexpected network access"))
    assert pipeline.process(config)["products"] == result["products"]
    assert state["requests"] == []
    assert all(p.read_bytes() == data for p, data in receipts.items())
    with open_cube(root, ["lsp"], config.start, config.end, chunks=None) as cube:
        np.testing.assert_array_equal(cube.lsp.values, expected)


def test_forecast_subset_rejects_missing_grid_row(tmp_path):
    source = tmp_path / "forecast.nc"
    write_forecast(source, ("2023-12-31T18",), lat=(0, 0.25))
    start = datetime(2024, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="Grid coverage mismatch"):
        build_forecast_cube(
            [source], tmp_path / "subset.zarr", variable="LSP", source_variable="LSP",
            start=start, end=start + timedelta(hours=1), bbox=(-0.25, 0, 0.25, 0.5),
            provenance={"subset_identity": {"grid": {"rows": [358, 360], "columns": [0, 1, 1439]}}},
        )
    assert not (tmp_path / "subset.zarr").exists()


def test_forecast_duplicate_valid_times_are_rejected(tmp_path):
    source = tmp_path / "forecast.nc"
    write_forecast(source, ("2023-12-31T18",))
    start = datetime(2024, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="Duplicate forecast valid times"):
        build_forecast_cube(
            [source, source], tmp_path / "cube.zarr", variable="lsp", source_variable="LSP",
            start=start, end=start + timedelta(hours=1), bbox=(-0.25, 0, 0.25, 0.5),
        )
    assert not (tmp_path / "cube.zarr").exists()


def test_forecast_missing_hour_is_not_silently_published(tmp_path):
    source = tmp_path / "forecast.nc"
    write_forecast(source, ("2023-12-31T18",), steps=(5, 7))
    start = datetime(2023, 12, 31, 23, tzinfo=UTC)
    with pytest.raises(ValueError, match="Forecast hourly coverage mismatch"):
        build_forecast_cube(
            [source], tmp_path / "cube.zarr", variable="lsp", source_variable="LSP",
            start=start, end=start + timedelta(hours=3), bbox=(-0.25, 0, 0.25, 0.5),
        )


def test_forecast_identity_and_route_contract(tmp_path):
    config = Config.model_validate({
        "output_root": tmp_path, "product": "forecast_accumulated", "variables": ["lsp"],
        "start": "2017-01-01T00:00:00Z", "end": "2017-01-01T01:00:00Z",
        "bbox": [110.25, 31.25, 116.75, 36.5], "download_route": "s3",
    })
    unit, identity = unit_identity(config, "lsp", config.start, config.end, [])
    changed = config.model_copy(update={"product": "surface", "variables": ("t2m",)})
    changed_unit, _ = unit_identity(changed, "t2m", changed.start, changed.end, [])
    assert unit != changed_unit
    assert identity["temporal_semantics"] == "forecast_valid_time_hourly_accumulation"
    with pytest.raises(ValueError, match="whole-file download route"):
        Config.model_validate({
            "output_root": tmp_path, "product": "forecast_accumulated", "variables": ["lsp"],
            "start": "2017-01-01T00:00:00Z", "end": "2017-01-01T01:00:00Z",
            "bbox": [110.25, 31.25, 116.75, 36.5], "download_route": "ncss",
        })
