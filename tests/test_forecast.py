from datetime import UTC, datetime, timedelta

import numpy as np
import pytest
import xarray as xr

from era5grits.config import Config
from era5grits.cube import build_forecast_cube
from era5grits.storage import unit_identity


def write_forecast(path, initial_times, steps=(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12),
                   *, lat=(0, 0.25, 0.5), lon=(0, 0.25, 359.75)):
    shape = (len(initial_times), len(steps), len(lat), len(lon))
    values = np.arange(np.prod(shape), dtype="float32").reshape(shape) / 1000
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
