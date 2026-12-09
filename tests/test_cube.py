from datetime import datetime, timedelta, timezone
import json

import numpy as np
import pytest
import xarray as xr

from era5grits.cube import build_cube
from era5grits.config import PRESSURE_LEVELS


START = datetime(2024, 1, 1, tzinfo=timezone.utc)
BBOX = (-0.25, 0, 0.25, 0.5)


def write_source(path, hours=(0, 1), *, lat=(0, 0.25, 0.5), lon=(0, 0.25, 359.75),
                 levels=None, pressure_units="Pa", aliases=False, packed=False, units="K"):
    time_name, lat_name, lon_name = ("valid_time", "latitude", "longitude") if aliases else ("time", "lat", "lon")
    coords = {time_name: np.array("2024-01-01", dtype="datetime64[ns]") + np.array(hours, dtype="timedelta64[h]"),
              lat_name: list(lat), lon_name: list(lon)}
    dims = [time_name, lat_name, lon_name]
    if levels is not None:
        level_name = "pressure_level" if aliases else "level"
        coords[level_name] = xr.DataArray(list(levels), dims=level_name, attrs={"units": pressure_units})
        dims.insert(1, level_name)
    shape = tuple(len(coords[dim]) for dim in dims)
    values = np.arange(np.prod(shape), dtype="float64").reshape(shape) * 0.5 + 270
    data = xr.Dataset({"T": (dims, values, {"units": units})}, coords=coords)
    encoding = {"T": {"dtype": "int16", "scale_factor": 0.5, "add_offset": 270, "_FillValue": -32768}} if packed else {}
    data.to_netcdf(path, engine="netcdf4", encoding=encoding)
    return values


def run_cube(tmp_path, files, **kwargs):
    options = dict(variable="temperature", source_variable="T", start=START,
                   end=START + timedelta(hours=2), bbox=BBOX)
    options.update(kwargs)
    return build_cube(files, tmp_path / "cube.zarr", **options)


def test_cf_values_coordinates_and_completion(tmp_path):
    path = tmp_path / "source.nc"
    original = write_source(path, packed=True)
    summary = run_cube(tmp_path, [path], provenance={"upstream": "ResearchDataHub"})
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False) as cube:
        np.testing.assert_array_equal(cube.longitude, [-0.25, 0, 0.25])
        np.testing.assert_array_equal(cube.latitude, [0.5, 0.25, 0])
        np.testing.assert_array_equal(cube.temperature, original[:, ::-1, :][:, :, [2, 0, 1]])
        assert cube.temperature.dims == ("time", "latitude", "longitude")
        assert cube.temperature.attrs["units"] == "K"
        assert cube.attrs["resampling"] == "none"
        assert json.loads(cube.attrs["provenance"])["upstream"] == "ResearchDataHub"
    assert (tmp_path / "cube.zarr" / "zarr.json").is_file()
    receipt = json.loads((tmp_path / "cube.zarr" / ".complete.json").read_text())
    assert receipt == summary
    assert summary["dimensions"] == {"time": 2, "latitude": 3, "longitude": 3}
    with pytest.raises(FileExistsError):
        run_cube(tmp_path, [path])


def test_static_field_preserves_values_and_reference_without_time_axis(tmp_path):
    path = tmp_path / "invariant.nc"
    original = write_source(path, hours=(0,), units="(0-1)")
    summary = run_cube(tmp_path, [path], end=START + timedelta(hours=1), static=True)
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False) as cube:
        assert cube.temperature.dims == ("latitude", "longitude")
        assert "time" not in cube.variables
        assert cube.source_reference_time.dims == ()
        assert cube.source_reference_time.values == np.datetime64("2024-01-01")
        assert cube.attrs["temporal_semantics"] == "invariant"
        np.testing.assert_array_equal(cube.temperature.values, original[0, ::-1, :][:, [2, 0, 1]])
    assert summary["source_reference_time"].startswith("2024-01-01")
    assert "start" not in summary
    assert summary["persisted_values_verified"]


def test_static_rejects_dynamic_source_instead_of_silently_selecting_one_hour(tmp_path):
    path = tmp_path / "dynamic.nc"
    write_source(path)
    with pytest.raises(ValueError, match="Static source must contain one time"):
        run_cube(tmp_path, [path], end=START + timedelta(hours=1), static=True)
    assert not (tmp_path / "cube.zarr").exists()


def test_multiple_files_sort_and_half_open_crop(tmp_path):
    early, late = tmp_path / "early.nc", tmp_path / "late.nc"
    early_values = write_source(early, hours=(0, 1))
    late_values = write_source(late, hours=(2, 3))
    run_cube(tmp_path, [late, early], start=START + timedelta(hours=1), end=START + timedelta(hours=3),
             bbox=(0, 0.25, 0.25, 0.5))
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False) as cube:
        expected = np.stack([early_values[1, ::-1, :][:2, :2], late_values[0, ::-1, :][:2, :2]])
        np.testing.assert_array_equal(cube.temperature, expected)
        np.testing.assert_array_equal(cube.time.dt.hour, [1, 2])


@pytest.mark.parametrize("hours,match", [((0, 2), "Hourly coverage"), ((0, 0), "Duplicate")])
def test_missing_or_duplicate_hours_rejected(tmp_path, hours, match):
    source = tmp_path / "source.nc"
    write_source(source, hours=hours)
    with pytest.raises(ValueError, match=match):
        run_cube(tmp_path, [source])
    assert not (tmp_path / "cube.zarr").exists()


def test_grid_mismatch_rejected(tmp_path):
    first, second = tmp_path / "first.nc", tmp_path / "second.nc"
    write_source(first, hours=(0,))
    write_source(second, hours=(1,), lat=(0.25, 0.5, 0.75))
    with pytest.raises(ValueError, match="Source grid"):
        run_cube(tmp_path, [first, second])


def test_pressure_pa_selection_and_aliases(tmp_path):
    source = tmp_path / "source.nc"
    values = write_source(source, levels=(50000, 85000, 100000), aliases=True)
    run_cube(tmp_path, [source], pressure_levels=(500, 1000))
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False) as cube:
        assert cube.temperature.dims == ("time", "level", "latitude", "longitude")
        np.testing.assert_array_equal(cube.level, [1000, 500])
        assert cube.level.attrs["units"] == "hPa"
        np.testing.assert_array_equal(cube.temperature, values[:, [2, 0], ::-1, :][:, :, :, [2, 0, 1]])


def test_missing_pressure_level_rejected(tmp_path):
    source = tmp_path / "source.nc"
    write_source(source, levels=(500, 850), pressure_units="millibars")
    with pytest.raises(ValueError, match="Requested pressure"):
        run_cube(tmp_path, [source], pressure_levels=(700,))


def test_no_grid_point_in_bbox_rejected(tmp_path):
    source = tmp_path / "source.nc"
    write_source(source)
    with pytest.raises(ValueError, match="no source grid"):
        run_cube(tmp_path, [source], bbox=(10, 10, 11, 11))


def test_incomplete_destination_is_not_accepted_or_overwritten(tmp_path):
    destination = tmp_path / "cube.zarr"
    destination.mkdir()
    (destination / "partial-bytes").write_bytes(b"unfinished")
    with pytest.raises(FileExistsError):
        run_cube(tmp_path, [])
    assert (destination / "partial-bytes").read_bytes() == b"unfinished"
    assert not (destination / ".complete.json").exists()


def test_orphan_staging_directory_is_ignored_and_left_untouched(tmp_path):
    source = tmp_path / "source.nc"
    write_source(source)
    orphan = tmp_path / "cube.zarr.partial-orphan"
    orphan.mkdir()
    sentinel = orphan / "unknown-content.bin"
    sentinel.write_bytes(b"leave untouched")

    run_cube(tmp_path, [source])

    assert (tmp_path / "cube.zarr" / ".complete.json").is_file()
    assert sentinel.read_bytes() == b"leave untouched"


@pytest.mark.parametrize("lat,lon", [((0, 0.5), (0, 0.25)), ((0, 0.25), (0, 0.5)),
                                   ((0.125, 0.375), (0, 0.25)), ((0.125,), (0,))])
def test_non_native_grid_rejected(tmp_path, lat, lon):
    source = tmp_path / "source.nc"
    write_source(source, lat=lat, lon=lon)
    with pytest.raises(ValueError, match="native 0.25-degree"):
        run_cube(tmp_path, [source])


@pytest.mark.parametrize("lat,lon", [((0.25,), (0, 0.25)), ((0, 0.25), (0.25,)), ((0.25,), (0.25,))])
def test_single_spatial_axis_remains_a_dimension(tmp_path, lat, lon):
    source = tmp_path / "source.nc"
    values = write_source(source, lat=lat, lon=lon)
    run_cube(tmp_path, [source])
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False) as cube:
        assert cube.temperature.shape == (2, len(lat), len(lon))
        np.testing.assert_array_equal(cube.temperature, values[:, ::-1, :])


def test_non_aligned_bbox_removes_ncss_outer_grid_points(tmp_path):
    source = tmp_path / "source.nc"
    values = write_source(source, lon=(0, 0.25, 0.5))
    run_cube(tmp_path, [source], bbox=(0.01, 0.01, 0.49, 0.49))
    with xr.open_zarr(tmp_path / "cube.zarr", consolidated=False) as cube:
        np.testing.assert_array_equal(cube.latitude, [0.25])
        np.testing.assert_array_equal(cube.longitude, [0.25])
        np.testing.assert_array_equal(cube.temperature, values[:, 1:2, 1:2])


def test_variable_units_must_match_between_files(tmp_path):
    first, second = tmp_path / "first.nc", tmp_path / "second.nc"
    write_source(first, hours=(0,))
    write_source(second, hours=(1,), units="degree_Celsius")
    with pytest.raises(ValueError, match="units differ"):
        run_cube(tmp_path, [first, second])


def test_real_backend_reads_are_bounded_and_source_is_closed(tmp_path, monkeypatch):
    from xarray.backends.netCDF4_ import NetCDF4ArrayWrapper

    source = tmp_path / "source.nc"
    write_source(source, hours=range(48), lat=np.arange(20) * 0.25, lon=np.arange(20) * 0.25)
    read_shapes = []
    original_getitem = NetCDF4ArrayWrapper._getitem

    def record_read(array, key):
        result = original_getitem(array, key)
        if array.variable_name == "T":
            read_shapes.append(result.shape)
        return result

    monkeypatch.setattr(NetCDF4ArrayWrapper, "_getitem", record_read)
    run_cube(tmp_path, [source], end=START + timedelta(hours=48), bbox=(0, 0, 0.5, 0.5))
    assert read_shapes
    assert len(read_shapes) == 1
    assert all(time <= 48 and lat <= 3 and lon <= 3 for time, lat, lon in read_shapes)
    source.rename(tmp_path / "closed-source.nc")


def test_pressure_roi_materializes_all_levels_once_before_output_chunking(tmp_path, monkeypatch):
    from xarray.backends.netCDF4_ import NetCDF4ArrayWrapper

    source = tmp_path / "source.nc"
    levels = tuple(sorted(PRESSURE_LEVELS, reverse=True))
    write_source(source, hours=(0, 1), levels=tuple(level * 100 for level in levels))
    read_shapes = []
    original_getitem = NetCDF4ArrayWrapper._getitem

    def record_read(array, key):
        result = original_getitem(array, key)
        if array.variable_name == "T":
            read_shapes.append(result.shape)
        return result

    monkeypatch.setattr(NetCDF4ArrayWrapper, "_getitem", record_read)
    run_cube(tmp_path, [source], pressure_levels=levels)
    assert read_shapes == [(2, len(levels), 3, 3)]


def test_region_over_materialization_limit_keeps_bounded_lazy_reads(tmp_path, monkeypatch):
    from xarray.backends.netCDF4_ import NetCDF4ArrayWrapper
    import era5grits.cube as cube_module

    source = tmp_path / "source.nc"
    write_source(source, hours=(0, 1))
    read_shapes = []
    original_getitem = NetCDF4ArrayWrapper._getitem

    def record_read(array, key):
        result = original_getitem(array, key)
        if array.variable_name == "T":
            read_shapes.append(result.shape)
        return result

    monkeypatch.setattr(NetCDF4ArrayWrapper, "_getitem", record_read)
    monkeypatch.setattr(cube_module, "_MATERIALIZE_LIMIT_BYTES", 0)
    run_cube(tmp_path, [source])
    assert len(read_shapes) > 1
    assert all(lat <= 3 and lon <= 3 for _, lat, lon in read_shapes)
