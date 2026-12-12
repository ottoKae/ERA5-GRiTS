from datetime import UTC, datetime, timedelta
import json

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import xarray as xr

from era5grits.cube import build_cube
from era5grits.cube_access import open_cube


START = datetime(2024, 1, 1, tzinfo=UTC)
BBOX = (0, 0, 0.25, 0.25)


def publish_product(root, variable, product, hours, unit_id, *, static=False, units="K", offset=0,
                    latitudes=(0, 0.25), longitudes=(0, 0.25), bbox=BBOX):
    source = root / f"{unit_id}.nc"
    values = np.arange(len(hours) * 4, dtype="float32").reshape(len(hours), 2, 2)
    values += offset
    dataset = xr.Dataset(
        {"T": (("time", "lat", "lon"), values, {"units": units})},
        coords={"time": np.asarray([(START + timedelta(hours=hour)).replace(tzinfo=None)
                                    for hour in hours], dtype="datetime64[ns]"),
                "lat": np.asarray(latitudes), "lon": np.asarray(longitudes)},
    )
    dataset.to_netcdf(source, engine="netcdf4")
    start = START + timedelta(hours=hours[0])
    end = start + timedelta(hours=1) if static else START + timedelta(hours=hours[-1] + 1)
    relative = f"products/{unit_id}/{variable}.zarr"
    build_cube([source], root / relative, variable=variable, source_variable="T",
               start=start, end=end, bbox=bbox, static=static)
    return {"schema_version": "era5grits-catalog-2", "unit_id": unit_id,
            "product": product, "variable": variable,
            "start": None if static else start.isoformat(),
            "end_exclusive": None if static else end.isoformat(),
            "path": relative, "source": "test fixture"}


def write_catalog(root, records):
    pq.write_table(pa.Table.from_pylist(records), root / "catalog.parquet")


@pytest.mark.parametrize("midnight", ["2024-02-01", "2024-03-01", "2025-01-01"])
def test_open_cube_merges_adjacent_products_and_static_field(tmp_path, midnight):
    boundary = datetime.fromisoformat(midnight).replace(tzinfo=UTC)
    hour = (boundary - START) // timedelta(hours=1)
    first = publish_product(tmp_path, "t2m", "surface", (hour - 1,), "before", offset=270)
    second = publish_product(tmp_path, "t2m", "surface", (hour,), "after", offset=275)
    static = publish_product(tmp_path, "lsm", "invariant", (0,), "land", static=True, units="(0-1)")
    write_catalog(tmp_path, [second, first, static])

    start, end = boundary - timedelta(hours=1), boundary + timedelta(hours=1)
    with open_cube(tmp_path, ["t2m", "lsm"], start, end, chunks=None) as cube:
        np.testing.assert_array_equal(cube.time.values, np.datetime64(midnight, "h") + [-1, 0])
        np.testing.assert_array_equal(cube.t2m.values[:, -1, 0], [270, 275])
        assert cube.t2m.attrs["units"] == "K"
        assert cube.t2m.dims == ("time", "latitude", "longitude")
        assert cube.lsm.dims == ("latitude", "longitude")
        assert cube.sizes == {"time": 2, "latitude": 2, "longitude": 2}
        coverage = json.loads(cube.attrs["coverage"])
        assert coverage["t2m"]["missing_hours"] == 0
        assert len(json.loads(cube.attrs["source_products"])) == 3


def test_open_cube_rejects_conflicting_units_across_products(tmp_path):
    first = publish_product(tmp_path, "t2m", "surface", (743,), "jan", units="K")
    second = publish_product(tmp_path, "t2m", "surface", (744,), "feb", units="degC")
    write_catalog(tmp_path, [first, second])
    start = START + timedelta(hours=743)
    with pytest.raises(ValueError, match="Conflicting units for 't2m'") as error:
        open_cube(tmp_path, ["t2m"], start, start + timedelta(hours=2), chunks=None)
    assert "K" in str(error.value) and "degC" in str(error.value)


def test_open_cube_rejects_gaps_unless_partial_is_explicit(tmp_path):
    first = publish_product(tmp_path, "t2m", "surface", (0,), "hour-0")
    last = publish_product(tmp_path, "t2m", "surface", (2,), "hour-2")
    write_catalog(tmp_path, [first, last])
    with pytest.raises(ValueError, match="Incomplete 't2m' coverage.*missing 1 of 3"):
        open_cube(tmp_path, ["t2m"], START, START + timedelta(hours=3), chunks=None)

    with open_cube(tmp_path, ["t2m"], START, START + timedelta(hours=3),
                   allow_partial=True, chunks=None) as cube:
        np.testing.assert_array_equal(cube.time.values, np.arange(
            np.datetime64("2024-01-01"), np.datetime64("2024-01-01T03"), np.timedelta64(1, "h")))
        assert np.isnan(cube.t2m.isel(time=1).values).all()
        coverage = json.loads(cube.attrs["coverage"])
        assert coverage["t2m"]["missing_hours"] == 1
        assert coverage["t2m"]["missing_intervals"] == [[
            "2024-01-01T01:00:00.000000000", "2024-01-01T02:00:00.000000000"]]


def test_open_cube_partial_does_not_union_different_spatial_grids(tmp_path):
    first = publish_product(tmp_path, "t2m", "surface", (0,), "grid-a")
    second = publish_product(tmp_path, "d2m", "surface", (0,), "grid-b",
                             latitudes=(0.25, 0.5), bbox=(0, 0.25, 0.25, 0.5))
    write_catalog(tmp_path, [first, second])

    with pytest.raises(ValueError, match="align|indexes|same coordinates"):
        open_cube(tmp_path, ["t2m", "d2m"], START, START + timedelta(hours=1),
                  allow_partial=True, chunks=None)


def test_open_cube_keeps_referenced_time_bounds(tmp_path):
    unit_id = "forecast-bounds"
    relative = f"products/{unit_id}/lsp.zarr"
    path = tmp_path / relative
    time = np.asarray([np.datetime64("2024-01-01T01")])
    bounds = np.asarray([[np.datetime64("2024-01-01"), np.datetime64("2024-01-01T01")]])
    dataset = xr.Dataset(
        {"lsp": (("time", "latitude", "longitude"), np.ones((1, 2, 2), dtype="float32")),
         "time_bounds": (("time", "bounds"), bounds)},
        coords={"time": time, "latitude": [0, 0.25], "longitude": [0, 0.25], "bounds": [0, 1]},
    )
    dataset.time.attrs["bounds"] = "time_bounds"
    dataset.to_zarr(path, mode="w", consolidated=False)
    write_catalog(tmp_path, [{"unit_id": unit_id, "product": "forecast_accumulated", "variable": "lsp",
                              "start": "2024-01-01T00:00:00+00:00",
                              "end_exclusive": "2024-01-01T02:00:00+00:00",
                              "path": relative, "source": "test"}])

    with open_cube(tmp_path, ["lsp"], START + timedelta(hours=1),
                   START + timedelta(hours=2), chunks=None) as cube:
        assert cube.time.attrs["bounds"] == "time_bounds"
        np.testing.assert_array_equal(cube.time_bounds.values, bounds)


def test_open_cube_requires_identity_when_products_overlap(tmp_path):
    first = publish_product(tmp_path, "t2m", "surface", (0,), "source-a")
    second = publish_product(tmp_path, "t2m", "surface", (0,), "source-b")
    write_catalog(tmp_path, [first, second])
    with pytest.raises(ValueError, match="overlapping products contain duplicate times"):
        open_cube(tmp_path, ["t2m"], START, START + timedelta(hours=1), chunks=None)

    with open_cube(tmp_path, ["t2m"], START, START + timedelta(hours=1),
                   unit_ids={"t2m": "source-a"}, chunks=None) as cube:
        assert cube.t2m.shape == (1, 2, 2)


def test_open_cube_selects_legacy_catalog_entry_by_exact_path(tmp_path):
    first = publish_product(tmp_path, "t2m", "surface", (0,), "legacy-a")
    second = publish_product(tmp_path, "t2m", "surface", (0,), "legacy-b")
    first.pop("unit_id")
    second.pop("unit_id")
    write_catalog(tmp_path, [first, second])

    with open_cube(tmp_path, ["t2m"], START, START + timedelta(hours=1),
                   unit_ids={"t2m": first["path"]}, chunks=None) as cube:
        np.testing.assert_array_equal(
            cube.t2m.values, np.array([2, 3, 0, 1], dtype="float32").reshape(1, 2, 2))


def test_open_cube_requires_time_window_for_dynamic_data(tmp_path):
    with pytest.raises(ValueError, match="start and end are required"):
        open_cube(tmp_path, ["t2m"])
