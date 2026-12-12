import csv
import json
from pathlib import Path

import numpy as np
import pytest
import xarray as xr

from era5grits.spatial import create_boundary_mask, extract_stations_csv


@pytest.mark.parametrize("suffix", ["gpkg", "shp"])
def test_public_henan_boundary_mask_reads_projected_vector_and_chinese_property(tmp_path, suffix):
    gpd = pytest.importorskip("geopandas")
    fixture = Path(__file__).parent / "fixtures" / "henan_geoboundaries_china_adm1_2019.geojson"
    frame = gpd.read_file(fixture)
    frame["prov_zh"] = "河南省"
    frame = frame.to_crs("EPSG:3857")
    boundary_path = tmp_path / f"henan.{suffix}"
    if suffix == "gpkg":
        frame.to_file(boundary_path, layer="province", driver="GPKG")
    else:
        frame.to_file(boundary_path, driver="ESRI Shapefile", encoding="UTF-8")

    cube = xr.Dataset(coords={
        "latitude": np.arange(37.0, 29.5, -0.25),
        "longitude": np.arange(108.0, 118.0, 0.25),
    })
    mask = create_boundary_mask(
        cube, boundary_path,
        source="geoBoundaries CHN ADM1",
        version="snapshot 1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc",
        license="Public Domain (boundary-specific metadata)",
        feature_properties={"prov_zh": "河南省"},
    )

    assert bool(mask.inside_region.sel(latitude=34.75, longitude=113.5))
    assert not bool(mask.inside_region.sel(latitude=34.75, longitude=117.0))
    original = create_boundary_mask(cube, fixture, source="geoBoundaries CHN ADM1",
                                    version="2019", license="Public Domain")
    np.testing.assert_array_equal(mask.inside_region, original.inside_region)
    henan = mask.inside_region.sel(latitude=slice(36.5, 31.25), longitude=slice(110.25, 116.75))
    assert henan.size == 594 and henan.sum().item() == 257
    assert mask.attrs["boundary_source_crs"] == "EPSG:3857"
    assert mask.attrs["boundary_output_crs"] == "EPSG:4326"
    assert json.loads(mask.attrs["boundary_selected_properties"]) == {"prov_zh": "河南省"}
    assert mask.attrs["grid_definition"] == "NCAR ERA5 0.25 degree; global_row/global_col are zero-based"


def test_boundary_mask_includes_boundary_and_respects_holes_and_feature_selection(tmp_path):
    pytest.importorskip("shapely")
    geometry = {
        "type": "MultiPolygon",
        "coordinates": [
            [[(99, 1), (103, 1), (103, -1), (99, -1), (99, 1)],
             [(100.5, 0.5), (101.5, 0.5), (101.5, -0.5), (100.5, -0.5), (100.5, 0.5)]],
            [[(103.75, 0.25), (104.25, 0.25), (104.25, -0.25),
              (103.75, -0.25), (103.75, 0.25)]],
        ],
    }
    geojson = tmp_path / "boundary.geojson"
    geojson.write_text(json.dumps({
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"name": "Henan"}, "geometry": geometry},
            {"type": "Feature", "properties": {"name": "Other"}, "geometry": {
                "type": "Polygon", "coordinates": [[(99, 0), (99.2, 0), (99.2, -0.2),
                                                          (99, -0.2), (99, 0)]]}},
        ],
    }), encoding="utf-8")
    cube = xr.Dataset(coords={"latitude": [1.0, 0.0, -1.0],
                              "longitude": [99.0, 100.0, 101.0, 102.0, 103.0, 104.0]})

    mask = create_boundary_mask(
        cube, geojson, source="synthetic test boundary", version="1",
        license="test-only", feature_properties={"name": "Henan"},
    )

    assert bool(mask.inside_region.sel(latitude=1.0, longitude=99.0))
    assert not bool(mask.inside_region.sel(latitude=0.0, longitude=101.0))
    assert bool(mask.inside_region.sel(latitude=0.0, longitude=104.0))
    assert mask.global_row.values.tolist() == [356, 360, 364]
    assert mask.global_col.values.tolist() == [396, 400, 404, 408, 412, 416]
    assert mask.attrs["boundary_output_crs"] == "EPSG:4326"
    assert json.loads(mask.attrs["boundary_file_sha256_manifest"])["boundary.geojson"]


def test_station_extraction_uses_deterministic_nearest_cell_and_round_trips_values(tmp_path):
    cube = xr.Dataset(
        {
            "t2m": (("time", "latitude", "longitude"),
                    np.arange(18, dtype="float32").reshape(2, 3, 3), {"units": "K"}),
            "t": (("time", "level", "latitude", "longitude"),
                  np.arange(36, dtype="float32").reshape(2, 2, 3, 3), {"units": "K"}),
        },
        coords={
            "time": np.array(["2025-12-01T00", "2025-12-01T01"], dtype="datetime64[h]"),
            "level": [1000, 850],
            "latitude": [31.5, 31.25, 31.0],
            "longitude": [110.0, 110.25, 110.5],
        },
        attrs={
            "coverage": json.dumps({"t2m": {"present_hours": 2, "expected_hours": 3,
                                               "missing_hours": 1}}),
            "source_products": json.dumps([{"unit_id": "unit-a", "variable": "t2m"},
                                           {"unit_id": "unit-b", "variable": "t"}]),
        },
    )
    station_path = tmp_path / "stations.csv"
    station_path.write_text(
        "station_id,longitude,latitude\nA,110.25,31.25\nB,110.125,31.5\n",
        encoding="utf-8",
    )
    output_path = tmp_path / "extract.csv"

    result = extract_stations_csv(cube, station_path, output_path,
                                  variables=("t2m", "t"), time_chunk_hours=1)

    with output_path.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert result["rows"] == len(rows) == 12
    assert float(next(row["value"] for row in rows
                      if row["station_id"] == "A" and row["variable"] == "t2m"
                      and row["time_utc"].endswith("00:00:00Z"))) == 4.0
    assert all(row["grid_longitude"] == "110" for row in rows if row["station_id"] == "B")
    pressure_rows = [row for row in rows if row["station_id"] == "A" and row["variable"] == "t"
                     and row["time_utc"].endswith("00:00:00Z")]
    assert [(row["level_hpa"], float(row["value"])) for row in pressure_rows] == [
        ("1000", 4.0), ("850", 13.0)]
    metadata = json.loads((tmp_path / "extract.csv.metadata.json").read_text(encoding="utf-8"))
    assert metadata["coverage"]["t2m"]["missing_hours"] == 1
    assert metadata["source_unit_ids"] == {"t2m": ["unit-a"], "t": ["unit-b"]}


def test_station_outside_cube_extent_is_rejected(tmp_path):
    cube = xr.Dataset({"t2m": (("time", "latitude", "longitude"),
                                np.zeros((1, 2, 2), dtype="float32"))},
                      coords={"time": np.array(["2025-12-01"], dtype="datetime64[h]"),
                              "latitude": [31.5, 31.25], "longitude": [110.0, 110.25]})
    station_path = tmp_path / "outside.csv"
    station_path.write_text("station_id,longitude,latitude\nX,110.5,31.5\n", encoding="utf-8")

    with pytest.raises(ValueError, match="outside the cube bounding box"):
        extract_stations_csv(cube, station_path, tmp_path / "outside-output.csv", variables=("t2m",))
    assert not (tmp_path / "outside-output.csv").exists()
