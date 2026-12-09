"""Province masks and nearest-grid-point station extraction for published cubes."""

import csv
from hashlib import sha256
import json
import math
from pathlib import Path

import numpy as np
import xarray as xr

_EARTH_MEAN_RADIUS_M = 6_371_008.8


def create_boundary_mask(
    cube: xr.Dataset,
    boundary_path: Path | str,
    *,
    source: str,
    version: str,
    license: str,
    feature_properties: dict | None = None,
) -> xr.Dataset:
    """Create a grid-center mask from selected polygon features in a vector file.

    GeoPandas reads the source CRS and reprojects geometries to WGS84. The caller
    supplies the source, version and license after checking the boundary's terms.
    """
    import shapely
    from shapely.geometry import shape

    path = Path(boundary_path)
    if not path.is_file():
        raise FileNotFoundError(path)
    if not source.strip() or not version.strip() or not license.strip():
        raise ValueError("boundary source, version and license are required")
    if "latitude" not in cube.coords or "longitude" not in cube.coords:
        raise ValueError("cube must contain latitude and longitude coordinates")
    if cube.latitude.ndim != 1 or cube.longitude.ndim != 1:
        raise ValueError("cube latitude and longitude coordinates must be one-dimensional")

    features, source_crs = _read_boundary_features(path)
    if feature_properties:
        features = [feature for feature in features
                    if all(feature["properties"].get(key) == value
                           for key, value in feature_properties.items())]
    elif len(features) != 1:
        raise ValueError("feature_properties is required when the boundary file has multiple features")
    if not features:
        raise ValueError("no boundary feature matches feature_properties")

    geometries = [shape(feature["geometry"]) for feature in features if feature.get("geometry")]
    if not geometries or any(geometry.geom_type not in {"Polygon", "MultiPolygon"}
                             for geometry in geometries):
        raise ValueError("selected boundary features must contain polygon geometries")
    if any(not geometry.is_valid for geometry in geometries):
        raise ValueError("selected boundary geometry is invalid")
    if source_crs not in {"EPSG:4326", "OGC:CRS84"}:
        import geopandas as gpd

        frame = gpd.GeoDataFrame(geometry=geometries, crs=source_crs).to_crs("EPSG:4326")
        geometries = list(frame.geometry)
    boundary = shapely.union_all(geometries)

    latitudes = np.asarray(cube.latitude.values, dtype="float64")
    longitudes = np.asarray(cube.longitude.values, dtype="float64")
    lon_grid, lat_grid = np.meshgrid(longitudes, latitudes)
    points = shapely.points(lon_grid.ravel(), lat_grid.ravel())
    inside = np.asarray(shapely.covers(boundary, points), dtype=bool).reshape(lon_grid.shape)

    rows = _global_grid_index(cube, "latitude", latitudes)
    columns = _global_grid_index(cube, "longitude", longitudes)
    files = sorted(candidate for candidate in path.parent.glob(f"{path.stem}.*")
                   if candidate.is_file())
    file_hashes = {candidate.name: _file_sha256(candidate) for candidate in files}
    digest = sha256(json.dumps(file_hashes, sort_keys=True).encode("utf-8")).hexdigest()
    result = xr.Dataset(
        {"inside_region": (("latitude", "longitude"), inside)},
        coords={
            "latitude": cube.latitude,
            "longitude": cube.longitude,
            "global_row": ("latitude", rows),
            "global_col": ("longitude", columns),
        },
        attrs={
            "boundary_source": source,
            "boundary_version": version,
            "boundary_license": license,
            "boundary_source_crs": source_crs,
            "boundary_output_crs": "EPSG:4326",
            "boundary_selected_properties": json.dumps(feature_properties or {}, ensure_ascii=False),
            "boundary_file_sha256_manifest": json.dumps(file_hashes, ensure_ascii=False),
            "boundary_manifest_sha256": digest,
            "mask_rule": "WGS84 grid-cell centers covered by polygon; boundary included",
            "grid_definition": "NCAR ERA5 0.25 degree; global_row/global_col are zero-based",
        },
    )
    return result


def extract_stations_csv(
    cube: xr.Dataset,
    station_csv: Path | str,
    output_csv: Path | str,
    *,
    variables: tuple[str, ...] | list[str],
    time_chunk_hours: int = 168,
) -> dict:
    """Write selected cube values at nearest native grid points as a long CSV."""
    if time_chunk_hours < 1:
        raise ValueError("time_chunk_hours must be positive")
    if not variables or len(set(variables)) != len(variables):
        raise ValueError("variables must be non-empty and unique")
    for name in ("latitude", "longitude", "time"):
        if name not in cube.coords:
            raise ValueError(f"cube must contain a {name!r} coordinate")
    if "time" not in cube.dims:
        raise ValueError("station extraction requires a time-dependent cube")

    stations = _read_stations(station_csv)
    latitudes = np.asarray(cube.latitude.values, dtype="float64")
    longitudes = np.asarray(cube.longitude.values, dtype="float64")
    normalized_longitudes = ((longitudes + 180) % 360) - 180
    if np.any(np.asarray([s["latitude"] for s in stations]) < latitudes.min()) or \
       np.any(np.asarray([s["latitude"] for s in stations]) > latitudes.max()):
        raise ValueError("station latitude falls outside the cube bounding box")
    if np.any(np.asarray([s["longitude"] for s in stations]) < normalized_longitudes.min()) or \
       np.any(np.asarray([s["longitude"] for s in stations]) > normalized_longitudes.max()):
        raise ValueError("station longitude falls outside the cube bounding box")

    row_indexes, column_indexes, matches = _nearest_grid_points(
        stations, latitudes, normalized_longitudes, cube
    )
    station_names = [station["station_id"] for station in stations]
    station_index = xr.DataArray(row_indexes, dims="station", coords={"station": station_names})
    column_index = xr.DataArray(column_indexes, dims="station", coords={"station": station_names})
    selected = {}
    for name in variables:
        if name not in cube.data_vars:
            raise ValueError(f"cube has no data variable {name!r}")
        data = cube[name]
        if not {"time", "latitude", "longitude"} <= set(data.dims):
            raise ValueError(f"{name!r} must have time, latitude and longitude dimensions")
        if set(data.dims) - {"time", "level", "latitude", "longitude"}:
            raise ValueError(f"{name!r} has unsupported dimensions: {data.dims}")
        values = data.isel(latitude=station_index, longitude=column_index)
        order = [dim for dim in ("time", "level", "station") if dim in values.dims]
        selected[name] = values.transpose(*order)

    output_path = Path(output_csv)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fields = ["station_id", "input_longitude", "input_latitude", "grid_longitude",
              "grid_latitude", "global_row", "global_col", "distance_m", "time_utc",
              "variable", "unit", "level_hpa", "value"]
    row_coords = np.asarray(cube.global_row.values) if "global_row" in cube.coords else \
        np.rint((90 - latitudes) * 4).astype("int32")
    col_coords = np.asarray(cube.global_col.values) if "global_col" in cube.coords else \
        np.rint((normalized_longitudes % 360) * 4).astype("int32")

    rows_written = 0
    with output_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for name, data in selected.items():
            levels = np.asarray(data.level.values) if "level" in data.dims else [None]
            unit = str(data.attrs.get("units", ""))
            for begin in range(0, data.sizes["time"], time_chunk_hours):
                end = min(begin + time_chunk_hours, data.sizes["time"])
                values = np.asarray(data.isel(time=slice(begin, end)).to_numpy())
                times = np.asarray(cube.time.isel(time=slice(begin, end)).values).astype("datetime64[s]")
                for time_index, timestamp in enumerate(times):
                    time_text = np.datetime_as_string(timestamp, unit="s") + "Z"
                    for station_index_value, station in enumerate(stations):
                        base = {
                            "station_id": station["station_id"],
                            "input_longitude": format(station["longitude"], ".17g"),
                            "input_latitude": format(station["latitude"], ".17g"),
                            "grid_longitude": format(float(longitudes[column_indexes[station_index_value]]), ".17g"),
                            "grid_latitude": format(float(latitudes[row_indexes[station_index_value]]), ".17g"),
                            "global_row": int(row_coords[row_indexes[station_index_value]]),
                            "global_col": int(col_coords[column_indexes[station_index_value]]),
                            "distance_m": format(matches[station_index_value]["distance_m"], ".17g"),
                            "time_utc": time_text,
                            "variable": name,
                            "unit": unit,
                        }
                        for level_index, level in enumerate(levels):
                            value = values[time_index, level_index, station_index_value] \
                                if level is not None else values[time_index, station_index_value]
                            writer.writerow({**base,
                                             "level_hpa": "" if level is None else format(float(level), ".17g"),
                                             "value": "" if not np.isfinite(value) else format(float(value), ".17g")})
                            rows_written += 1

    source_products = json.loads(cube.attrs.get("source_products", "[]"))
    coverage = json.loads(cube.attrs.get("coverage", "{}"))
    metadata = {
        "schema_version": "era5grits-station-extract-1",
        "station_csv_sha256": _file_sha256(Path(station_csv)),
        "output_csv": output_path.name,
        "distance": "haversine on sphere; mean Earth radius 6371008.8 m",
        "tie_rule": "lowest global_row, then lowest global_col",
        "coverage": coverage,
        "source_unit_ids": {
            name: sorted({record["unit_id"] for record in source_products
                          if record.get("variable") == name and record.get("unit_id")})
            for name in variables
        },
        "stations": [{**station, **matches[index],
                      "global_row": int(row_coords[row_indexes[index]]),
                      "global_col": int(col_coords[column_indexes[index]])}
                     for index, station in enumerate(stations)],
    }
    metadata_path = output_path.with_suffix(output_path.suffix + ".metadata.json")
    metadata_path.write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {"output_csv": str(output_path), "metadata_path": str(metadata_path),
            "rows": rows_written, "stations": len(stations), "variables": list(variables)}


def _read_stations(path: Path | str) -> list[dict]:
    station_path = Path(path)
    with station_path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"station_id", "longitude", "latitude"}
        if not reader.fieldnames or not required <= set(reader.fieldnames):
            raise ValueError("station CSV requires station_id,longitude,latitude columns")
        stations = []
        seen = set()
        for line_number, row in enumerate(reader, start=2):
            station_id = row["station_id"].strip()
            if not station_id or station_id in seen:
                raise ValueError(f"empty or duplicate station_id on line {line_number}")
            seen.add(station_id)
            try:
                longitude = float(row["longitude"])
                latitude = float(row["latitude"])
            except (TypeError, ValueError) as error:
                raise ValueError(f"invalid station coordinates on line {line_number}") from error
            if not math.isfinite(longitude) or not math.isfinite(latitude) or \
               not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
                raise ValueError(f"station coordinates out of range on line {line_number}")
            stations.append({"station_id": station_id, "longitude": longitude, "latitude": latitude})
    if not stations:
        raise ValueError("station CSV contains no stations")
    return stations


def _read_boundary_features(path: Path) -> tuple[list[dict], str]:
    if path.suffix.lower() in {".json", ".geojson"}:
        document = json.loads(path.read_text(encoding="utf-8-sig"))
        if document.get("type") == "FeatureCollection":
            features = document.get("features", [])
        elif document.get("type") == "Feature":
            features = [document]
        else:
            raise ValueError("GeoJSON boundary must be a Feature or FeatureCollection")
        crs_object = document.get("crs")
        if crs_object is None:
            return features, "EPSG:4326"
        properties = crs_object.get("properties", {})
        crs_name = str(properties.get("name", ""))
        if crs_name.upper() in {"EPSG:4326", "URN:OGC:DEF:CRS:EPSG::4326", "OGC:CRS84"}:
            return features, "EPSG:4326" if "4326" in crs_name else "OGC:CRS84"
        return features, crs_name

    import geopandas as gpd
    from shapely.geometry import mapping

    frame = gpd.read_file(path)
    if frame.crs is None:
        raise ValueError("boundary file has no CRS; assign its documented source CRS first")
    features = [{"geometry": mapping(geometry), "properties": row}
                for geometry, row in zip(frame.geometry, frame.drop(columns=frame.geometry.name).to_dict("records"))]
    return features, frame.crs.to_string()


def _nearest_grid_points(stations, latitudes, longitudes, cube):
    rows = _global_grid_index(cube, "latitude", latitudes)
    columns = _global_grid_index(cube, "longitude", longitudes)
    row_indexes, column_indexes, matches = [], [], []
    for station in stations:
        delta_lat = np.radians(latitudes - station["latitude"])
        delta_lon = np.radians(((longitudes - station["longitude"] + 180) % 360) - 180)
        lat1 = math.radians(station["latitude"])
        haversine = np.sin(delta_lat[:, None] / 2) ** 2 + \
            math.cos(lat1) * np.cos(np.radians(latitudes))[:, None] * np.sin(delta_lon[None, :] / 2) ** 2
        distances = 2 * _EARTH_MEAN_RADIUS_M * np.arcsin(np.sqrt(np.clip(haversine, 0, 1)))
        nearest = float(distances.min())
        tied_rows, tied_columns = np.where(np.isclose(distances, nearest, rtol=1e-12, atol=1e-9))
        index = min(zip(tied_rows, tied_columns),
                    key=lambda pair: (rows[pair[0]], columns[pair[1]]))
        row_indexes.append(int(index[0]))
        column_indexes.append(int(index[1]))
        matches.append({"grid_longitude": float(longitudes[index[1]]),
                        "grid_latitude": float(latitudes[index[0]]),
                        "distance_m": float(distances[index])})
    return row_indexes, column_indexes, matches


def _global_grid_index(cube, coordinate_name, values):
    coordinate_key = "global_row" if coordinate_name == "latitude" else "global_col"
    if coordinate_name == "latitude":
        exact = (90 - values) * 4
    else:
        exact = (values % 360) * 4
    rounded = np.rint(exact)
    if not np.allclose(exact, rounded, rtol=0, atol=1e-7):
        raise ValueError("cube coordinates do not match the NCAR 0.25 degree grid")
    if coordinate_key in cube.coords:
        existing = np.asarray(cube[coordinate_key].values, dtype="int32")
        if not np.array_equal(existing, rounded.astype("int32")):
            raise ValueError(f"cube {coordinate_key} does not match its coordinates")
        return existing
    return rounded.astype("int32")


def _file_sha256(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
