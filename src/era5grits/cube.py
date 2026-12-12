"""Build native-grid ERA5 analysis cubes from downloaded NetCDF files."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from dask.callbacks import Callback

import numpy as np
import xarray as xr
from zarr.codecs import BloscCodec, BloscShuffle


_MATERIALIZE_LIMIT_BYTES = 256 * 1024**2


def build_cube(
    files: list[Path], destination: Path, *, variable: str, source_variable: str,
    start: datetime, end: datetime, bbox: tuple[float, float, float, float],
    pressure_levels: tuple[int, ...] = (), provenance: dict | None = None,
    storage_layout: str = "daily", check=None, static: bool = False,
) -> dict:
    """Write hourly analysis, or one invariant field with its source timestamp.

    Naive datetimes denote UTC. Values undergo xarray's CF mask/scale decoding;
    spatial operations only select and reorder existing 0.25-degree grid points.
    A singleton spatial axis can verify grid-point registration, but its spacing
    relies on the NCAR source contract because no neighbouring point is present.
    Existing outputs are never overwritten. Failed staging directories remain
    separate from the final destination for inspection.
    For static fields, start/end select the one source reference hour; the output
    has no time dimension and is never broadcast onto a requested hourly axis.
    """
    destination = Path(destination)
    check = check or (lambda: None)
    check()
    if destination.exists():
        raise FileExistsError(f"Cube already exists: {destination}")
    start64, end64 = _hour(start), _hour(end)
    if start64 >= end64:
        raise ValueError("start must precede end")
    expected = np.arange(start64, end64, np.timedelta64(1, "h"))
    if static and (len(expected) != 1 or pressure_levels):
        raise ValueError("Static fields require one source reference hour and no pressure levels")
    datasets = []
    arrays = []
    reference = None
    reference_units = None
    materialized_bytes = 0
    try:
        for path in files:
            check()
            source = (xr.open_zarr(path, consolidated=False, decode_timedelta=False) if path.suffix == '.zarr'
                      else xr.open_dataset(path, decode_timedelta=False))
            datasets.append(source)
            data = _analysis_array(source, source_variable, pressure_levels)
            if static and (data.sizes["time"] != 1 or "level" in data.dims):
                raise ValueError("Static source must contain one time and a two-dimensional field")
            units = str(data.attrs.get("units", "")).strip()
            if reference is not None and units != reference_units:
                raise ValueError(f"Source variable units differ: {path} ({units!r} != {reference_units!r})")
            reference_units = units
            grid = {name: (np.sort(data[name].values)[::-1] if name == "latitude"
                           else np.sort(data[name].values) if name == "longitude"
                           else data[name].values)
                    for name in data.dims if name != "time"}
            if reference is not None and (
                grid.keys() != reference.keys()
                or any(not np.array_equal(grid[key], reference[key]) for key in grid)
            ):
                raise ValueError(f"Source grid or pressure levels differ: {path}")
            reference = grid
            times = data.time.values
            if not np.issubdtype(times.dtype, np.datetime64):
                raise ValueError(f"Expected Gregorian datetime64 time: {path}")
            time_indices = np.flatnonzero((times >= start64) & (times < end64))
            if not len(time_indices):
                continue
            time_selector = (slice(int(time_indices[0]), int(time_indices[-1]) + 1)
                             if np.all(np.diff(time_indices) == 1) else time_indices)
            west, south, east, north = bbox
            longitude = data.longitude.values
            within_lon = ((longitude >= west) & (longitude <= east) if west <= east
                          else (longitude >= west) | (longitude <= east))
            longitude_indices = np.flatnonzero(within_lon)
            latitude_indices = np.flatnonzero(
                (data.latitude.values >= south) & (data.latitude.values <= north))
            if not len(latitude_indices) or not len(longitude_indices):
                raise ValueError("bbox contains no source grid-point centres")
            latitude_groups = np.split(
                latitude_indices, np.flatnonzero(np.diff(latitude_indices) != 1) + 1)
            longitude_groups = np.split(
                longitude_indices, np.flatnonzero(np.diff(longitude_indices) != 1) + 1)
            selected = []
            for longitude_group in longitude_groups:
                latitude_parts = [data.isel(
                    time=time_selector,
                    latitude=slice(int(latitude_group[0]), int(latitude_group[-1]) + 1),
                    longitude=slice(int(longitude_group[0]), int(longitude_group[-1]) + 1),
                ) for latitude_group in latitude_groups]
                selected.append(
                    xr.concat(latitude_parts, dim="latitude", coords="minimal", compat="equals")
                    if len(latitude_parts) > 1 else latitude_parts[0])
            data = (xr.concat(selected, dim="longitude", coords="minimal", compat="equals")
                    if len(selected) > 1 else selected[0])
            region_bytes = int(np.prod(tuple(data.sizes.values()), dtype=np.int64)) * data.dtype.itemsize
            if materialized_bytes + region_bytes <= _MATERIALIZE_LIMIT_BYTES:
                data.load()
                materialized_bytes += region_bytes
            data = data.sortby("longitude").sortby("latitude", ascending=False)
            # Chunk only after source indexing/materialization; the source must
            # see all requested levels together when this fits the memory budget.
            arrays.append(data.chunk({"time": 24, "latitude": 128, "longitude": 128,
                                      **({"level": 1} if "level" in data.dims else {})}))
        if not arrays:
            raise ValueError("No source timesteps in the requested interval")
        combined = xr.concat(arrays, dim="time", join="exact", coords="minimal", compat="equals")
        combined = combined.sortby("time")
        actual = combined.time.values.astype("datetime64[ns]")
        if len(np.unique(actual)) != len(actual):
            raise ValueError("Duplicate source timestamps in the requested interval")
        if not np.array_equal(actual, expected):
            missing = np.setdiff1d(expected, actual)
            unexpected = np.setdiff1d(actual, expected)
            raise ValueError(f"Hourly coverage mismatch: missing={missing[:5]}, unexpected={unexpected[:5]}")

        cube = combined.rename(variable).to_dataset()
        if static:
            cube = cube.isel(time=0, drop=True).assign_coords(source_reference_time=actual[0])
        chunks = {**({"time": len(expected) if storage_layout == "monthly" else 24} if not static else {}),
                  "latitude": cube.sizes["latitude"], "longitude": cube.sizes["longitude"],
                  **({"level": 4 if storage_layout == "monthly" else 1} if "level" in cube.dims else {})}
        cube = cube.assign_coords(
            global_row=("latitude", np.rint((90 - cube.latitude.values) * 4).astype("int32")),
            global_col=("longitude", np.rint((cube.longitude.values % 360) * 4).astype("int32")),
        ).chunk(chunks)
        _check_requested_grid(cube, provenance)
        cube.global_row.attrs["definition"] = "zero-based; latitude=90-row*0.25; 721 rows"
        cube.global_col.attrs["definition"] = "zero-based; longitude=(col*0.25)%360; 1440 columns"
        # NetCDF packing metadata must not encode already-decoded values again.
        for name in cube.variables:
            cube[name].encoding = {}
        cube.latitude.attrs.update(standard_name="latitude", units="degrees_north", axis="Y")
        cube.longitude.attrs.update(standard_name="longitude", units="degrees_east", axis="X")
        time_coordinate = "source_reference_time" if static else "time"
        if static:
            cube.source_reference_time.attrs["long_name"] = "Reference timestamp in the invariant source file"
        else:
            cube.time.attrs.update(standard_name="time", axis="T")
        operations = ["CF mask_and_scale decoding", "longitude normalization to [-180,180)",
                      "longitude ascending / latitude descending", "native grid-point bbox selection",
                      "half-open UTC time selection", "lossless Zarr compression; no interpolation"]
        if "level" in cube.dims:
            operations.append("pressure coordinate normalized to hPa and selected by value")
        if static:
            operations.append("single invariant field; retain source_reference_time without temporal broadcasting")
        cube.attrs.update(
            Conventions="CF-1.10", title="ERA5-GRiTS invariant field" if static else "ERA5-GRiTS hourly analysis",
            temporal_semantics="invariant" if static else "instantaneous_analysis", spatial_alignment_mode="native_grid_subset",
            resolution_degrees=0.25, resampling="none", source_variable=source_variable,
            global_grid="NCAR ERA5 0.25 degree; 721x1440; cell_id=global_row*1440+global_col",
            processing_operations=json.dumps(operations),
            provenance=json.dumps(provenance or {}, ensure_ascii=False),
        )
        summary = {
            "path": str(destination), "variable": variable, "source_variable": source_variable,
            "dimensions": dict(cube.sizes), "start": str(actual[0]), "end": str(actual[-1]),
            "requested_start": str(start64), "requested_end_exclusive": str(end64),
            "bbox": list(bbox), "longitude_range": [float(cube.longitude.min()), float(cube.longitude.max())],
            "latitude_range": [float(cube.latitude.min()), float(cube.latitude.max())],
            "pressure_levels_hpa": cube.level.values.tolist() if "level" in cube.dims else [],
            "source_files": [str(Path(path).resolve()) for path in files],
            "processing_operations": operations, "provenance": provenance or {},
            "storage_layout": storage_layout, "chunks": chunks,
        }
        if static:
            for name in ("start", "end", "requested_start", "requested_end_exclusive"):
                summary.pop(name)
            summary.update(temporal_semantics="invariant", source_reference_time=str(actual[0]))
        destination.parent.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=destination.name + ".partial-", dir=destination.parent))
        check()
        with Callback(pretask=lambda *args: check()):
            cube.to_zarr(
                staging, mode="w", zarr_format=3, consolidated=False, safe_chunks=True,
                encoding={variable: {"compressors": [BloscCodec(cname="zstd", clevel=5, shuffle=BloscShuffle.shuffle)]},
                          time_coordinate: {"dtype": "int64", "units": "seconds since 1970-01-01", "calendar": "proleptic_gregorian"}},
            )
        # Verify the persisted values before permitting raw-cache eviction.
        check()
        with xr.open_zarr(staging, consolidated=False, chunks=None) as stored, Callback(pretask=lambda *args: check()):
            for name in cube.coords:
                check()
                np.testing.assert_array_equal(stored[name].values, cube[name].values, strict=True)
            for offset in range(0, len(expected), 24):
                check()
                selection = {} if static else {"time": slice(offset, offset + 24)}
                np.testing.assert_array_equal(stored[variable].isel(selection).values,
                                              cube[variable].isel(selection).values, strict=True)
        summary["persisted_values_verified"] = True
        check()
        (staging / ".complete.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        staging.rename(destination)
        return summary
    finally:
        for source in datasets:
            source.close()


def build_forecast_cube(
    files: list[Path], destination: Path, *, variable: str, source_variable: str,
    start: datetime, end: datetime, bbox: tuple[float, float, float, float],
    pressure_levels: tuple[int, ...] = (), provenance: dict | None = None,
    storage_layout: str = "monthly", check=None, static: bool = False,
) -> dict:
    """Build hourly accumulated forecasts while retaining their run and step."""
    destination = Path(destination)
    check = check or (lambda: None)
    check()
    if destination.exists():
        raise FileExistsError(f"Cube already exists: {destination}")
    start64, end64 = _hour(start), _hour(end)
    if start64 >= end64:
        raise ValueError("start must precede end")
    expected = np.arange(start64, end64, np.timedelta64(1, "h"))
    times, references, periods, value_parts = [], [], [], []
    reference_grid = None
    reference_units = None
    reference_attrs = None
    materialized_bytes = 0
    for path in files:
        check()
        source = (xr.open_zarr(path, consolidated=False, decode_timedelta=False, chunks=None)
                  if Path(path).suffix == ".zarr" else
                  xr.open_dataset(path, decode_timedelta=False))
        try:
            data = source[source_variable]
            aliases = {"lat": "latitude", "lon": "longitude"}
            data = data.rename({name: target for name, target in aliases.items() if name in data.dims})
            units = str(data.attrs.get("units", "")).strip()
            if units != "m":
                raise ValueError(f"Unsupported accumulated precipitation units: {units!r}")
            for name, expected_code in (("ecmwf_local_table", 128), ("ecmwf_parameter", 142)):
                if int(data.attrs.get(name, -1)) != expected_code:
                    raise ValueError(f"Unexpected LSP parameter identity: {name}={data.attrs.get(name)!r}")
            if reference_units is not None and units != reference_units:
                raise ValueError(f"Forecast source units differ: {path}")
            reference_units = units
            grid = {}
            for name in ("latitude", "longitude"):
                coordinate = data[name]
                if name == "longitude":
                    coordinate = ((coordinate.astype("float64") + 180) % 360) - 180
                    data = data.assign_coords(longitude=coordinate)
                values = coordinate.values
                ordered = np.sort(values)
                if (values.ndim != 1 or not np.isfinite(values).all()
                        or not np.allclose(ordered / 0.25, np.rint(ordered / 0.25), rtol=0, atol=1e-8)
                        or (len(values) > 1 and not np.allclose(np.diff(ordered), 0.25, rtol=0, atol=1e-8))):
                    raise ValueError(f"Expected a regular native 0.25-degree {name} grid")
                grid[name] = ordered[::-1] if name == "latitude" else ordered
            if reference_grid is not None and any(
                    not np.array_equal(grid[name], reference_grid[name]) for name in grid):
                raise ValueError(f"Forecast source grid differs: {path}")
            reference_grid = grid

            if {"forecast_initial_time", "forecast_hour"} <= set(data.dims):
                if set(data.dims) != {"forecast_initial_time", "forecast_hour", "latitude", "longitude"}:
                    raise ValueError(f"Unsupported forecast dimensions: {data.dims}")
                initial = source["forecast_initial_time"].values
                if not np.issubdtype(initial.dtype, np.datetime64):
                    raise ValueError("forecast_initial_time must decode to Gregorian datetimes")
                initial = initial.astype("datetime64[ns]")
                step_coordinate = source["forecast_hour"]
                step_units = str(step_coordinate.attrs.get("units", "")).strip().lower()
                if step_units not in {"h", "hr", "hour", "hours"}:
                    raise ValueError(f"Unsupported forecast_hour units: {step_units!r}")
                step_values = step_coordinate.values
                if np.issubdtype(step_values.dtype, np.timedelta64):
                    step_values = step_values / np.timedelta64(1, "h")
                step_values = np.asarray(step_values, dtype="float64")
                if (not np.isfinite(step_values).all()
                        or not np.array_equal(step_values, np.rint(step_values))):
                    raise ValueError("Forecast steps must be integer hours")
                step_values = step_values.astype("int32")
                valid = initial[:, None] + step_values[None, :].astype("timedelta64[h]")
                selection = (valid >= start64) & (valid < end64)
                if not selection.any():
                    continue
                indexers = {}
                time_index = None
            elif "time" in data.dims and "forecast_reference_time" in source.coords \
                    and "forecast_period" in source.coords and "time_bounds" in source:
                if set(data.dims) != {"time", "latitude", "longitude"}:
                    raise ValueError(f"Unsupported canonical forecast dimensions: {data.dims}")
                valid = source.time.values
                if not np.issubdtype(valid.dtype, np.datetime64):
                    raise ValueError("Forecast valid time must decode to Gregorian datetimes")
                valid = valid.astype("datetime64[ns]")
                time_index = np.flatnonzero((valid >= start64) & (valid < end64))
                if not len(time_index):
                    continue
                selection = None
                indexers = {"time": slice(int(time_index[0]), int(time_index[-1]) + 1)}
                initial = source.forecast_reference_time.values[time_index].astype("datetime64[ns]")
                step_values = source.forecast_period.values[time_index]
                if np.issubdtype(step_values.dtype, np.timedelta64):
                    step_values = step_values / np.timedelta64(1, "h")
                step_values = np.asarray(step_values, dtype="int32")
                valid = valid[time_index]
            else:
                raise ValueError(f"Unsupported forecast dimensions or coordinates: {data.dims}")

            west, south, east, north = bbox
            longitude = data.longitude.values
            within_lon = (longitude >= west) & (longitude <= east)
            latitude = data.latitude.values
            within_lat = (latitude >= south) & (latitude <= north)
            longitude_indices = np.flatnonzero(within_lon)
            latitude_indices = np.flatnonzero(within_lat)
            if not len(latitude_indices) or not len(longitude_indices):
                raise ValueError("bbox contains no source grid-point centres")
            latitude_groups = np.split(latitude_indices, np.flatnonzero(np.diff(latitude_indices) != 1) + 1)
            longitude_groups = np.split(longitude_indices, np.flatnonzero(np.diff(longitude_indices) != 1) + 1)
            selected = []
            for longitude_group in longitude_groups:
                latitude_parts = [data.isel(
                    **indexers,
                    latitude=slice(int(latitude_group[0]), int(latitude_group[-1]) + 1),
                    longitude=slice(int(longitude_group[0]), int(longitude_group[-1]) + 1),
                ) for latitude_group in latitude_groups]
                selected.append(xr.concat(latitude_parts, dim="latitude", coords="minimal", compat="equals")
                                if len(latitude_parts) > 1 else latitude_parts[0])
            roi = (xr.concat(selected, dim="longitude", coords="minimal", compat="equals")
                   if len(selected) > 1 else selected[0])
            roi = roi.sortby("longitude").sortby("latitude", ascending=False)
            roi_bytes = int(np.prod(tuple(roi.sizes.values()), dtype=np.int64)) * roi.dtype.itemsize
            if materialized_bytes + roi_bytes > _MATERIALIZE_LIMIT_BYTES:
                raise ValueError("Forecast regional array exceeds the bounded materialization budget")
            roi.load()
            materialized_bytes += roi_bytes
            if reference_attrs is None:
                reference_attrs = dict(roi.attrs)

            if selection is not None:
                raw_values = roi.transpose(
                    "forecast_initial_time", "forecast_hour", "latitude", "longitude").values
                flat_selection = selection.reshape(-1)
                selected_valid = valid.reshape(-1)[flat_selection]
                selected_initial = np.broadcast_to(initial[:, None], valid.shape).reshape(-1)[flat_selection]
                selected_period = np.broadcast_to(step_values[None, :], valid.shape).reshape(-1)[flat_selection]
                selected_values = raw_values.reshape((-1, roi.sizes["latitude"], roi.sizes["longitude"]))[
                    flat_selection]
                times.append(selected_valid)
                references.append(selected_initial)
                periods.append(selected_period)
                value_parts.append(selected_values)
            else:
                times.append(valid)
                references.append(initial)
                periods.append(step_values)
                value_parts.append(roi.transpose("time", "latitude", "longitude").values)
        finally:
            source.close()

    if not value_parts:
        raise ValueError("No forecast valid times in the requested interval")
    actual = np.concatenate(times).astype("datetime64[ns]")
    reference_times = np.concatenate(references).astype("datetime64[ns]")
    forecast_periods = np.concatenate(periods).astype("int32")
    values = np.concatenate(value_parts, axis=0)
    order = np.argsort(actual)
    actual, reference_times, forecast_periods, values = (
        actual[order], reference_times[order], forecast_periods[order], values[order])
    if len(np.unique(actual)) != len(actual):
        raise ValueError("Duplicate forecast valid times require an explicit source selection rule")
    if not np.array_equal(actual, expected):
        missing = np.setdiff1d(expected, actual)
        unexpected = np.setdiff1d(actual, expected)
        raise ValueError(f"Forecast hourly coverage mismatch: missing={missing[:5]}, unexpected={unexpected[:5]}")

    latitude_values = grid["latitude"][(grid["latitude"] >= bbox[1]) & (grid["latitude"] <= bbox[3])]
    longitude_values = grid["longitude"][(grid["longitude"] >= bbox[0]) & (grid["longitude"] <= bbox[2])]
    # The ROI has already been sorted into the same coordinate order as the output.
    cube = xr.Dataset(
        data_vars={
            variable: (("time", "latitude", "longitude"), values, reference_attrs),
            "time_bounds": (("time", "bounds"),
                            np.column_stack((actual - np.timedelta64(1, "h"), actual))),
        },
        coords={
            "time": actual,
            "forecast_reference_time": ("time", reference_times),
            "forecast_period": ("time", forecast_periods),
            "latitude": latitude_values,
            "longitude": longitude_values,
            "global_row": ("latitude", np.rint((90 - latitude_values) * 4).astype("int32")),
            "global_col": ("longitude", np.rint((longitude_values % 360) * 4).astype("int32")),
            "bounds": np.array([0, 1], dtype="int8"),
        },
    )
    _check_requested_grid(cube, provenance)
    cube.time.attrs.update(standard_name="time", axis="T", bounds="time_bounds")
    cube.forecast_reference_time.attrs.update(standard_name="forecast_reference_time")
    cube.forecast_period.attrs.update(standard_name="forecast_period", units="h")
    cube.time_bounds.attrs["long_name"] = "one-hour accumulation interval"
    cube[variable].attrs.update(cell_methods="time: sum", temporal_semantics="hourly_accumulation")
    cube.global_row.attrs["definition"] = "zero-based; latitude=90-row*0.25; 721 rows"
    cube.global_col.attrs["definition"] = "zero-based; longitude=(col*0.25)%360; 1440 columns"
    for name in cube.variables:
        cube[name].encoding = {}
    cube.latitude.attrs.update(standard_name="latitude", units="degrees_north", axis="Y")
    cube.longitude.attrs.update(standard_name="longitude", units="degrees_east", axis="X")
    operations = [
        "CF mask_and_scale decoding", "forecast valid time = initialization time + forecast period",
        "retain one-hour accumulation window from previous post-processing step",
        "longitude normalization to [-180,180)", "native grid-point bbox selection",
        "half-open UTC valid-time selection", "lossless Zarr compression; no interpolation",
    ]
    cube.attrs.update(
        Conventions="CF-1.10", title="ERA5-GRiTS hourly accumulated forecast",
        temporal_semantics="forecast_accumulation_since_previous_post_processing",
        spatial_alignment_mode="native_grid_subset", resolution_degrees=0.25, resampling="none",
        source_variable=source_variable,
        global_grid="NCAR ERA5 0.25 degree; 721x1440; cell_id=global_row*1440+global_col",
        processing_operations=json.dumps(operations),
        provenance=json.dumps(provenance or {}, ensure_ascii=False),
    )
    chunks = {
        "time": len(expected) if storage_layout == "monthly" else min(24, len(expected)),
        "latitude": cube.sizes["latitude"], "longitude": cube.sizes["longitude"], "bounds": 2,
    }
    cube = cube.chunk(chunks)
    summary = {
        "path": str(destination), "variable": variable, "source_variable": source_variable,
        "dimensions": dict(cube.sizes), "start": str(actual[0]), "end": str(actual[-1]),
        "requested_start": str(start64), "requested_end_exclusive": str(end64),
        "bbox": list(bbox),
        "longitude_range": [float(cube.longitude.min()), float(cube.longitude.max())],
        "latitude_range": [float(cube.latitude.min()), float(cube.latitude.max())],
        "forecast_window": "valid_time minus one hour through valid_time",
        "source_files": [str(Path(path).resolve()) for path in files],
        "processing_operations": operations, "provenance": provenance or {},
        "storage_layout": storage_layout, "chunks": chunks,
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=destination.name + ".partial-", dir=destination.parent))
    check()
    datetime_encoding = {"dtype": "int64", "units": "seconds since 1970-01-01",
                         "calendar": "proleptic_gregorian"}
    with Callback(pretask=lambda *args: check()):
        cube.to_zarr(
            staging, mode="w", zarr_format=3, consolidated=False, safe_chunks=True,
            encoding={
                variable: {"compressors": [BloscCodec(cname="zstd", clevel=5, shuffle=BloscShuffle.shuffle)]},
                "time": datetime_encoding, "forecast_reference_time": datetime_encoding,
                "time_bounds": datetime_encoding, "forecast_period": {"dtype": "int32"},
            },
        )
    check()
    with xr.open_zarr(staging, consolidated=False, chunks=None) as stored:
        for name in cube.coords:
            check()
            np.testing.assert_array_equal(stored[name].values, cube[name].values, strict=True)
        np.testing.assert_array_equal(stored.time_bounds.values, cube.time_bounds.values, strict=True)
        np.testing.assert_array_equal(stored[variable].values, cube[variable].values, strict=True)
    summary["persisted_values_verified"] = True
    check()
    (staging / ".complete.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
                                            encoding="utf-8")
    staging.rename(destination)
    return summary


def _check_requested_grid(cube, provenance):
    if not provenance:
        return
    identity = provenance.get("unit_identity") or provenance.get("subset_identity")
    if identity is None:
        return
    grid = identity["grid"]
    first, last = grid["rows"]
    # Global column IDs wrap at Greenwich, while the identity stores them sorted.
    if (not np.array_equal(cube.global_row.values, np.arange(first, last + 1))
            or not np.array_equal(np.sort(cube.global_col.values), grid["columns"])):
        raise ValueError(
            f"Grid coverage mismatch: expected {last - first + 1} x {len(grid['columns'])} "
            f"grid points, got {cube.sizes['latitude']} x {cube.sizes['longitude']}"
        )


def _hour(value: datetime) -> np.datetime64:
    utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if utc.minute or utc.second or utc.microsecond:
        raise ValueError("Time boundaries must be whole UTC hours")
    return np.datetime64(utc.replace(tzinfo=None), "ns")


def _analysis_array(source: xr.Dataset, variable: str, levels: tuple[int, ...]) -> xr.DataArray:
    data = source[variable]
    aliases = {"lat": "latitude", "lon": "longitude", "valid_time": "time", "pressure_level": "level"}
    data = data.rename({name: target for name, target in aliases.items() if name in data.dims})
    required = {"time", "latitude", "longitude"}
    if not required.issubset(data.dims) or set(data.dims) - required - {"level"}:
        raise ValueError(f"Unsupported analysis dimensions: {data.dims}")
    longitude = ((data.longitude.astype("float64") + 180) % 360) - 180
    data = data.assign_coords(longitude=longitude)
    for name in ("latitude", "longitude"):
        values = data[name].values
        ordered = np.sort(values)
        if (values.ndim != 1 or not np.isfinite(values).all()
            or not np.allclose(ordered / 0.25, np.rint(ordered / 0.25), rtol=0, atol=1e-8)
            or (len(values) > 1 and not np.allclose(np.diff(ordered), 0.25, rtol=0, atol=1e-8))):
            raise ValueError(f"Expected a regular native 0.25-degree {name} grid")
    if "level" in data.dims:
        units = str(data.level.attrs.get("units", "")).strip().lower()
        factors = {"pa": 0.01, "pascal": 0.01, "pascals": 0.01, "hpa": 1,
                   "hectopascal": 1, "hectopascals": 1, "mb": 1, "mbar": 1,
                   "millibar": 1, "millibars": 1}
        if units not in factors:
            raise ValueError(f"Unsupported or missing pressure units: {units!r}")
        pressure = data.level.values.astype("float64") * factors[units]
        if len(np.unique(pressure)) != len(pressure) or not np.isfinite(pressure).all():
            raise ValueError("Pressure coordinate must have finite unique values")
        data = data.assign_coords(level=pressure).sortby("level", ascending=False)
        if levels:
            missing = set(levels) - set(pressure)
            if missing:
                raise ValueError(f"Requested pressure levels not in source: {sorted(missing)}")
            data = data.sel(level=sorted(set(levels), reverse=True))
        data.level.attrs.update(units="hPa", standard_name="air_pressure", positive="down", axis="Z")
    elif levels:
        raise ValueError("Pressure levels requested for a source without a level dimension")
    order = ["time"] + (["level"] if "level" in data.dims else []) + ["latitude", "longitude"]
    return data.transpose(*order)
