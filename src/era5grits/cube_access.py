"""Read published product stores through the local product catalogue."""

from datetime import UTC, datetime
import json
from pathlib import Path
from typing import Mapping, Sequence

import numpy as np
import pyarrow.parquet as pq
import xarray as xr

from .config import VARIABLES


def open_cube(
    root: Path | str,
    variables: Sequence[str],
    start: datetime | str | None = None,
    end: datetime | str | None = None,
    *,
    allow_partial: bool = False,
    unit_ids: Mapping[str, Sequence[str] | str] | None = None,
    chunks: str | dict | None = "auto",
) -> xr.Dataset:
    """Open selected, published products as a lazy dataset.

    ``unit_ids`` selects exact unit IDs where catalog entries overlap. Older
    catalog entries without unit IDs can be selected by their exact product path.
    Static products such as ``lsm`` do not need a time interval.
    """
    root = Path(root)
    variables = tuple(variables)
    if not variables or len(set(variables)) != len(variables):
        raise ValueError("variables must be a non-empty sequence without duplicates")
    for variable in variables:
        if variable not in VARIABLES:
            raise ValueError(f"unsupported variable: {variable}")

    dynamic = [name for name in variables if VARIABLES[name][3] != "invariant"]
    if dynamic:
        if start is None or end is None:
            raise ValueError("start and end are required when opening time-dependent variables")
        start_utc = _utc_datetime(start, "start")
        end_utc = _utc_datetime(end, "end")
        if start_utc >= end_utc:
            raise ValueError("start must precede end")
        start64 = np.datetime64(start_utc.replace(tzinfo=None), "ns")
        end64 = np.datetime64(end_utc.replace(tzinfo=None), "ns")
        expected = np.arange(start64, end64, np.timedelta64(1, "h"))
    else:
        start_utc = end_utc = None
        start64 = end64 = expected = None

    catalogue_path = root / "catalog.parquet"
    if not catalogue_path.is_file():
        raise FileNotFoundError(f"Product catalogue not found: {catalogue_path}")
    records = pq.read_table(catalogue_path).to_pylist()
    opened = []
    selected_records = []
    variable_datasets = []
    variable_times = {}
    try:
        for variable in variables:
            product = VARIABLES[variable][3]
            candidates = [record for record in records
                          if record.get("variable") == variable and record.get("product") == product]
            matches = candidates
            requested_ids = _selected_ids(unit_ids, variable)
            if requested_ids is not None:
                matches = [record for record in matches
                           if (record.get("unit_id") or record.get("path")) in requested_ids]

            if product == "invariant":
                if len(matches) != 1:
                    raise ValueError(_selection_error(variable, candidates, requested_ids))
                record = matches[0]
                dataset = _open_product(root, record, variable, chunks)
                opened.append(dataset)
                variable_datasets.append(dataset[[variable]])
                selected_records.append(record)
                continue

            matches = [record for record in matches
                       if record.get("start") and record.get("end_exclusive")
                       and _catalog_time(record["start"]) < end_utc
                       and _catalog_time(record["end_exclusive"]) > start_utc]
            if not matches:
                raise ValueError(_selection_error(variable, candidates, requested_ids))

            parts = []
            part_records = []
            part_times = []
            for record in matches:
                dataset = _open_product(root, record, variable, chunks)
                opened.append(dataset)
                if "time" not in dataset.coords or variable not in dataset.data_vars:
                    raise ValueError(f"Product lacks time or variable {variable!r}: {record['path']}")
                selected = [variable]
                bounds = dataset.time.attrs.get("bounds")
                if bounds is not None and bounds in dataset.data_vars:
                    selected.append(bounds)
                part = dataset[selected].sel(time=slice(start64, end64 - np.timedelta64(1, "ns")))
                if not part.sizes.get("time", 0):
                    continue
                times = np.asarray(part.time.values).astype("datetime64[ns]")
                parts.append(part)
                part_records.append(record)
                part_times.extend(times)

            if not parts:
                raise ValueError(f"No {variable!r} time values fall inside the requested interval")
            times = np.asarray(part_times, dtype="datetime64[ns]")
            order = np.argsort(times)
            sorted_times = times[order]
            if len(np.unique(sorted_times)) != len(sorted_times):
                raise ValueError(_selection_error(variable, part_records, requested_ids,
                                                  reason="overlapping products contain duplicate times"))
            variable_times[variable] = sorted_times
            if not allow_partial and not np.array_equal(sorted_times, expected):
                missing = np.setdiff1d(expected, sorted_times)
                raise ValueError(
                    f"Incomplete {variable!r} coverage: missing {len(missing)} of {len(expected)} hours; "
                    f"first missing={missing[:3].tolist()}. Pass allow_partial=True to inspect partial data."
                )
            units = {str(part[variable].attrs.get("units", "")).strip() for part in parts}
            if len(units) > 1:
                raise ValueError(f"Conflicting units for {variable!r}: {sorted(units)}")
            combined = xr.concat(
                parts, dim="time", data_vars="minimal", coords="minimal", compat="equals",
                join="exact", combine_attrs="drop_conflicts",
            ).sortby("time")
            if allow_partial:
                combined = combined.reindex(time=expected)
            variable_datasets.append(combined)
            selected_records.extend(part_records)

        cube = xr.merge(variable_datasets, join="exact",
                        compat="no_conflicts", combine_attrs="drop_conflicts")
        coverage = {}
        if dynamic:
            for variable in dynamic:
                missing = np.setdiff1d(expected, variable_times[variable])
                coverage[variable] = {
                        "present_hours": int(len(variable_times[variable])),
                    "expected_hours": int(len(expected)),
                    "missing_hours": int(len(missing)),
                    "missing_intervals": _missing_intervals(missing),
                }
        cube.attrs["requested_variables"] = json.dumps(variables)
        if dynamic:
            cube.attrs["requested_start_utc"] = start_utc.isoformat()
            cube.attrs["requested_end_exclusive_utc"] = end_utc.isoformat()
            cube.attrs["coverage"] = json.dumps(coverage, ensure_ascii=False)
        cube.attrs["source_products"] = json.dumps(
            [{key: record.get(key) for key in ("unit_id", "variable", "start", "end_exclusive", "path", "source")}
             for record in selected_records], ensure_ascii=False,
        )
        cube.set_close(lambda: [dataset.close() for dataset in opened])
        return cube
    except BaseException:
        for dataset in opened:
            dataset.close()
        raise


def _utc_datetime(value: datetime | str, name: str) -> datetime:
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise TypeError(f"{name} must be an ISO datetime string or datetime")
    if parsed.tzinfo is None:
        if isinstance(value, str) and len(value) == 10:
            parsed = parsed.replace(tzinfo=UTC)
        else:
            raise ValueError(f"{name} must include a UTC offset")
    parsed = parsed.astimezone(UTC)
    if parsed.minute or parsed.second or parsed.microsecond:
        raise ValueError(f"{name} must be a whole UTC hour")
    return parsed


def _catalog_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _selected_ids(unit_ids, variable):
    if unit_ids is None or variable not in unit_ids:
        return None
    value = unit_ids[variable]
    return {value} if isinstance(value, str) else set(value)


def _selection_error(variable, matches, requested_ids, reason="no published product matches"):
    candidates = [record.get("unit_id") or record.get("path") for record in matches]
    hint = f"; selected identities={sorted(requested_ids)}" if requested_ids is not None else ""
    return f"{reason} for {variable!r}; candidates={candidates}{hint}"


def _open_product(root, record, variable, chunks):
    path = Path(record["path"])
    if not path.is_absolute():
        path = root / path
    if not path.is_dir():
        raise FileNotFoundError(f"Published product store not found: {path}")
    dataset = xr.open_zarr(path, consolidated=False, chunks=chunks)
    if variable not in dataset.data_vars:
        dataset.close()
        raise ValueError(f"Product {path} has no data variable {variable!r}")
    return dataset


def _missing_intervals(times):
    if not len(times):
        return []
    runs = []
    begin = previous = times[0]
    for value in times[1:]:
        if value != previous + np.timedelta64(1, "h"):
            runs.append([str(begin), str(previous + np.timedelta64(1, "h"))])
            begin = value
        previous = value
    runs.append([str(begin), str(previous + np.timedelta64(1, "h"))])
    return runs
