"""Configuration and pipeline checks using actual NetCDF, HTTP, Zarr and Parquet."""

from datetime import UTC, datetime
from hashlib import sha256
import json

import numpy as np
import pyarrow.parquet as pq
import pytest
import xarray as xr
from pydantic import ValidationError
from researchdatahub.core.models import TemporalExtent

from era5grits.config import Config, load_config
from era5grits.pipeline import fetch_asset, month_windows, process, validate_coverage, write_json
from test_rdh_transport import make_asset, netcdf_server  # noqa: F401


def make_config(root, **changes):
    return Config.model_validate({
        "output_root": root,
        "variables": ["t2m"],
        "start": "2020-01-01",
        "end": "2020-01-02",
        "bbox": [100, 30, 100.25, 30.25],
        **changes,
    })


def hourly_asset(url, start="2020-01-01T00:00:00Z", end="2020-01-02T00:00:00Z"):
    asset = make_asset(url, 0, dynamic=True)
    metadata = asset.metadata.model_copy(update={"extensions": {
        **asset.metadata.extensions,
        "rda.file_name": "e5.oper.an.sfc.128_167_2t.ll025sc.2020010100_2020013123.nc",
        "rda.variable_names": ["t2m"],
    }})
    return asset.model_copy(update={
        "metadata": metadata,
        "time_slice": TemporalExtent(start=start, end=end),
    })


def test_yaml_dates_relative_output_and_request_identity(tmp_path):
    path = tmp_path / "settings.yaml"
    path.write_text(
        "output_root: products\nvariables: [t2m]\nstart: 2020-01-01\n"
        "end: 2020-01-02\nbbox: [100, 30, 100.25, 30.25]\n",
        encoding="utf-8",
    )
    config = load_config(path)
    assert config.output_root == tmp_path / "products"
    assert config.start == datetime(2020, 1, 1, tzinfo=UTC)
    assert config.request_id == make_config(tmp_path / "elsewhere", workers=1).request_id
    assert config.request_id != make_config(tmp_path, end="2020-01-03").request_id


def test_stream_bulk_workers_are_limited_to_s3_and_do_not_change_product_identity(tmp_path):
    base = make_config(tmp_path, download_route="s3")
    with pytest.raises(ValidationError, match="stream_bulk"):
        make_config(tmp_path, download_route="s3", workers=2)
    parallel = make_config(tmp_path, download_route="s3", workers=4, stream_bulk=True)
    single = make_config(tmp_path, download_route="s3", workers=1, stream_bulk=True)
    assert parallel.request_id == single.request_id == base.request_id
    with pytest.raises(ValidationError, match="only through S3"):
        make_config(tmp_path, download_route="gdex", workers=2, stream_bulk=True)
    with pytest.raises(ValidationError, match="at most two workers"):
        make_config(tmp_path, workers=4)


@pytest.mark.parametrize("changes", [
    {"start": "2020-01-01T00:00:00"},
    {"start": "2020-01-01T00:30:00Z"},
    {"end": "2020-01-01"},
    {"bbox": [170, 30, -170, 31]},
    {"variables": ["t2m", "t2m"]},
    {"variables": ["tp"]},
    {"pressure_levels": [850]},
    {"product": "pressure", "variables": ["t"], "pressure_levels": []},
    {"product": "pressure", "variables": ["t"], "pressure_levels": [500, 850]},
    {"product": "pressure", "variables": ["t"], "pressure_levels": [999]},
])
def test_configuration_rejects_inconsistent_science_requests(tmp_path, changes):
    with pytest.raises(ValidationError):
        make_config(tmp_path, **changes)


def test_month_windows_respect_leap_day_and_exclusive_end():
    start = datetime(2020, 1, 31, 23, tzinfo=UTC)
    end = datetime(2020, 3, 1, tzinfo=UTC)
    windows = list(month_windows(start, end))
    assert windows == [
        (start, datetime(2020, 2, 1, tzinfo=UTC)),
        (datetime(2020, 2, 1, tzinfo=UTC), end),
    ]
    assert (windows[1][1] - windows[1][0]).total_seconds() / 3600 == 29 * 24


def test_coverage_accounts_for_rdh_final_sample_and_detects_missing_hour(tmp_path):
    config = make_config(tmp_path)
    first = hourly_asset("https://example.org/first.nc", end="2020-01-01T12:00:00Z")
    second = hourly_asset(
        "https://example.org/second.nc", "2020-01-01T12:00:00Z", "2020-01-01T23:00:01Z"
    )
    validate_coverage([first, second], config)
    missing_hour = hourly_asset(
        "https://example.org/second.nc", "2020-01-01T13:00:00Z", "2020-01-01T23:00:01Z"
    )
    with pytest.raises(ValueError, match="gap"):
        validate_coverage([first, missing_hour], config)
    with pytest.raises(ValueError, match="ends early"):
        validate_coverage([first], config)
    with pytest.raises(ValueError, match="d2m"):
        validate_coverage([first, second], make_config(tmp_path, variables=["t2m", "d2m"]))


def test_saved_plan_to_cube_resume_catalog_and_corrupt_cache(netcdf_server, tmp_path):
    base, body, values, requests = netcdf_server
    config = make_config(tmp_path / "archive", workers=1)
    asset = hourly_asset(base + "/complete.nc")
    write_json(config.output_root / "plans" / f"{config.request_id}.json", {
        "schema_version": "era5grits-plan-1",
        "request_id": config.request_id,
        "config": config.model_dump(mode="json"),
        "assets": [asset.model_dump(mode="json")],
    })

    result = process(config)
    assert result["assets"] == 1
    assert len(result["products"]) == 1
    record = result["products"][0]
    assert record["time_count"] == 24
    cube_path = config.output_root / record["path"]
    with xr.open_zarr(cube_path, consolidated=False) as cube:
        np.testing.assert_array_equal(cube.t2m.values, values[:, :2, :2][:, ::-1, :])
        np.testing.assert_array_equal(cube.latitude.values, [30.25, 30])
    assert (cube_path / ".complete.json").exists()
    raw = config.output_root / "raw" / asset.asset_id / asset.file_name
    receipt = json.loads(raw.with_suffix(".receipt.json").read_text(encoding="utf-8"))
    assert receipt["sha256"] == sha256(body).hexdigest()
    assert receipt["url"] == asset.origin_uri
    provenance = json.loads((config.output_root / record["provenance_path"]).read_text(encoding="utf-8"))
    assert provenance["provenance"]["sources"][0]["sha256"] == receipt["sha256"]

    previous_requests = list(requests)
    repeated = process(config.model_copy(update={"workers": 2}))
    assert repeated == result
    assert requests == previous_requests
    assert pq.read_table(config.output_root / "catalog.parquet").num_rows == 1

    corrupted = bytearray(raw.read_bytes())
    corrupted[-1] ^= 1
    raw.write_bytes(corrupted)
    # Published products now verify independently of the disposable raw cache.
    assert process(config) == result
    with pytest.raises(ValueError, match="Cached file does not match"):
        fetch_asset(asset, config, None)
    assert requests == previous_requests
    assert pq.read_table(config.output_root / "catalog.parquet").num_rows == 1
