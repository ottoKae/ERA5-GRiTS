"""Check NCSS and whole-file time boundaries at the RDH adapter."""

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
from researchdatahub.core.models import SourceAsset
from researchdatahub.sources.ncar import NCARAdapter, RdaFileListFile

from era5grits.source import PaginatedCatalog, discover
from test_config_pipeline import hourly_asset, make_config


@pytest.mark.parametrize("end,upstream_end,expected_end", [
    ("2020-01-01T06:00:00Z", "2020-01-01T05:59:59Z", "2020-01-01T05:00:00Z"),
    ("2020-01-01T23:00:01Z", "2020-01-01T23:00:00Z", "2020-01-01T23:00:00Z"),
])
def test_ncss_end_uses_exact_last_hour_and_preserves_upstream_url(
    tmp_path, monkeypatch, end, upstream_end, expected_end
):
    query = {"var": "VAR_2T", "time_start": "2020-01-01T00:00:00Z", "time_end": upstream_end}
    upstream_url = "https://tds.gdex.ucar.edu/thredds/ncss/grid/files/d633000/sample.nc?" + urlencode(query)
    upstream = hourly_asset(upstream_url, end=end)
    monkeypatch.setattr(NCARAdapter, "discover_assets", lambda self, request: (upstream,))

    result, = discover(make_config(tmp_path))
    actual = parse_qs(urlsplit(result.origin_uri).query)
    assert actual == {
        "var": ["VAR_2T"],
        "time_start": ["2020-01-01T00:00:00Z"],
        "time_end": [expected_end],
    }
    assert result.metadata.origin_uri == result.origin_uri
    assert result.metadata.extensions["era5grits.upstream_url"] == upstream_url
    assert result.metadata.extensions["era5grits.ncss_time_end"] == expected_end
    assert result.time_slice == upstream.time_slice
    assert result.asset_id != upstream.asset_id
    SourceAsset.model_validate(result.model_dump())
    assert upstream.origin_uri == upstream.metadata.origin_uri == upstream_url
    assert "era5grits.upstream_url" not in upstream.metadata.extensions


def test_discovery_rejects_missing_requested_variable(tmp_path, monkeypatch):
    upstream = hourly_asset("https://tds.gdex.ucar.edu/thredds/ncss/grid/files/d633000/sample.nc")
    monkeypatch.setattr(NCARAdapter, "discover_assets", lambda self, request: (upstream,))
    with pytest.raises(ValueError, match="missing variables.*d2m"):
        discover(make_config(tmp_path, variables=["t2m", "d2m"]))


def install_lsp_catalog(monkeypatch, sizes=None):
    sizes = sizes or {}
    files = {}
    for start, end in [
        ("20161216", "20170101"), ("20170101", "20170116"), ("20170116", "20170201"),
        ("20200216", "20200301"), ("20200301", "20200316"),
    ]:
        name = f"e5.oper.fc.sfc.accumu.128_142_lsp.ll025sc.{start}06_{end}06.nc"
        path = f"/d633000/e5.oper.fc.sfc.accumu/{start[:6]}/{name}"
        files[start] = RdaFileListFile(
            file_name=name, url=f"https://data.gdex.ucar.edu{path}", data_path=path,
            size_bytes=sizes.get(start, 1000), data_format="NetCDF", date_archived=None,
            gindex=35, raw={},
        )

    def list_files(self, dsid, gindex, year, *, timeout_seconds):
        assert (dsid, gindex) == ("d633000", 35)
        return [entry for key, entry in files.items() if key.startswith(str(year))]

    monkeypatch.setattr(PaginatedCatalog, "list_file_list", list_files)
    monkeypatch.setattr(PaginatedCatalog, "dataset_license", lambda self, dsid: "CC-BY-4.0")
    return files


@pytest.mark.parametrize("day,first,stop,expected", [
    ("2017-01-01", 0, 1, [("20161216", 0, 1)]),
    ("2017-01-01", 6, 7, [("20161216", 6, 7)]),
    ("2017-01-01", 6, 8, [("20161216", 6, 7), ("20170101", 7, 8)]),
    ("2017-01-01", 7, 8, [("20170101", 7, 8)]),
    ("2017-01-01", 0, 24, [("20161216", 0, 7), ("20170101", 7, 24)]),
    ("2017-01-01", -1, 8, [("20161216", -1, 7), ("20170101", 7, 8)]),
    ("2017-01-16", 6, 8, [("20170101", 6, 7), ("20170116", 7, 8)]),
    ("2020-03-01", -24, 8, [("20200216", -24, 7), ("20200301", 7, 8)]),
])
def test_lsp_valid_hours_at_file_boundaries(tmp_path, monkeypatch, day, first, stop, expected):
    files = install_lsp_catalog(monkeypatch)
    midnight = datetime.fromisoformat(day).replace(tzinfo=UTC)
    config = make_config(
        tmp_path, product="forecast_accumulated", variables=["lsp"], download_route="s3",
        start=midnight + timedelta(hours=first), end=midnight + timedelta(hours=stop),
    )
    assets = discover(config)
    assert [(a.file_name, a.time_slice.start, a.time_slice.end) for a in assets] == [
        (files[key].file_name, midnight + timedelta(hours=lo), midnight + timedelta(hours=hi))
        for key, lo, hi in expected
    ]
