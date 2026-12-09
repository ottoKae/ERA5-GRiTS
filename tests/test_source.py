"""Check ERA5's NCSS time-boundary adaptation around the upstream network boundary."""

from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
from researchdatahub.core.models import SourceAsset
from researchdatahub.sources.ncar import NCARAdapter

from era5grits.source import discover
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
