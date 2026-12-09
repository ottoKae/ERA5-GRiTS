"""Exercise GDEX annual pagination over HTTP before RDH builds NCSS assets."""

from functools import partial
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pytest
from pydantic import ValidationError
from researchdatahub.core.errors import MetadataError

from era5grits import source
from era5grits.source import PaginatedCatalog, discover
from test_config_pipeline import make_config


@pytest.fixture
def catalogue_server():
    names = [
        "e5.oper.an.pl.128_130_t.ll025sc.2020010100_2020010123.nc",
        "e5.oper.an.pl.128_130_t.ll025sc.2020010200_2020010223.nc",
        "e5.oper.an.pl.128_133_q.ll025sc.2020010100_2020010123.nc",
    ]
    rows = [[
        {"name": "File Name", "value": name,
         "url": f"https://data.gdex.ucar.edu/d633000/e5.oper.an.pl/202001/{name}",
         "data_path": f"/d633000/e5.oper.an.pl/202001/{name}"},
        {"name": "Size", "value": 1000},
    ] for name in names]
    pages = [{"status": "success", "data": {"groups": [{
        "gindex": "202026", "total_file_count": 3,
        "paginator": {"cur_page": i, "max_pages": 1}, "rows": part,
    }]}} for i, part in enumerate((rows[:2], rows[2:]))]
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            parts = urlsplit(self.path)
            if parts.path.endswith("/data_license/"):
                payload = {"status": "success", "data": {"name": "CC-BY-4.0"}}
            else:
                assert parts.path in {"/api/datasets/d633000/filelist/202026/",
                                      "/api/datasets/d633000/filelist/40/",
                                      "/api/datasets/d633000/filelist/202030/",
                                      "/api/datasets/d633000/filelist/202029/"}
                page = int(parse_qs(parts.query).get("page", ["0"])[0])
                payload = pages[page]
            body = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", pages, requests, names
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_complete_pages_reused_across_variable_requests(catalogue_server, tmp_path, monkeypatch):
    endpoint, _, requests, _ = catalogue_server
    monkeypatch.setattr(source, "PaginatedCatalog", partial(PaginatedCatalog, endpoint=endpoint))
    config = make_config(tmp_path, product="pressure", variables=["t", "q"],
                         pressure_levels=[850], segment_hours=24)
    assets = discover(config)
    assert {a.metadata.extensions["rda.variable_names"][0] for a in assets} == {"t", "q"}
    assert len(assets) == 2
    filelist_requests = [r for r in requests if "/filelist/" in r]
    assert filelist_requests == [
        "/api/datasets/d633000/filelist/202026/",
        "/api/datasets/d633000/filelist/202026/?page=1",
    ]
    cache = tmp_path / "metadata/ncar/d633000/g26-2020.json.gz"
    snapshot = json.loads(gzip.decompress(cache.read_bytes()))
    assert snapshot["declared_files"] == 3
    assert len(snapshot["pages"]) == 2
    assert snapshot["identity"]["year"] == 2020

    repeated = discover(config.model_copy(update={"variables": ("q",)}))
    assert len(repeated) == 1
    assert repeated[0].asset_id == next(a.asset_id for a in assets
                                       if a.metadata.extensions["rda.variable_names"] == ["q"])
    assert [r for r in requests if "/filelist/" in r] == filelist_requests


def test_catalogue_revision_changes_raw_identity(catalogue_server, tmp_path, monkeypatch):
    endpoint, pages, _, _ = catalogue_server
    monkeypatch.setattr(source, "PaginatedCatalog", partial(PaginatedCatalog, endpoint=endpoint))
    config = make_config(tmp_path / 'before', product='pressure', variables=['t'],
                         pressure_levels=[850], segment_hours=24)
    first, = discover(config)
    pages[0]['data']['groups'][0]['rows'][0][1]['value'] = 2000
    revised, = discover(config.model_copy(update={'output_root': tmp_path / 'after'}))
    assert revised.origin_uri == first.origin_uri
    assert revised.asset_id != first.asset_id
    assert revised.metadata.extensions['era5grits.catalog_entry_sha256'] != first.metadata.extensions['era5grits.catalog_entry_sha256']


def test_vertical_integral_uses_group30_and_source_array(catalogue_server, tmp_path, monkeypatch):
    endpoint, pages, requests, _ = catalogue_server
    name = 'e5.oper.an.vinteg.162_071_viwve.ll025sc.2020010100_2020013123.nc'
    group = pages[0]['data']['groups'][0]
    group.update(gindex='202030', total_file_count=1, rows=[[
        {'name': 'File Name', 'value': name,
         'url': f'https://data.gdex.ucar.edu/d633000/e5.oper.an.vinteg/202001/{name}',
         'data_path': f'/d633000/e5.oper.an.vinteg/202001/{name}'},
        {'name': 'Size', 'value': 123456}]])
    monkeypatch.setattr(source, 'PaginatedCatalog', partial(PaginatedCatalog, endpoint=endpoint))
    config = make_config(tmp_path, product='vertical_integral', variables=['viwve'], segment_hours=24)
    asset, = discover(config)
    assert '/api/datasets/d633000/filelist/202030/' in requests
    assert parse_qs(urlsplit(asset.origin_uri).query)['var'] == ['VIWVE']
    assert asset.metadata.extensions['rda.file_name'] == name
    assert (tmp_path / 'metadata/ncar/d633000/g30-2020.json.gz').exists()


def test_invariant_discovers_reference_time_without_annual_lists(catalogue_server, tmp_path, monkeypatch):
    endpoint, pages, requests, _ = catalogue_server
    name = 'e5.oper.invariant.128_172_lsm.ll025sc.1979010100_1979010100.nc'
    group = pages[0]['data']['groups'][0]
    group.update(gindex='40', total_file_count=1, rows=[[
        {'name': 'File Name', 'value': name,
         'url': f'https://data.gdex.ucar.edu/d633000/e5.oper.invariant/197901/{name}',
         'data_path': f'/d633000/e5.oper.invariant/197901/{name}'},
        {'name': 'Size', 'value': 123456}]])
    monkeypatch.setattr(source, 'PaginatedCatalog', partial(PaginatedCatalog, endpoint=endpoint))
    config = make_config(tmp_path, product='invariant', variables=['lsm'], start='2017-01-01', end='2026-01-01')
    asset, = discover(config)
    assert asset.time_slice.start.isoformat() == '1979-01-01T00:00:00+00:00'
    query = parse_qs(urlsplit(asset.origin_uri).query)
    assert query['var'] == ['LSM'] and query['time'] == ['all']
    assert 'time_start' not in query
    assert requests == ['/api/datasets/d633000/filelist/40/', '/api/datasets/d633000/data_license/']
    snapshot = json.loads(gzip.decompress((tmp_path / 'metadata/ncar/d633000/g40-static.json.gz').read_bytes()))
    assert snapshot['identity']['year'] is None
    repeated, = discover(make_config(tmp_path, product='invariant', variables=['lsm'], start='2024-01-01', end='2025-01-01'))
    assert repeated.asset_id == asset.asset_id
    assert len(requests) == 2


@pytest.mark.parametrize("problem,match", [
    ("empty", "empty page"),
    ("wrong_page", "requested page"),
    ("duplicate", "unique file count"),
    ("changed_total", "total changed"),
])
def test_incomplete_catalogue_never_cached(catalogue_server, tmp_path, problem, match):
    endpoint, pages, _, _ = catalogue_server
    first = pages[0]["data"]["groups"][0]
    second = pages[1]["data"]["groups"][0]
    if problem == "empty":
        second["rows"] = []
    elif problem == "wrong_page":
        second["paginator"]["cur_page"] = 0
    elif problem == "duplicate":
        second["rows"] = first["rows"][:1]
    else:
        second["total_file_count"] = 4
    catalog = PaginatedCatalog(cache_root=tmp_path, endpoint=endpoint)
    try:
        with pytest.raises(MetadataError, match=match):
            catalog.list_file_list("d633000", 26, 2020)
    finally:
        catalog.close()
    assert not (tmp_path / "d633000/g26-2020.json.gz").exists()


def test_declared_empty_catalogue_is_complete(catalogue_server, tmp_path):
    endpoint, pages, requests, _ = catalogue_server
    first = pages[0]["data"]["groups"][0]
    first["total_file_count"] = 0
    first["rows"] = []
    catalog = PaginatedCatalog(cache_root=tmp_path, endpoint=endpoint)
    try:
        assert catalog.list_file_list("d633000", 26, 2020) == ()
        assert catalog.list_file_list("d633000", 26, 2020) == ()
    finally:
        catalog.close()
    assert len(requests) == 1


def test_time_window_limits_follow_source_product(tmp_path):
    assert make_config(tmp_path, segment_hours=744).segment_hours == 744
    with pytest.raises(ValidationError, match="daily source files"):
        make_config(tmp_path, product="pressure", variables=["t"],
                    pressure_levels=[850], segment_hours=25)
    with pytest.raises(ValidationError):
        make_config(tmp_path, segment_hours=745)


def test_surface_five_day_window_uses_one_month_file(catalogue_server, tmp_path, monkeypatch):
    endpoint, pages, _, _ = catalogue_server
    group = pages[0]["data"]["groups"][0]
    name = "e5.oper.an.sfc.128_167_2t.ll025sc.2020010100_2020013123.nc"
    group["gindex"] = "202029"
    group["total_file_count"] = 1
    group["rows"] = [[
        {"name": "File Name", "value": name,
         "url": f"https://data.gdex.ucar.edu/d633000/e5.oper.an.sfc/202001/{name}",
         "data_path": f"/d633000/e5.oper.an.sfc/202001/{name}"},
        {"name": "Size", "value": 1000},
    ]]
    monkeypatch.setattr(source, "PaginatedCatalog", partial(PaginatedCatalog, endpoint=endpoint))
    asset, = discover(make_config(tmp_path, end="2020-01-06", segment_hours=120))
    query = parse_qs(urlsplit(asset.origin_uri).query)
    assert query["time_start"] == ["2020-01-01T00:00:00Z"]
    assert query["time_end"] == ["2020-01-05T23:00:00Z"]
    assert (asset.time_slice.end - asset.time_slice.start).total_seconds() == 120 * 3600
