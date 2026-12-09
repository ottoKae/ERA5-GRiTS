"""Product reuse, publication integrity and cache lifetime using real datasets."""
from datetime import timedelta
import json

import numpy as np
import pyarrow.parquet as pq
import pytest
import xarray as xr

from era5grits import pipeline
from era5grits.storage import unit_identity, reserve_cache
from test_config_pipeline import make_config, hourly_asset
from test_rdh_transport import netcdf_server  # noqa: F401
from test_streaming_pipeline import monthly_server, unit_asset  # noqa: F401


def test_identity_tracks_science_not_batch(tmp_path):
    config = make_config(tmp_path)
    asset = hourly_asset('https://example.org/a.nc?time_start=one')
    original = unit_identity(config, 't2m', config.start, config.end, [asset])
    changed = config.model_copy(update={'variables': ('t2m', 'd2m'), 'workers': 2,
        'region': 'renamed', 'start': config.start - timedelta(days=31), 'segment_hours': 24})
    segmented = asset.model_copy(update={'origin_uri': 'https://example.org/a.nc?time_start=two'})
    assert unit_identity(changed, 't2m', config.start, config.end, [asset, segmented]) == original
    for changes in ({'storage_layout': 'daily'}, {'bbox': (100, 30, 100.5, 30.25)}):
        assert unit_identity(config.model_copy(update=changes), 't2m', config.start, config.end, [asset]) != original
    revised = asset.model_copy(update={'metadata': asset.metadata.model_copy(update={
        'extensions': {**asset.metadata.extensions, 'era5grits.catalog_entry_sha256': 'new-revision'}})})
    assert unit_identity(config, 't2m', config.start, config.end, [revised]) != original
    assert unit_identity(config, 't2m', config.start, config.end - timedelta(hours=1), [asset]) != original
    # The normalized longitude axis contains -180, never +180.
    east = config.model_copy(update={'bbox': (170, 30, 180, 30.25)})
    same_points = config.model_copy(update={'bbox': (170, 30, 179.99, 30.25)})
    assert unit_identity(east, 't2m', config.start, config.end, [asset]) == unit_identity(same_points, 't2m', config.start, config.end, [asset])


def test_cross_batch_reuse_without_raw_and_detect_missing_chunk(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start='2020-01-31T23:00:00Z', end='2020-02-01T00:00:00Z')
    monkeypatch.setattr(pipeline, 'discover', lambda c: [unit_asset(base, 'jan', v, c.start, c.end) for v in c.variables])
    initial = pipeline.process(config)['products'][0]
    receipt_path = next((root / 'raw').glob('*/*.receipt.json'))
    raw = root / json.loads(receipt_path.read_text())['path']
    raw.unlink()
    changed = config.model_copy(update={'variables': ('t2m', 'd2m'), 'workers': 2})
    repeated = pipeline.process(changed)
    assert repeated['products'][0] == initial
    assert requests.count('/jan/t2m.nc') == 1
    assert requests.count('/jan/d2m.nc') == 1
    assert not raw.exists()
    with xr.open_zarr(root / initial['path'], consolidated=False) as cube:
        np.testing.assert_array_equal(cube.global_row.values, [239, 240])
        np.testing.assert_array_equal(cube.global_col.values, [400, 401])
    chunk = next(p for p in (root / initial['path'] / 't2m' / 'c').rglob('*') if p.is_file())
    chunk.unlink()
    count = len(requests)
    with pytest.raises(ValueError, match='checksum mismatch'):
        pipeline.process(config)
    assert len(requests) == count


def test_cache_reclaims_only_verified_owned_raw(netcdf_server, tmp_path):
    base, _, _, requests = netcdf_server
    config = make_config(tmp_path / 'archive', max_response_mb=1, raw_cache_mb=2)
    asset = hourly_asset(base + '/complete.nc')
    pipeline.write_json(config.output_root / 'plans' / f'{config.request_id}.json', {
        'schema_version': 'era5grits-plan-1', 'assets': [asset.model_dump(mode='json')]})
    result = pipeline.process(config)
    receipt_path = next((config.output_root / 'raw').glob('*/*.receipt.json'))
    receipt = json.loads(receipt_path.read_text())
    raw = config.output_root / receipt['path']
    historical = config.output_root / 'raw' / 'historical.nc'
    historical.write_bytes(b'x' * (900 * 1024))
    next_asset = asset.model_copy(update={'asset_id': 'next', 'file_name': 'next.nc'})
    reserve_cache(config, [next_asset])
    assert not raw.exists()
    assert historical.read_bytes() == b'x' * (900 * 1024)
    assert receipt_path.exists()
    before = len(requests)
    assert pipeline.process(config) == result
    assert len(requests) == before


def test_reservation_rejects_oversized_unit_before_network(tmp_path):
    config = make_config(tmp_path, max_response_mb=64, raw_cache_mb=1)
    with pytest.raises(ValueError, match='reservation exceeds'):
        reserve_cache(config, [hourly_asset('https://example.org/a.nc')])


def test_catalogue_preserves_new_columns_with_legacy_rows(tmp_path):
    path = tmp_path / 'catalog.parquet'
    pipeline.register(path, {'path': 'legacy.zarr', 'request_id': 'old'})
    pipeline.register(path, {'path': 'new.zarr', 'request_id': 'new', 'unit_id': 'stable'})
    records = pq.read_table(path).to_pylist()
    assert records[0]['unit_id'] is None
    assert records[1]['unit_id'] == 'stable'
