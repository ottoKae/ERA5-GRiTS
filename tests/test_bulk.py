"""Real HTTP tests for large objects, Range budgets and regional checkpoints."""
from datetime import timedelta
from functools import partial
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from threading import Thread

import numpy as np
from pydantic import ValidationError
import pytest
import xarray as xr
from researchdatahub.config.models import TransferConfig
from researchdatahub.core.models import AcquisitionTask
from researchdatahub.transfer import (
    RetryPolicy,
    RetryableTransferError,
    TransferCancelledError,
    PermanentTransferError,
    part_path_for,
    sidecar_path_for,
)
from researchdatahub.transfer.events import TransferEventSink

from era5grits import pipeline, source
from era5grits.config import PRESSURE_LEVELS
from era5grits.source import PaginatedCatalog, discover
from era5grits.transfer import RunBudget, BudgetExceeded, WholeFileTransferConfig, WholeFileTransport
from test_config_pipeline import hourly_asset, make_config
from test_rdh_transport import make_asset
from test_source_pagination import catalogue_server  # noqa: F401


@pytest.fixture
def bulk_server(tmp_path):
    bodies = {'/bytes': b'abc12345' * 131072}
    for hour in range(2):
        coords = {'time': [np.datetime64(f'2020-01-01T0{hour}')],
                  'latitude': [30.5, 30.25, 30, 29.75], 'longitude': [99.75, 100, 100.25, 100.5]}
        ds = xr.Dataset({'VAR_2T': (('time', 'latitude', 'longitude'), np.arange(16, dtype='f4').reshape(1, 4, 4) + hour * 20)}, coords=coords)
        ds.VAR_2T.attrs['units'] = 'K'
        path = tmp_path / f'{hour}.nc'
        ds.to_netcdf(path)
        bodies[f'/{hour}.nc'] = path.read_bytes()
        pressure = ds.rename({'VAR_2T': 'T'}).expand_dims(level=sorted(PRESSURE_LEVELS, reverse=True))
        pressure.level.attrs['units'] = 'hPa'
        pressure.to_netcdf(tmp_path / f'p{hour}.nc')
        bodies[f'/p{hour}.nc'] = (tmp_path / f'p{hour}.nc').read_bytes()
    sizes = {k: len(v) for k, v in bodies.items()}
    sizes['/large'] = 401 * 1024**2 + 77
    state = {'range_mode': 'resume', 'etag': '"one"', 'requests': [], 'on_get': None,
             'head_failures': 0}

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            if state['head_failures']:
                state['head_failures'] -= 1
                state['requests'].append((self.command, self.path, self.headers.get('Range')))
                self.send_error(503)
                return
            self.respond(False)

        def do_GET(self):
            self.respond(True)

        def respond(self, send):
            state['requests'].append((self.command, self.path, self.headers.get('Range')))
            if send and state['on_get']:
                state['on_get'](self.path)
            requested = self.headers.get('Range')
            range_match = re.fullmatch(r'bytes=(\d+)-(\d+)', requested or '')
            if range_match and state['range_mode'] == 'resume':
                offset, end = map(int, range_match.groups())
                status = 206
            else:
                offset, end = 0, sizes[self.path] - 1
                status = 200
            self.send_response(status)
            self.send_header('Content-Length', str(end - offset + 1))
            self.send_header('Accept-Ranges', 'bytes')
            if state['etag'] is not None:
                self.send_header('ETag', state['etag'])
            if status == 206:
                self.send_header('Content-Range', f'bytes {offset}-{end}/{sizes[self.path]}')
            self.end_headers()
            if send:
                try:
                    if self.path == '/large':
                        remaining = end - offset + 1
                        block = b'x' * 1024**2
                        while remaining:
                            chunk = block[:min(remaining, len(block))]
                            self.wfile.write(chunk)
                            remaining -= len(chunk)
                    else:
                        self.wfile.write(bodies[self.path][offset:end + 1])
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                    pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}', bodies, sizes, state
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def transport(budget, **options):
    staging_root = options.pop('staging_root', None)
    read_timeout_seconds = options.pop('read_timeout_seconds', 5)
    pool_timeout_seconds = options.pop('pool_timeout_seconds', 60)
    return WholeFileTransport(config=WholeFileTransferConfig(connect_timeout_seconds=2,
        read_timeout_seconds=read_timeout_seconds, pool_timeout_seconds=pool_timeout_seconds,
        chunk_size_bytes=65536, **options),
        staging_root=staging_root, trust_env=False,
        retry=RetryPolicy(max_attempts=1), event_sink=TransferEventSink(callback=budget.on_transfer_event),
        on_progress=budget.on_progress)


def task(asset):
    return AcquisitionTask(task_id=asset.asset_id, request_id='test', plan_id='test', asset=asset)


def test_actual_file_larger_than_upstream_cap(bulk_server, tmp_path):
    base, _, sizes, state = bulk_server
    with pytest.raises(ValidationError):
        TransferConfig(max_response_bytes=sizes['/large'])
    budget = RunBudget()
    asset = make_asset(base + '/large', sizes['/large'])
    path = tmp_path / 'large.bin'
    with transport(budget, max_response_bytes=402 * 1024**2) as client:
        result = client.transfer(asset, path, task=task(asset))
    assert result.actual_size == path.stat().st_size == sizes['/large']
    assert budget.data_bytes == sizes['/large']
    with path.open('rb') as handle:
        assert handle.read(16) == b'x' * 16
        handle.seek(-77, 2)
        assert handle.read() == b'x' * 77
    state['requests'].clear()
    with transport(RunBudget(), max_response_bytes=400 * 1024**2) as client:
        with pytest.raises(PermanentTransferError):
            client.transfer(asset, tmp_path / 'refused.bin', task=task(asset))
    assert state['requests'] == [('HEAD', '/large', None)]
    assert not (tmp_path / 'refused.bin').exists()


@pytest.mark.parametrize('mode', ['resume', 'ignore', 'changed'])
def test_resumption_counts_only_new_written_bytes(bulk_server, tmp_path, mode):
    base, bodies, sizes, state = bulk_server
    asset = make_asset(base + '/bytes', sizes['/bytes'])
    path = tmp_path / 'resumed.bin'
    initial = RunBudget(max_data_bytes=65536)
    with transport(initial) as client, pytest.raises(TransferCancelledError):
        client.transfer(asset, path, task=task(asset), cancel_event=initial.cancel_event)
    part = path.with_name(path.name + '.part')
    offset = part.stat().st_size
    assert offset == initial.data_bytes == 65536
    if mode == 'ignore':
        state['range_mode'] = 'ignore'
    if mode == 'changed':
        state['etag'] = '"two"'
    resumed = RunBudget()
    with transport(resumed) as client:
        result = client.transfer(asset, path, task=task(asset), cancel_event=resumed.cancel_event)
    assert result.resumed is (mode == 'resume')
    assert resumed.data_bytes == sizes['/bytes'] - (offset if mode == 'resume' else 0)
    assert sha256(path.read_bytes()).digest() == sha256(bodies['/bytes']).digest()
    assert not part.exists()


def test_transient_head_failure_preserves_and_resumes_verified_partial(bulk_server, tmp_path):
    base, bodies, sizes, state = bulk_server
    asset = make_asset(base + '/bytes', sizes['/bytes'])
    staging_root = tmp_path / 'raw'
    destination = staging_root / asset.asset_id / asset.file_name
    initial = RunBudget(max_data_bytes=65536)
    with transport(initial, staging_root=staging_root) as client:
        with pytest.raises(TransferCancelledError):
            client.transfer(asset, destination, task=task(asset), cancel_event=initial.cancel_event)

    part = part_path_for(destination)
    sidecar = sidecar_path_for(destination)
    offset = part.stat().st_size
    part_hash = sha256(part.read_bytes()).digest()
    sidecar_before = sidecar.read_bytes()
    assert offset == initial.data_bytes == 65536

    state['head_failures'] = 1
    failed_attempt = RunBudget()
    with transport(failed_attempt, staging_root=staging_root) as client:
        with pytest.raises(RetryableTransferError) as error:
            client.transfer(asset, destination, task=task(asset))
    assert error.value.error_code == 'http_server_error'
    assert failed_attempt.data_bytes == 0
    assert part.stat().st_size == offset
    assert sha256(part.read_bytes()).digest() == part_hash
    assert sidecar.read_bytes() == sidecar_before

    resumed = RunBudget()
    with transport(resumed, staging_root=staging_root) as client:
        result = client.transfer(asset, destination, task=task(asset))
    assert result.resumed
    assert state['requests'][-2:] == [
        ('HEAD', '/bytes', None),
        ('GET', '/bytes', f'bytes={offset}-{sizes["/bytes"] - 1}'),
    ]
    assert resumed.data_bytes == sizes['/bytes'] - offset
    assert sha256(destination.read_bytes()).digest() == sha256(bodies['/bytes']).digest()
    assert not part.exists()
    assert not sidecar.exists()


def test_transient_head_failure_discards_partial_without_sidecar(bulk_server, tmp_path):
    base, _, sizes, state = bulk_server
    asset = make_asset(base + '/bytes', sizes['/bytes'])
    staging_root = tmp_path / 'raw'
    destination = staging_root / asset.asset_id / asset.file_name
    initial = RunBudget(max_data_bytes=65536)
    with transport(initial, staging_root=staging_root) as client:
        with pytest.raises(TransferCancelledError):
            client.transfer(asset, destination, task=task(asset), cancel_event=initial.cancel_event)

    part = part_path_for(destination)
    sidecar = sidecar_path_for(destination)
    sidecar.unlink()
    state['head_failures'] = 1
    with transport(RunBudget(), staging_root=staging_root) as client:
        with pytest.raises(RetryableTransferError):
            client.transfer(asset, destination, task=task(asset))
    assert not part.exists()
    assert not sidecar.exists()


def test_pool_timeout_during_head_preserves_partial_and_then_resumes(bulk_server, tmp_path):
    base, bodies, sizes, state = bulk_server
    asset = make_asset(base + '/bytes', sizes['/bytes'])
    staging_root = tmp_path / 'raw'
    destination = staging_root / asset.asset_id / asset.file_name
    initial = RunBudget(max_data_bytes=65536)
    with transport(initial, staging_root=staging_root, max_connections=1) as client:
        with pytest.raises(TransferCancelledError):
            client.transfer(asset, destination, task=task(asset), cancel_event=initial.cancel_event)

    part = part_path_for(destination)
    sidecar = sidecar_path_for(destination)
    offset = part.stat().st_size
    prefix_hash = sha256(part.read_bytes()).digest()
    sidecar_before = sidecar.read_bytes()
    failed_attempt = RunBudget()

    with transport(failed_attempt, staging_root=staging_root, max_connections=1,
                   pool_timeout_seconds=0.05) as client:
        pool = client._client._transport._pool
        with client._client.stream('GET', base + '/bytes'):
            assert sum(not connection.is_idle() for connection in pool.connections) == 1
            with pytest.raises(RetryableTransferError) as error:
                client.transfer(asset, destination, task=task(asset))
            assert error.value.error_code == 'timeout_pool'
            assert failed_attempt.data_bytes == 0
            assert part.stat().st_size == offset
            assert sha256(part.read_bytes()).digest() == prefix_hash
            assert sidecar.read_bytes() == sidecar_before
            assert sum(not connection.is_idle() for connection in pool.connections) == 1

        assert sum(not connection.is_idle() for connection in pool.connections) == 0
        assert not pool._requests
        result = client.transfer(asset, destination, task=task(asset))
        assert result.resumed
        assert failed_attempt.data_bytes == sizes['/bytes'] - offset
        assert sha256(destination.read_bytes()).digest() == sha256(bodies['/bytes']).digest()
        assert not part.exists()
        assert not sidecar.exists()


def test_transfer_without_remote_validator_discards_partial_and_restarts(bulk_server, tmp_path):
    base, bodies, sizes, state = bulk_server
    state['etag'] = None
    asset = make_asset(base + '/bytes', sizes['/bytes'])
    path = tmp_path / 'unverifiable.bin'
    initial = RunBudget(max_data_bytes=65536)
    with transport(initial) as client, pytest.raises(TransferCancelledError):
        client.transfer(asset, path, task=task(asset), cancel_event=initial.cancel_event)
    part = path.with_name(path.name + '.part')
    assert not part.exists()

    resumed = RunBudget()
    with transport(resumed) as client:
        result = client.transfer(asset, path, task=task(asset), cancel_event=resumed.cancel_event)
    assert not result.resumed
    assert state['requests'][-2:] == [('HEAD', '/bytes', None), ('GET', '/bytes', None)]
    assert resumed.data_bytes == sizes['/bytes']
    assert sha256(path.read_bytes()).digest() == sha256(bodies['/bytes']).digest()
    assert not part.exists()


@pytest.mark.parametrize('route,prefix', [
    ('osdf', 'https://osdf-director.osg-htc.org/ncar/gdex/d633000/'),
    ('s3', 'https://nsf-ncar-era5.s3.us-west-2.amazonaws.com/'),
])
def test_whole_discovery_uses_frozen_filelist_without_ncss(catalogue_server, tmp_path, monkeypatch, route, prefix):
    endpoint, _, requests, _ = catalogue_server
    monkeypatch.setattr(source, 'PaginatedCatalog', partial(PaginatedCatalog, endpoint=endpoint))
    config = make_config(tmp_path, download_route=route, product='pressure', variables=['t','q'],
                         pressure_levels=sorted(PRESSURE_LEVELS, reverse=True))
    assets = discover(config)
    assert len(assets) == 2
    assert all(a.origin_uri.startswith(prefix) for a in assets)
    assert all(a.time_slice.start == config.start and a.time_slice.end == config.end for a in assets)
    if route == 's3':
        assert all(a.metadata.extensions['era5grits.upstream_url'].startswith('https://data.gdex.ucar.edu/')
                   for a in assets)
    assert all(a.size_bytes > 0 and 'transfer.dynamic_size' not in a.metadata.extensions for a in assets)
    assert not any('thredds' in r or 'webfiles' in r for r in requests)
    count = len(requests)
    assert [a.asset_id for a in discover(config)] == [a.asset_id for a in assets]
    assert len(requests) == count


@pytest.mark.parametrize('product,variable', [('surface', 't2m'), ('pressure', 't')])
@pytest.mark.parametrize('stop_at_publish', [False, True])
def test_per_file_crop_release_interruption_and_offline_reuse(bulk_server, tmp_path, monkeypatch, product, variable, stop_at_publish):
    base, _, sizes, state = bulk_server
    root = tmp_path / 'archive'
    config = make_config(root, download_route='gdex', product=product, variables=[variable],
        pressure_levels=sorted(PRESSURE_LEVELS, reverse=True) if product == 'pressure' else [],
        end='2020-01-01T02:00:00Z', raw_cache_mb=2)
    prefix = 'p' if product == 'pressure' else ''
    assets = []
    for hour in range(2):
        asset = hourly_asset(base + f'/{prefix}{hour}.nc', start=config.start + timedelta(hours=hour), end=config.start + timedelta(hours=hour+1))
        asset = asset.model_copy(update={'asset_id': f'hour{hour}', 'file_name': f'{hour}.nc', 'size_bytes': sizes[f'/{prefix}{hour}.nc'],
            'metadata': asset.metadata.model_copy(update={'extensions': {
                'rda.file_name': f'{hour}.nc', 'rda.variable_names': [variable]}})})
        assets.append(asset)
    monkeypatch.setattr(pipeline, 'discover', lambda c: assets)
    first_budget = RunBudget()
    original_prepare = pipeline.prepare_subset

    def stop_after_checkpoint(*args, **kwargs):
        receipt = original_prepare(*args, **kwargs)
        first_budget.stop('checkpoint_test')
        return receipt

    monkeypatch.setattr(pipeline, 'prepare_subset', stop_after_checkpoint)
    with pytest.raises(BudgetExceeded, match='checkpoint_test'):
        pipeline.process(config, budget=first_budget)
    assert not list((root / 'raw').rglob('*.nc'))
    assert len(list((root / 'subsets').glob('*/data.zarr/.complete.json'))) == 1
    assert not (root / 'catalog.parquet').exists()
    monkeypatch.setattr(pipeline, 'prepare_subset', original_prepare)
    observed = []

    def on_get(path):
        if path == f'/{prefix}1.nc':
            observed.append(not (root / 'raw/hour0/0.nc').exists())

    state['on_get'] = on_get
    if stop_at_publish:
        original_release = pipeline.release_subsets

        def interrupted_release(*args):
            raise RuntimeError('after_product_publication')

        monkeypatch.setattr(pipeline, 'release_subsets', interrupted_release)
        with pytest.raises(RuntimeError, match='after_product_publication'):
            pipeline.process(config)
        assert (root / 'catalog.parquet').exists()
        assert list((root / 'subsets').glob('*/data.zarr'))
        monkeypatch.setattr(pipeline, 'release_subsets', original_release)
    result = pipeline.process(config)
    assert result['status'] == 'complete' and observed == [True]
    assert [r[1] for r in state['requests'] if r[0] == 'GET'] == [f'/{prefix}0.nc', f'/{prefix}1.nc']
    assert not list((root / 'raw').rglob('*.nc'))
    assert not list((root / 'subsets').glob('*/data.zarr'))
    with xr.open_zarr(root / result['products'][0]['path'], consolidated=False) as cube:
        expected = np.array([[[5,6],[9,10]], [[25,26],[29,30]]], dtype='f4')
        if product == 'pressure':
            expected = np.repeat(expected[:, None], 37, axis=1)
            assert cube.level.values.tolist() == sorted(PRESSURE_LEVELS, reverse=True)
        np.testing.assert_array_equal(cube[variable].values, expected)
    count = len(state['requests'])
    assert pipeline.process(config)['products'] == result['products']
    assert len(state['requests']) == count


def test_no_get_when_whole_file_exceeds_cache(bulk_server, tmp_path, monkeypatch):
    base, _, sizes, state = bulk_server
    config = make_config(tmp_path / 'archive', download_route='gdex', raw_cache_mb=1)
    asset = hourly_asset(base + '/bytes').model_copy(update={'size_bytes': sizes['/bytes']})
    monkeypatch.setattr(pipeline, 'discover', lambda c: [asset])
    with pytest.raises(ValueError, match='cache reservation exceeds'):
        pipeline.process(config)
    assert state['requests'] == []
