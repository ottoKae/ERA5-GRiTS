"""Stable product identities and independently verified publication receipts."""
from hashlib import sha256
import gzip
import json
from math import ceil, floor
from urllib.parse import urlsplit, urlunsplit

from researchdatahub.sources.ncar import parse_file_list

from .config import VARIABLES, PRODUCT_GROUPS
from .source import catalog_entry_hash


def unit_identity(config, variable, start, end, assets):
    names = {a.metadata.extensions['rda.file_name'] for a in assets}
    revisions = {}
    # Old frozen plans predate per-file fingerprints. Recover them locally,
    # without refreshing the catalogue or changing their request URLs.
    group = PRODUCT_GROUPS[config.product]
    for year in {a.time_slice.start.year for a in assets}:
        snapshot = config.output_root / 'metadata' / 'ncar' / 'd633000' / f"g{group}-{'static' if group == 40 else year}.json.gz"
        if snapshot.exists():
            for page in json.loads(gzip.decompress(snapshot.read_bytes()))['pages']:
                for entry in parse_file_list(page):
                    if entry.file_name in names:
                        revisions[entry.file_name] = catalog_entry_hash(entry)
    sources = {}
    for asset in assets:
        name = asset.metadata.extensions['rda.file_name']
        parts = urlsplit(asset.origin_uri)
        route = urlunsplit(parts._replace(query='', fragment=''))
        sources[route] = {
            'provider': asset.metadata.provider, 'dataset': asset.metadata.dataset_id,
            'file': name, 'route': route,
            'catalog_entry_sha256': asset.metadata.extensions.get('era5grits.catalog_entry_sha256') or revisions.get(name),
            'etag': asset.remote_etag, 'last_modified': str(asset.remote_last_modified),
        }
    west, south, east, north = config.bbox
    cols = sorted({col % 1440 for col in range(ceil(west * 4), min(719, floor(east * 4)) + 1)})
    rows = [ceil((90 - north) * 4), floor((90 - south) * 4)]
    if not cols or rows[0] > rows[1]:
        raise ValueError('bbox contains no source grid-point centres')
    identity = {
        'schema': 'era5grits-unit-2', 'source_dataset': 'd633000',
        'release_status': 'unknown; frozen catalogue identity is not ERA5/ERA5T proof',
        'sources': sorted(sources.values(), key=lambda s: s['route']),
        'product': config.product, 'variable': variable, 'parameter': VARIABLES[variable][1],
        'start': start.isoformat(), 'end_exclusive': end.isoformat(),
        'grid': {'definition': 'NCAR-025-721x1440', 'rows': rows, 'columns': cols},
        'levels_hpa': list(config.pressure_levels),
        'processing_version': 'analysis-native-grid-2',
        'layout_version': f'zarr3-zstd5-{config.storage_layout}-1',
    }
    if config.product == 'forecast_accumulated':
        identity.update(
            temporal_semantics='forecast_valid_time_hourly_accumulation',
            processing_version='forecast-window-native-grid-1',
        )
    if config.product == 'invariant':
        identity.pop('start')
        identity.pop('end_exclusive')
        identity.update(source_reference_time=start.isoformat(), temporal_semantics='invariant',
                        processing_version='invariant-native-grid-1', layout_version='zarr3-zstd5-static-1')
    unit_id = sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:24]
    return unit_id, identity


def file_sha256(path):
    digest = sha256()
    with path.open('rb') as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def product_manifest(destination):
    return {p.relative_to(destination).as_posix(): {'bytes': p.stat().st_size, 'sha256': file_sha256(p)}
            for p in sorted(destination.rglob('*')) if p.is_file()}


def grid_size_matches(summary, grid):
    # Legacy writers checked regular spacing and clipped to the bbox, but could omit edge cells.
    dims = summary.get('dimensions', {})
    first, last = grid['rows']
    return dims.get('latitude') == last - first + 1 and dims.get('longitude') == len(grid['columns'])


def read_completion(marker, identity):
    summary = json.loads(marker.read_text(encoding='utf-8'))
    if identity is not None and not grid_size_matches(summary, identity['grid']):
        raise ValueError(f'Grid coverage mismatch in saved product: {marker}')
    return summary


def reusable_product(root, unit_id, identity):
    path = root / 'products' / f'{unit_id}.json'
    if not path.exists():
        return None
    manifest = json.loads(path.read_text(encoding='utf-8'))
    if manifest['identity'] != identity:
        raise ValueError(f'Product identity differs: {path}')
    destination = root / manifest['record']['path']
    if product_manifest(destination) != manifest['files']:
        raise ValueError(f'Published product checksum mismatch: {destination}')
    read_completion(destination / '.complete.json', identity)
    return manifest['record']


def reserve_cache(config, assets):
    """Reserve worst-case unit bytes, evicting only verified M2-owned cache files.

    A single writer reserves the whole variable/month before submitting workers.
    Historical raw files have no cache_owner and are never eviction candidates.
    """
    root = config.output_root
    receipts = []
    for receipt_path in (root / 'raw').glob('*/*.receipt.json'):
        receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        path = root / receipt['path']
        if receipt.get('cache_owner') == 'era5grits-m2' and path.exists():
            receipts.append((receipt, path))
    selected = {a.asset_id for a in assets}
    missing = sum(not (root / 'raw' / a.asset_id / a.file_name).exists() for a in assets)
    required = missing * config.max_response_mb * 1024**2
    # Include interrupted .part files and legacy raw in the disk bound, but
    # never reclaim legacy files. Reservations may conservatively double-count
    # an incomplete response that will be restarted from zero.
    occupied = sum(p.stat().st_size for p in (root / 'raw').rglob('*') if p.is_file())
    limit = config.raw_cache_mb * 1024**2
    if required > limit:
        raise ValueError('Unit worst-case response reservation exceeds raw_cache_mb; reduce segment count or response cap')
    verified_units = set()
    for receipt, path in receipts:
        if occupied + required <= limit:
            break
        if receipt['asset_id'] in selected or not receipt.get('published_unit_id'):
            continue
        unit_path = root / 'products' / f"{receipt['published_unit_id']}.json"
        if not unit_path.exists():
            continue
        if receipt['published_unit_id'] not in verified_units:
            manifest = json.loads(unit_path.read_text(encoding='utf-8'))
            reusable_product(root, receipt['published_unit_id'], manifest['identity'])
            verified_units.add(receipt['published_unit_id'])
        resolved = path.resolve()
        if not resolved.is_relative_to((root / 'raw').resolve()) or file_sha256(resolved) != receipt['sha256']:
            raise ValueError(f'Cache eviction path/hash mismatch: {path}')
        size = path.stat().st_size
        path.unlink()
        occupied -= size
        # The receipt persists so provenance remains available after eviction.
    if occupied + required > limit:
        raise ValueError('Raw cache budget occupied by unpublished units; resume those units first')
