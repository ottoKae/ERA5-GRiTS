"""Whole-file acquisition with verified regional checkpoints and bounded disk use."""
import json
import shutil

from .config import VARIABLES
from .cube import build_cube, build_forecast_cube
from .storage import file_sha256, product_manifest, read_completion, reusable_product, unit_identity


def prepare_subset(asset, config, transport, *, budget):
    from .pipeline import fetch_asset

    root = config.output_root
    cached = reusable_subset(asset, config)
    if cached is not None:
        release_global(root, cached['source_download'], cached['subset_id'])
        return cached
    variable = asset.metadata.extensions['rda.variable_names'][0]
    _, identity = unit_identity(config, variable, asset.time_slice.start, asset.time_slice.end, [asset])
    raw = root / 'raw' / asset.asset_id / asset.file_name
    part = raw.with_name(raw.name + '.part')
    retained = raw.stat().st_size if raw.exists() else part.stat().st_size if part.exists() else 0
    occupied = sum(p.stat().st_size for name in ('raw', 'subsets')
                   for p in (root / name).rglob('*') if p.is_file())
    rows, columns = identity['grid']['rows'], identity['grid']['columns']
    cells = (rows[1] - rows[0] + 1) * len(columns)
    hours = int((asset.time_slice.end - asset.time_slice.start).total_seconds() / 3600)
    required = max(0, asset.size_bytes - retained) + hours * cells * max(1, len(config.pressure_levels)) * 16 + 1024**2
    if occupied + required > config.raw_cache_mb * 1024**2:
        raise ValueError('Whole-file and subset cache reservation exceeds raw_cache_mb; resume pending units or increase budget')
    if shutil.disk_usage(root).free < required + 20 * 1024**3:
        raise ValueError('Insufficient disk space for whole file plus regional subset and 20 GiB reserve')
    receipt = fetch_asset(asset, config, transport, budget=budget)
    budget.check()
    return prepare_subset_from_receipt(asset, config, receipt, budget=budget)


def prepare_subset_from_receipt(asset, config, receipt, *, budget):
    from .pipeline import write_json

    root = config.output_root
    variable = asset.metadata.extensions['rda.variable_names'][0]
    start, end = asset.time_slice.start, asset.time_slice.end
    subset_id, identity = unit_identity(config, variable, start, end, [asset])
    manifest_path = root / 'subsets' / f'{subset_id}.json'
    destination = root / 'subsets' / subset_id / 'data.zarr'
    if manifest_path.exists() and destination.exists():
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        if manifest['identity'] != identity or product_manifest(destination) != manifest['files']:
            raise ValueError(f'Subset checkpoint identity/hash mismatch: {destination}')
        read_completion(destination / '.complete.json', identity)
        release_global(root, manifest['receipt']['source_download'], subset_id)
        return manifest['receipt']

    raw = root / receipt['path']
    provenance = {'source_download': receipt, 'subset_identity': identity}
    marker = destination / '.complete.json'
    if marker.exists():
        if read_completion(marker, identity)['provenance'] != provenance:
            raise ValueError(f'Existing subset provenance differs: {destination}')
    else:
        builder = build_forecast_cube if config.product == 'forecast_accumulated' else build_cube
        builder([raw], destination, variable=VARIABLES[variable][0], source_variable=VARIABLES[variable][0],
            start=start, end=end, bbox=config.bbox, pressure_levels=config.pressure_levels,
            storage_layout='daily', provenance=provenance, check=budget.check_crop)
    files = product_manifest(destination)
    subset_receipt = {'path': destination.relative_to(root).as_posix(), 'subset_id': subset_id,
        'bytes': sum(item['bytes'] for item in files.values()), 'source_file': asset.file_name,
        'source_download': receipt, 'cache_owner': 'era5grits-subset-1'}
    write_json(manifest_path, {'identity': identity, 'receipt': subset_receipt, 'files': files})
    release_global(root, receipt, subset_id)
    return subset_receipt


def reusable_subset(asset, config):
    root = config.output_root
    variable = asset.metadata.extensions['rda.variable_names'][0]
    subset_id, identity = unit_identity(config, variable, asset.time_slice.start, asset.time_slice.end, [asset])
    manifest_path = root / 'subsets' / f'{subset_id}.json'
    destination = root / 'subsets' / subset_id / 'data.zarr'
    if not (manifest_path.exists() and destination.exists()):
        return None
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if manifest['identity'] != identity or product_manifest(destination) != manifest['files']:
        raise ValueError(f'Subset checkpoint identity/hash mismatch: {destination}')
    read_completion(destination / '.complete.json', identity)
    return manifest['receipt']


def reserve_pipeline_cache(config, assets, *, max_inflight):
    root = config.output_root
    occupied = sum(p.stat().st_size for name in ('raw', 'subsets')
                   for p in (root / name).rglob('*') if p.is_file())
    pending = []
    persistent_subsets = 0
    for asset in assets:
        receipt = reusable_subset(asset, config)
        if receipt is not None:
            continue
        raw = root / 'raw' / asset.asset_id / asset.file_name
        part = raw.with_name(raw.name + '.part')
        retained = raw.stat().st_size if raw.exists() else part.stat().st_size if part.exists() else 0
        pending.append(max(0, asset.size_bytes - retained))
        variable = asset.metadata.extensions['rda.variable_names'][0]
        _, identity = unit_identity(config, variable, asset.time_slice.start, asset.time_slice.end, [asset])
        rows, columns = identity['grid']['rows'], identity['grid']['columns']
        cells = (rows[1] - rows[0] + 1) * len(columns)
        hours = int((asset.time_slice.end - asset.time_slice.start).total_seconds() / 3600)
        persistent_subsets += hours * cells * max(1, len(config.pressure_levels)) * 16 + 1024**2
    required = sum(sorted(pending, reverse=True)[:max_inflight]) + persistent_subsets
    if occupied + required > config.raw_cache_mb * 1024**2:
        raise ValueError('Whole-file pipeline reservation exceeds raw_cache_mb; resume pending units or increase budget')
    if shutil.disk_usage(root).free < required + 20 * 1024**3:
        raise ValueError('Insufficient disk space for whole-file pipeline plus regional subsets and 20 GiB reserve')


def release_global(root, receipt, subset_id):
    from .pipeline import write_json

    raw = root / receipt['path']
    if not raw.exists():
        return
    if receipt.get('cache_owner') != 'era5grits-bulk-1' or not raw.resolve().is_relative_to((root / 'raw').resolve()):
        raise ValueError(f'Global file is outside managed bulk cache: {raw}')
    if file_sha256(raw) != receipt['sha256']:
        raise ValueError(f'Global file checksum changed: {raw}')
    raw.unlink()
    write_json(raw.with_suffix('.receipt.json'), {**receipt, 'evicted_after_subset': subset_id})


def release_subsets(config, unit, sources):
    root = config.output_root
    if reusable_product(root, *unit) is None:
        raise ValueError('Cannot release subsets before product publication')
    for receipt in sources:
        path = root / receipt['path']
        manifest = json.loads((root / 'subsets' / f"{receipt['subset_id']}.json").read_text(encoding='utf-8'))
        if not path.resolve().is_relative_to((root / 'subsets').resolve()):
            raise ValueError(f'Subset is outside managed cache: {path}')
        if path.exists():
            if product_manifest(path) != manifest['files']:
                raise ValueError(f'Subset checksum changed: {path}')
            shutil.rmtree(path)
