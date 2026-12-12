"""Direct reuse of ResearchDataHub's GDEX discovery and NCSS URL generation.

Upstream: https://github.com/Neiyako/ResearchDataHub (MIT), pinned in pyproject.toml.
"""

from datetime import UTC, datetime, timedelta
from dataclasses import asdict
from hashlib import sha256
import gzip
import json
import re
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from researchdatahub.config.models import SourceConfig
from researchdatahub.core.errors import MetadataError
from researchdatahub.core.models import DatasetRequest, SourceAsset, TemporalExtent
from researchdatahub.sources.base import asset_id_for
from researchdatahub.sources.ncar import GdexCatalogClient, NCARAdapter, RdaWebFile, parse_file_list

from .config import Config, VARIABLES, PRODUCT_GROUPS


def discover(config: Config) -> list[SourceAsset]:
    west, south, east, north = config.bbox
    dataset = ("era5-invariant" if config.product == "invariant" else
               "era5-surface-forecast-accumulated" if config.product == "forecast_accumulated" else
               f"era5-{config.product}-analysis")
    source_config = SourceConfig(
        provider="NSF NCAR GDEX", display_name="ERA5 GDEX NCSS",
        adapter="ncar", implemented=True,
        transports=[{"route": "https", "adapter": "https", "implemented": True}],
        endpoint="https://gdex.ucar.edu",
        extensions={
            "rda.gindex": PRODUCT_GROUPS[config.product],
            "rda.file_time": {
                "pattern": r"\.(?P<start>\d{10})_(?P<end>\d{10})\.",
                "format": "%Y%m%d%H",
            },
            "rda.ncss": {
                "probe_size": False,
                "segment_hours": config.segment_hours,
                "time_stride": 1,
                "max_bytes": config.max_response_mb * 1024**2,
                "filelist_timeout_seconds": 120,
                "variables": {
                    name: {"var": VARIABLES[name][0], "filename_contains": VARIABLES[name][1] + "."}
                    for name in config.variables
                },
            },
        },
    )
    catalog = PaginatedCatalog(cache_root=config.output_root / "metadata" / "ncar")
    source_start, source_end = config.start, config.end
    if config.product == "invariant":
        try:
            entries = catalog.list_file_list("d633000", 40, None, timeout_seconds=120)
            references = set()
            for variable in config.variables:
                matching = [e for e in entries if VARIABLES[variable][1] + "." in e.file_name]
                if len(matching) != 1:
                    raise MetadataError(f"Expected one invariant source file for {variable}")
                stamp = re.search(r"\.(\d{10})_(\d{10})\.", matching[0].file_name)
                if stamp is None or stamp[1] != stamp[2]:
                    raise MetadataError("Invariant filename must identify one reference timestamp")
                references.add(datetime.strptime(stamp[1], "%Y%m%d%H").replace(tzinfo=UTC))
            if len(references) != 1:
                raise MetadataError("Invariant fields in one batch must share their source reference timestamp")
            source_start = references.pop()
            source_end = source_start + timedelta(hours=1)
        except BaseException:
            catalog.close()
            raise
    request = DatasetRequest(
        request_id=config.request_id, dataset_id=dataset,
        metadata={
            "product": "ERA5",
            "product_type": "forecast" if config.product == "forecast_accumulated" else "reanalysis",
            "variables": [{"name": name, "units": VARIABLES[name][2]} for name in config.variables],
            "temporal_coverage": {"start": source_start, "end": source_end},
            "spatial_extent": {"west": west, "south": south, "east": east, "north": north},
            "vertical_levels": {"kind": "pressure", "levels": list(config.pressure_levels), "units": "hPa"}
            if config.product == "pressure" else {"kind": "none"},
            "grid": {"resolution_degrees": 0.25, "regridded": True},
            "regridded": True,
            "time_definition": ("source_reference_time" if config.product == "invariant" else
                                "forecast_valid_time" if config.product == "forecast_accumulated" else
                                "utc_hourly"),
        },
    )
    if config.download_route != "ncss":
        return discover_whole_files(config, request, catalog, source_config)
    adapter = NCARAdapter(config=source_config, dataset_ids={dataset: "d633000"}, catalog=catalog,
                          max_web_files=250_000)
    try:
        assets = list(adapter.discover_assets(request))
    finally:
        adapter.close()
    # NCSS rounds 05:59:59 to 06:00, returning an extra hour and overlapping the
    # next segment (observed on the live pilot). Select the last exact hourly sample.
    for index, asset in enumerate(assets):
        parts = urlsplit(asset.origin_uri)
        query = dict(parse_qsl(parts.query))
        last_hour = (asset.time_slice.end - timedelta(seconds=1)).replace(
            minute=0, second=0, microsecond=0)
        query["time_end"] = last_hour.strftime("%Y-%m-%dT%H:%M:%SZ")
        if config.product == "invariant":
            # The batch years do not expand an invariant field. Match the verified
            # single-source NCSS request while retaining RDH's discovery metadata.
            query = {"var": query["var"], "north": str(north), "south": str(south),
                     "east": str(east), "west": str(west), "time": "all", "accept": "netcdf",
                     "horizStride": "1", "addLatLon": "true"}
        url = urlunsplit(parts._replace(query=urlencode(query)))
        metadata = asset.metadata.model_copy(update={
            "origin_uri": url,
            "extensions": {**asset.metadata.extensions,
                           "era5grits.upstream_url": asset.origin_uri,
                           "era5grits.catalog_entry_sha256": catalog.entry_hashes.get(
                               asset.metadata.extensions["rda.file_name"]),
                           "era5grits.ncss_time_end": query.get("time_end"),
                           **({"era5grits.temporal_semantics": "invariant"} if config.product == "invariant" else {})},
        })
        revision = metadata.extensions["era5grits.catalog_entry_sha256"]
        cache_key = f"{url}#catalog={revision}" if revision else url
        assets[index] = asset.model_copy(update={"origin_uri": url, "metadata": metadata,
                                                "asset_id": asset_id_for("ncar", cache_key)})
    found = {a.metadata.extensions["rda.variable_names"][0] for a in assets}
    if found != set(config.variables):
        raise ValueError(f"NCAR catalogue missing variables: {sorted(set(config.variables) - found)}")
    # NCSS returns all pressure levels in the upstream implementation. Actual level
    # selection and verification happen in cube.py; never treat level_slice as proof.
    return assets


def whole_file_window(file_name: str, product: str) -> tuple[datetime, datetime]:
    """Return the half-open interval of valid hours covered by an NCAR file."""
    stamp = re.search(r'\.(\d{10})_(\d{10})\.', file_name)
    if stamp is None:
        raise MetadataError(f'Incomplete whole-file catalogue entry: {file_name}')
    first, last = (datetime.strptime(t, '%Y%m%d%H').replace(tzinfo=UTC) for t in stamp.groups())
    if product == 'forecast_accumulated':
        # LSP starts at step 1. The next file's 06 UTC run owns 07 UTC onward.
        first += timedelta(hours=1)
    return first, last + timedelta(hours=1)


def discover_whole_files(config, request, catalog, source_config):
    """Feed frozen, explicitly selected source files into RDH's whole-file branch."""
    selected = {}
    try:
        first_year = max(1940, config.start.year - 1) if config.product == 'forecast_accumulated' else config.start.year
        years = [None] if config.product == 'invariant' else range(
            first_year, (config.end - timedelta(seconds=1)).year + 1)
        for year in years:
            for entry in catalog.list_file_list('d633000', PRODUCT_GROUPS[config.product], year, timeout_seconds=120):
                variables = [v for v in config.variables if VARIABLES[v][1] + '.' in entry.file_name]
                if not variables:
                    continue
                if not entry.data_path or entry.size_bytes <= 0:
                    raise MetadataError(f'Incomplete whole-file catalogue entry: {entry.file_name}')
                first, last = whole_file_window(entry.file_name, config.product)
                start, end = max(first, request.metadata.temporal_coverage.start), min(
                    last, request.metadata.temporal_coverage.end)
                if start >= end:
                    continue
                if entry.size_bytes > config.max_file_mb * 1024**2:
                    raise ValueError(f'{entry.file_name} exceeds max_file_mb ({entry.size_bytes} bytes)')
                selected[entry.file_name] = (entry, variables[0], start, end)
        catalog.whole_files = tuple(item[0] for item in selected.values())
        host = ('https://osdf-director.osg-htc.org/ncar/gdex' if config.download_route == 'osdf'
                else 'https://data.gdex.ucar.edu')
        full_config = source_config.model_copy(update={'extensions': {
            'rda.gindex': PRODUCT_GROUPS[config.product], 'rda.data_host': host}})
        adapter = NCARAdapter(config=full_config, dataset_ids={request.dataset_id: 'd633000'}, catalog=catalog,
                              max_web_files=250_000)
        try:
            assets = list(adapter.discover_assets(request))
        finally:
            adapter.close()
        result = []
        for asset in assets:
            entry, variable, start, end = selected[asset.file_name]
            revision = catalog_entry_hash(entry)
            origin_uri = asset.origin_uri
            extensions = {
                **asset.metadata.extensions, 'rda.file_name': entry.file_name, 'rda.variable_names': [variable],
                'era5grits.catalog_entry_sha256': revision, 'era5grits.download_route': config.download_route,
                'era5grits.catalog_url': entry.url}
            if config.download_route == 's3':
                key = entry.data_path.removeprefix('/d633000/')
                origin_uri = f'https://nsf-ncar-era5.s3.us-west-2.amazonaws.com/{key}'
                extensions['era5grits.upstream_url'] = asset.origin_uri
            metadata = asset.metadata.model_copy(update={'origin_uri': origin_uri, 'extensions': extensions})
            result.append(asset.model_copy(update={'metadata': metadata,
                'origin_uri': origin_uri,
                'time_slice': TemporalExtent(start=start, end=end),
                'asset_id': asset_id_for('ncar', origin_uri + '#catalog=' + revision)}))
        if {a.metadata.extensions['rda.variable_names'][0] for a in result} != set(config.variables):
            raise ValueError('NCAR whole-file catalogue missing requested variables')
        return result
    finally:
        catalog.close()


class PaginatedCatalog(GdexCatalogClient):
    """Complete annual snapshots, injected through RDH's public catalog hook."""

    def __init__(self, *, cache_root: Path, **kwargs):
        super().__init__(**kwargs)
        self.cache_root = cache_root
        self.entry_hashes = {}
        self.whole_files = None

    def list_web_files(self, dsid, gindex):
        if self.whole_files is None:
            return super().list_web_files(dsid, gindex)
        return tuple(RdaWebFile(wfile=e.data_path.removeprefix(f'/{dsid}/'), size_bytes=e.size_bytes,
            data_format=e.data_format, date_modified=None, status=None, raw=e.raw) for e in self.whole_files)

    def dataset_license(self, dsid):
        cache = self.cache_root / dsid / "license.json"
        identity = {"endpoint": self.endpoint, "dataset": dsid}
        if cache.exists():
            snapshot = json.loads(cache.read_text(encoding="utf-8"))
            if snapshot["identity"] != identity:
                raise MetadataError(f"NCAR license snapshot identity differs: {cache}")
            return snapshot["license"]
        name = super().dataset_license(dsid)
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_text(json.dumps({"identity": identity, "license": name,
                                     "retrieved_at": datetime.now(UTC).isoformat()}), encoding="utf-8")
        return name

    def list_file_list(self, dsid, gindex, year, *, timeout_seconds=None):
        if gindex == 40:
            year = None
        path = f"/datasets/{dsid}/filelist/{year or ''}{gindex}/"
        cache = self.cache_root / dsid / f"g{gindex}-{year or 'static'}.json.gz"
        identity = {"endpoint": self.endpoint, "dataset": dsid, "group": gindex, "year": year}
        cached = None
        if cache.exists():
            snapshot = json.loads(gzip.decompress(cache.read_bytes()))
            if snapshot["identity"] != identity:
                raise MetadataError(f"NCAR catalogue snapshot identity differs: {cache}")
            cached = snapshot["pages"]

        pages, files = [], []
        declared = None
        page = 0
        while True:
            if cached is not None:
                if page >= len(cached):
                    raise MetadataError(f"Incomplete NCAR catalogue snapshot: {cache}")
                payload = cached[page]
            else:
                suffix = f"?page={page}" if page else ""
                payload = self._get_json(path + suffix, context="filelist",
                                         timeout_seconds=timeout_seconds)
            entries = parse_file_list(payload)
            groups = payload["data"]["groups"]
            try:
                counts = [group["total_file_count"] for group in groups]
                if not groups or any(type(n) is not int or n < 0 for n in counts):
                    raise ValueError("invalid total_file_count")
                if any(group["paginator"]["cur_page"] != page for group in groups):
                    raise ValueError(f"server did not return requested page {page}")
            except (KeyError, TypeError, ValueError) as exc:
                raise MetadataError(f"Invalid NCAR filelist pagination: {exc}") from exc
            total = sum(counts)
            if declared is None:
                declared = total
            elif total != declared:
                raise MetadataError("NCAR catalogue total changed during pagination")
            files.extend(entries)
            pages.append(payload)
            if len(files) >= declared:
                break
            if not entries:
                raise MetadataError("NCAR catalogue returned an empty page before its declared total")
            page += 1

        if len(files) != declared or len({item.file_name for item in files}) != declared:
            raise MetadataError("NCAR catalogue file count or unique file count differs from declared total")
        if cached is not None and len(cached) != len(pages):
            raise MetadataError(f"NCAR catalogue snapshot has unexpected extra pages: {cache}")
        if cached is None:
            snapshot = {"schema_version": "era5grits-filelist-1", "identity": identity,
                        "retrieved_at": datetime.now(UTC).isoformat(),
                        "declared_files": declared, "pages": pages}
            cache.parent.mkdir(parents=True, exist_ok=True)
            temporary = cache.with_name(cache.name + ".partial")
            temporary.write_bytes(gzip.compress(json.dumps(snapshot).encode("utf-8")))
            temporary.replace(cache)
        self.entry_hashes.update({item.file_name: catalog_entry_hash(item) for item in files})
        return tuple(files)


def catalog_entry_hash(entry):
    # RDH's raw mapping contains only the filename cell, not size/archive date.
    return sha256(json.dumps(asdict(entry), sort_keys=True, default=str).encode()).hexdigest()
