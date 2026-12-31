<p align="center">
  <img src="assets/logo.svg" width="224" height="189" alt="ERA5-GRiTS: ERA5 grid and hourly wind streamlines">
</p>

<p align="center">
  <em>Turn hourly ERA5 data into reusable regional gridded time series.</em>
  <br>
  <em>Free access to NCAR ERA5 · Regional extraction and validation · Local Zarr cubes and station extraction</em>
</p>

<p align="center">
  <a href="#quick-start"><img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&amp;logoColor=white" alt="Python 3.12 or later"></a>
  <a href="#current-status-and-support-scope"><img src="https://img.shields.io/badge/version-1.0.2-blue" alt="Version 1.0.2"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-GRiTS%20NC%201.0-226476" alt="GRiTS Noncommercial Software License 1.0"></a>
  <a href="https://github.com/ottoKae/ERA5-GRiTS/actions"><img src="https://img.shields.io/badge/CI-Windows%20%7C%20Linux-blue" alt="Windows and Linux CI"></a>
  <a href="https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48927605737"><img src="https://img.shields.io/badge/macOS-15.8.3%20arm64-blue" alt="Tested separately on macOS 15.8.3 arm64 with Python 3.12.10"></a>
</p>

**English · [简体中文](README.md) · [GRiTS Agent](https://github.com/ottoKae/GRiTS_Data_Cubes_Agent)**

**ERA5-GRiTS is an ERA5-focused scientific data pipeline built on the data acquisition capabilities of [ResearchDataHub (RDH)](https://github.com/Neiyako/ResearchDataHub). Its core contribution is a verifiable, recoverable regional Data Cube workflow that is ready for analysis.**

We thank the ResearchDataHub authors and contributors for providing NCAR data discovery and HTTP transfer capabilities. ERA5-GRiTS calls RDH at runtime and adds ERA5-specific scientific processing, product reuse, and local analysis interfaces. See [third-party acknowledgements](THIRD_PARTY_NOTICES.md) for dependency details and license notices.

ERA5-GRiTS accesses the public [NSF NCAR GDEX](https://gdex.ucar.edu/datasets/d633000/) distribution of hourly ERA5 at 0.25° resolution. **No CDS account or API key is required.** It produces local **Zarr cubes, a Parquet catalog, and provenance records** for a requested bounding box, with product reuse, automatic rate-limit cooldowns, and offline extraction. This guide covers **`1.0.2`**. See the [support scope](#current-status-and-support-scope).

## Quick start

### 1. Install

You need **Python 3.12+, Git**, and an internet connection to GitHub and the Python package index for the initial installation. If you have a checkout or an unpacked source distribution, enter the directory containing `pyproject.toml`. You can also clone the main branch.

```sh
git clone --branch main https://github.com/ottoKae/ERA5-GRiTS.git
cd ERA5-GRiTS
```

For a wheel installation, activate the virtual environment below and replace the source install command with `python -m pip install "./era5grits-1.0.2-py3-none-any.whl[spatial]"`. Adjust the path to your wheel. The `spatial` extra provides the dependencies for vector masks. Wheel users also need to save the [surface example](config/surface.example.yaml) and [pressure example](config/pressure.example.yaml) under `config/` in the working directory.

<details open>
<summary>Windows · PowerShell</summary>

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[spatial]"
era5grits --help
```

</details>

<details>
<summary>Linux / macOS · Bash or Zsh</summary>

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[spatial]"
era5grits --help
```

</details>

This repository can be cloned, installed, and run on its own. **RDH is a required runtime dependency**. Pip installs the pinned RDH commit `0ac6532dc2de606566ab1a9980b2aee462c8b809` from [`pyproject.toml`](pyproject.toml). You do not need to maintain a separate RDH source checkout or start the RDH web app, service, or CLI. The pin keeps the dependency at the interface and behavior validated by this project across upstream updates.

Common diagnostics:

```sh
era5grits doctor --config config/surface.example.yaml
era5grits variables
```

`doctor` reports installed dependency versions and parses the configuration without downloading data. `variables` lists all configured mappings. See [current status and support scope](#current-status-and-support-scope) for the variables checked against real data.

### 2. Prepare a configuration

Copy the surface example:

```powershell
# Windows PowerShell
Copy-Item config/surface.example.yaml config/my_surface.yaml
```

```sh
# Linux / macOS
cp config/surface.example.yaml config/my_surface.yaml
```

Edit `output_root`, `variables`, `start` / `end`, and `bbox` as needed:

- The time interval is half-open `[start, end)` in UTC; both endpoints must be on whole hours.
- `bbox` is `[west, south, east, north]` in decimal degrees.
- Relative `output_root` paths are resolved from the YAML file. The example's `../outputs/surface-pilot` points to `outputs/surface-pilot` in the repository.
- The example uses `download_route: ncss` and `workers: 1`, and requests the first six hours of 2024-01-01.

See [`config/pressure.example.yaml`](config/pressure.example.yaml) for a pressure-level example. It selects 1000, 850, and 500 hPa; you can choose other supported levels as needed.

**Extending the six-hour example to a full month**

For the small area in the examples, keep the start time, set `end` to `'2024-02-01T00:00:00Z'`, and adjust `segment_hours` for the product.

| January 2024 | `segment_hours` | Segments per variable | Reservation with an empty cache |
| --- | ---: | ---: | ---: |
| Surface | 744 | 1 | 64 MiB |
| Pressure levels | 24 | 31 | 1,984 MiB |

The NCSS workflow reserves cache space per variable and month. Keeping six-hour segments requires 124 × 64 = 7,936 MiB with an empty cache, exceeding the default `raw_cache_mb: 4096` before any data transfer. The table uses the per-response limit of `max_response_mb: 64`. For larger areas, check that each response fits this limit. Include all returned pressure levels in the estimate. For a quick trial, keep the original six-hour configuration.

### 3. Download and check progress

Create and review the plan, then start a low-frequency download:

```sh
era5grits plan --config config/my_surface.yaml
era5grits download --config config/my_surface.yaml
```

To check progress offline, open another terminal in the same directory and activate the virtual environment.

```sh
era5grits status --config config/my_surface.yaml
```

For a saved plan, `counts` and `units` show progress and the state of each product. Look at `latest_run` and `process_report` for the last run and why it stopped. A top-level status of `complete` means all planned products have matching registrations and receipts. This check does not detect live processes or recalculate chunk hashes.

When `cooldown.active` is true, `cooldown.not_before_utc` gives the earliest retry time. All routes using the same `output_root` share a cooldown record that survives restarts. The `download` command waits automatically. When switching to a whole-file route, let the cooldown expire before starting `process` to avoid hitting its 30-minute no-progress limit.

**`download` supports only `download_route: ncss` with `workers: 1`. Defaults:**

- Wait at least 60 seconds after processing each successful source asset.
- On HTTP 429, save progress and cool down for at least 2, 4, then 8 hours before resuming. The command resumes automatically up to three times by default and honors a longer server `Retry-After`. After another rate limit, it saves the next cooldown deadline and exits.
- Rerunning the same command reuses completed products and validated source files. The automatic pause count starts over with each new command.
- An incomplete NCSS dynamic-subset response usually has to be requested again. Task recovery and product reuse do not imply byte-range resumption for NCSS.

You can set the interval and pause limit explicitly:

```sh
era5grits download --config config/my_surface.yaml --success-interval-seconds 60 --rate-limit-cooldown-seconds 7200 --max-rate-limit-pauses 3
```

Run only one download process per `output_root`. Keep the computer and network available; closing the terminal or suspending the computer stops the download. This command is not a system background service. Press `Ctrl+C` to interrupt it, then resume with the same configuration.

Other errors and disk, memory, or transfer-budget limits still stop the task and report the reason. Each batch is limited by default to six hours and 2 GiB of transferred payload; automatic cooldown waits do not count toward the batch runtime. The low-frequency settings are client-side operating values, not measured NCAR quotas, and do not guarantee a fixed speed or overnight completion.

## Read data and extract spatial subsets

After downloading, you can read a local Cube offline. This example matches the unmodified surface configuration above. Run it from the repository root; if you changed the configuration, update `root`, variables, and time accordingly:

```python
from era5grits import open_cube

root = "outputs/surface-pilot"
with open_cube(
    root,
    variables=("t2m", "u10"),
    start="2024-01-01T00:00:00Z",
    end="2024-01-01T06:00:00Z",
) as cube:
    print(cube)
```

Complete hourly coverage is required by default. If each time-dependent variable has data within the requested interval, pass `allow_partial=True` to fill missing hours with NaN. Inspect the gaps in `cube.attrs["coverage"]`. For overlapping products of the same variable, select the intended records with `unit_ids`. Reading an existing Cube does not require access to NCAR.

`coverage` counts time coordinates. A missing Zarr data chunk may read as NaN even with a complete time axis. When transferring an archive, verify file sizes and SHA-256 hashes against `products/<unit_id>.json`. The processing pipeline performs this check before reusing a product.

ERA5-GRiTS also provides `create_boundary_mask()` for vector boundaries and `extract_stations_csv()` for station extraction. A station CSV must contain `station_id,longitude,latitude` in WGS84. Station export accepts time-dependent variables only. Read the two-dimensional static field `lsm` directly from the Cube. See the [spatial access guide](docs/SPATIAL_ACCESS_ZH.md) for examples. Check the boundary data source, version, CRS, and license before use.

## Data routes: NCAR, S3, and AWS regions

ECMWF produces ERA5, and NSF NCAR GDEX curates and distributes the products used here. Choose a `download_route` in the YAML configuration:

| Value | Source and processing | Commands |
| --- | --- | --- |
| `ncss` (default) | NCAR returns a subset by region, time, and variable; this reduces transfer volume but is subject to service availability and rate limits | `plan` + `download`; `process` is also available |
| `gdex` | Download a complete global NCAR archive file and crop it locally | `plan` + `process` |
| `osdf` | Access a complete global NCAR archive file through OSDF and crop it locally | `plan` + `process` |
| `s3` | Download a complete global archive file from the public `s3://nsf-ncar-era5` bucket and crop it locally | `plan` + `process` |

Whole-file routes transfer global files even for a small region. Set `download_route` to `gdex`, `osdf`, or `s3` and keep `workers: 1`. Run `plan` first and follow the printed path to review the file sizes in the monthly plans before running `process`.

```sh
era5grits plan --config config/my_surface.yaml
era5grits process --config config/my_surface.yaml --max-attempts 1
```

`--max-attempts 1` limits the scheduler to one attempt per source file. The job may continue with other files after a failure. Check `status` for gaps. Whole-file routes reject the NCSS-only flags `--stop-on-rate-limit` and `--stop-on-failure` and do not have the automatic wait-and-resume loop of `download`. Byte-range resumption requires source support and verifiable object identity.

With `stream_bulk: true` on S3, reaching the transfer budget can leave a complete source file and its receipt on disk before cropping starts. Keep both files and rerun `process` with the same configuration to verify and reuse matching inputs. Check `status` to confirm the regional product is complete.

**`s3://nsf-ncar-era5` distributes the same public NCAR dataset. AWS `us-west-2` is its storage region.** Reading S3 locally and reading it from a cloud host in the same region differ in compute location and transfer path. This project currently crops data locally and does not create EC2, EBS, or other paid cloud resources or run cloud-side cropping. See the [AWS data registry](https://registry.opendata.aws/nsf-ncar-era5/).

Do not assume files from different routes have identical bytes based only on the dataset name. Verify source object versions and SHA-256 hashes for original files. NCSS returns a server-generated subset, so compare decoded coordinates, times, levels, units, missing values, and data values instead.

## Current status and support scope

**Stable support in `1.0.2`** covers the eight validated variables listed below. Published versions and assets are available on [GitHub Releases](https://github.com/ottoKae/ERA5-GRiTS/releases).

**Fix in 1.0.1**

The `lsp` planner assigns each valid hour to one file at a file boundary. Before downloading, the pipeline checks saved forecast plans for out-of-range slices, overlaps and gaps. Valid plans and unit IDs remain unchanged.

| Area | Validation and limits |
| --- | --- |
| Surface and pressure-level analyses | Validated hourly NCSS samples for surface fields `t2m, d2m, u10, v10` and pressure-level fields `t, q`. Levels are selected in hPa using the returned coordinates. The sample covered all 37 levels. |
| Vertically integrated and static fields | Validated NCSS samples for hourly `viwve` and two-dimensional static `lsm`. The land–sea mask retains its original fractional values. |
| Other analysis fields | Mappings exist for `sp, msl, u, v, z, r, clwc, ciwc`. Validation is tracked separately for each variable and time range. These fields remain outside the eight stable variables. |
| Forecasts (experimental) | `lsp` requires a whole-file route. Only the S3 sample for the hour ending at 00 UTC on 2017-01-01 was checked value by value. Cross-file plans in `v1.0.0` can assign the same hours twice. See the recovery steps below. Total precipitation (`tp`), mean rates, extremes, and instantaneous forecasts remain unverified. |
| Cube reading, read-only status, and station CSV | Checked against real local archives. |
| Vector boundary masks | Synthetic geometries and a public geoBoundaries Henan sample have been checked with projected GeoPackages, UTF-8 Shapefiles, and CRS transformations. The sample is not an authoritative administrative boundary. |
| Windows and Linux | Windows and Ubuntu Linux on Python 3.12 each passed 178 offline tests and packaging checks in the [CI run for the LSP fix](https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48928324402). See [CI results by commit](https://github.com/ottoKae/ERA5-GRiTS/actions/workflows/tests.yml). |
| macOS | Version 1.0.0 passed 162 offline tests in a [separate run on macOS 15.8.3, Apple Silicon (arm64), Python 3.12.10](https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48927605737). The published wheel also passed five spatial tests. Version 1.0.1 on macOS and Intel Macs remain unverified. Routine CI covers Windows and Ubuntu. |
| Coverage and data sources | The full nine-year archive and all 224 planned items are not complete. The current workflow uses public NCAR sources; CDS is not integrated. |

The software provides regional grid selection, source and value checks, verifiable cache reuse, rate-limit pauses, and offline extraction. Public-service rate limits and network variability still affect downloads. An HTTP 429 response does not establish a fixed per-user quota or rate-limit window. During operation, the software monitors free disk space and requests a stop when it falls below the reserve threshold.

### Recover an older LSP plan

On a file boundary, 06 UTC belongs to the earlier file and 07 UTC onward to the next one. If you created an `lsp` plan with `v1.0.0`, upgrade to `v1.0.1` or later as described above and run `plan` with the original configuration. A full day and interrupted transfers were tested with two synthetic files. Avoid daily or monthly production runs until the handoff has been checked value by value with two real files.

If `plan` or `process` reports an out-of-range slice, overlap, or gap, keep the original plan and products. Let any cooldown in the original directory expire. Copy the configuration, set `output_root` to a new empty directory, and run `era5grits plan --config config/lsp_retry.yaml` with the new configuration path. Check each month's files, time ranges, and transfer sizes before running `process` as needed. Valid older plans and completed single-hour products remain reusable in the original directory.

## Run local tests

Install the `dev` extra for development and testing. Create the parent directory first and use a separate `--basetemp` for each run. Pytest clears that directory.

```sh
python -m pip install -e ".[dev,spatial]"
python -c "from pathlib import Path; Path('.tmp/tests/era5grits').mkdir(parents=True, exist_ok=True)"
python -m pytest -p no:cacheprovider --basetemp .tmp/tests/era5grits/run1
```

Tests use synthetic data and a local HTTP fixture. They do not download ERA5 and do not establish long-term availability of public services. Do not commit private configuration, credentials, downloaded data, or run logs.

## License and data citation

**[GRiTS Noncommercial Software License 1.0](LICENSE)**　Starting with `1.0.2`, project-owned code is free for noncommercial research, teaching and personal projects. **Commercial use and paid delivery are prohibited**, including paid client work by universities, internal business use and paid APIs. Earlier versions and third-party materials retain their original terms.

- RDH copyright and license notices are retained in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
- **Data citation:** ERA5 is provided by ECMWF/Copernicus and distributed by NSF NCAR GDEX. The dataset DOI is [10.5065/BH6N-5N20](https://doi.org/10.5065/BH6N-5N20), and the GDEX page states CC BY 4.0. Cite and acknowledge the data according to provider requirements; the software license does not replace data citation obligations. See [third-party acknowledgements and data citation](THIRD_PARTY_NOTICES.md).
