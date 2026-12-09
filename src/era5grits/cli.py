"""Command line entry point."""

import argparse
import importlib.metadata
import json
from pathlib import Path
import sys

from . import RDH_COMMIT, __version__
from .config import VARIABLES, load_config


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="era5grits")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("variables", help="List supported analysis and invariant fields")
    doctor = commands.add_parser("doctor", help="Check installed dependencies; no download")
    doctor.add_argument("--config", type=Path)
    local_status = commands.add_parser("status", help="Show local progress for a frozen plan; no download")
    local_status.add_argument("--config", type=Path, required=True)
    automatic = commands.add_parser("download", help="Low-frequency NCSS download with automatic cooldown/resume")
    automatic.add_argument("--config", type=Path, required=True)
    automatic.add_argument("--success-interval-seconds", type=float, default=60)
    automatic.add_argument("--rate-limit-cooldown-seconds", type=float, default=7200)
    automatic.add_argument("--max-rate-limit-pauses", type=int, default=3)
    for command in ("plan", "process"):
        sub = commands.add_parser(command)
        sub.add_argument("--config", type=Path, required=True)
        if command == "process":
            sub.add_argument("--max-attempts", type=int, default=5)
            sub.add_argument("--stop-on-rate-limit", action="store_true")
            sub.add_argument("--stop-on-failure", action="store_true")
            sub.add_argument("--rate-limit-cooldown-seconds", type=float, default=0)
            sub.add_argument("--success-interval-seconds", type=float, default=0)
    args = parser.parse_args(argv)
    try:
        if args.command == "variables":
            for name, (ncar, token, units, product) in VARIABLES.items():
                print(f"{name:6s} {product:8s} {ncar:8s} {units:12s} {token}")
            return 0
        if args.command == "doctor":
            versions = {name: importlib.metadata.version(name)
                        for name in ("era5grits", "researchdatahub", "xarray", "zarr", "netCDF4", "dask", "pyarrow")}
            print(json.dumps({"versions": versions, "expected_rdh_commit": RDH_COMMIT}, indent=2))
            if args.config:
                print(load_config(args.config).model_dump_json(indent=2))
            return 0
        if args.command == "status":
            from .local_status import status
            print(json.dumps(status(load_config(args.config)), ensure_ascii=False, indent=2))
            return 0
        from .pipeline import plan, process
        config = load_config(args.config)
        if args.command == "plan":
            result = plan(config)
        elif args.command == "download":
            from .download import download
            result = download(
                config, success_interval_seconds=args.success_interval_seconds,
                rate_limit_cooldown_seconds=args.rate_limit_cooldown_seconds,
                max_rate_limit_pauses=args.max_rate_limit_pauses,
            )
        else:
            if (args.stop_on_rate_limit or args.stop_on_failure) and args.max_attempts != 1:
                parser.error("--stop-on-rate-limit/--stop-on-failure require --max-attempts 1")
            result = process(
                config, max_attempts=args.max_attempts,
                stop_on_rate_limit=args.stop_on_rate_limit,
                stop_on_failure=args.stop_on_failure,
                rate_limit_cooldown_seconds=args.rate_limit_cooldown_seconds,
                success_interval_seconds=args.success_interval_seconds,
            )
        if args.command == "plan":
            result = {"request_id": result["request_id"],
                      "assets": result.get("asset_count", len(result.get("assets", []))),
                      "plan": str(config.output_root / "plans" / f"{config.request_id}.json"),
                      "download": ("not started; NCSS response sizes are unknown until GET" if config.download_route == 'ncss'
                                   else "not started; whole-file sizes are frozen catalogue declarations, checked at transfer")}
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 1 if result.get("status") in {"incomplete", "paused"} else 0
    except KeyboardInterrupt:
        print("era5grits: interrupted; resume with the same configuration", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"era5grits: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
