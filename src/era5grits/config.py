"""User-facing configuration for native-grid ERA5 analysis and invariant fields."""

from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Logical name: (NCAR variable, filename token, units, product).
VARIABLES = {
    "lsm": ("LSM", "128_172_lsm", "(0-1)", "invariant"),
    "viwve": ("VIWVE", "162_071_viwve", "kg m**-1 s**-1", "vertical_integral"),
    "t2m": ("VAR_2T", "128_167_2t", "K", "surface"),
    "lsp": ("LSP", "128_142_lsp", "m", "forecast_accumulated"),
    "d2m": ("VAR_2D", "128_168_2d", "K", "surface"),
    "u10": ("VAR_10U", "128_165_10u", "m s**-1", "surface"),
    "v10": ("VAR_10V", "128_166_10v", "m s**-1", "surface"),
    "sp": ("SP", "128_134_sp", "Pa", "surface"),
    "msl": ("MSL", "128_151_msl", "Pa", "surface"),
    "t": ("T", "128_130_t", "K", "pressure"),
    "u": ("U", "128_131_u", "m s**-1", "pressure"),
    "v": ("V", "128_132_v", "m s**-1", "pressure"),
    "q": ("Q", "128_133_q", "kg kg**-1", "pressure"),
    "z": ("Z", "128_129_z", "m**2 s**-2", "pressure"),
    "r": ("R", "128_157_r", "%", "pressure"),
    "clwc": ("CLWC", "128_246_clwc", "kg kg**-1", "pressure"),
    "ciwc": ("CIWC", "128_247_ciwc", "kg kg**-1", "pressure"),
}
PRODUCT_GROUPS = {"surface": 29, "pressure": 26, "vertical_integral": 30,
                  "forecast_accumulated": 35, "invariant": 40}
PRESSURE_LEVELS = {1, 2, 3, 5, 7, 10, 20, 30, 50, 70, 100, 125, 150, 175, 200,
                   225, 250, 300, 350, 400, 450, 500, 550, 600, 650, 700, 750, 775,
                   800, 825, 850, 875, 900, 925, 950, 975, 1000}


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    output_root: Path
    region: str = Field(default="region", pattern=r"^[A-Za-z0-9_-]+$")
    product: Literal["surface", "pressure", "vertical_integral", "forecast_accumulated", "invariant"] = "surface"
    variables: tuple[str, ...] = Field(min_length=1)
    start: datetime
    end: datetime
    bbox: tuple[float, float, float, float]
    pressure_levels: tuple[int, ...] = ()
    segment_hours: int = Field(default=6, ge=1, le=744)
    workers: int = Field(default=1, ge=1, le=4)
    stream_bulk: bool = False
    max_response_mb: int = Field(default=64, ge=1, le=400)
    storage_layout: Literal["daily", "monthly"] = "monthly"
    raw_cache_mb: int = Field(default=4096, ge=1)
    download_route: Literal["ncss", "osdf", "gdex", "s3"] = "ncss"
    max_file_mb: int = Field(default=8192, ge=1, le=65536)

    @field_validator("start", "end", mode="before")
    @classmethod
    def parse_time(cls, value):
        if isinstance(value, date) and not isinstance(value, datetime):
            return datetime(value.year, value.month, value.day, tzinfo=UTC)
        if isinstance(value, str) and len(value) == 10:
            return datetime.fromisoformat(value).replace(tzinfo=UTC)
        return value

    @model_validator(mode="after")
    def validate_request(self):
        if self.download_route == "ncss" and self.workers > 2:
            raise ValueError("NCSS supports at most two workers")
        if self.stream_bulk and self.download_route != "s3":
            raise ValueError("stream_bulk is currently available only through S3")
        if self.download_route not in {"ncss", "s3"} and self.workers != 1:
            raise ValueError("whole-file routes other than S3 currently require workers=1")
        if self.download_route == "s3" and self.workers != 1 and not self.stream_bulk:
            raise ValueError("S3 workers above one require the bounded stream_bulk pipeline")
        if self.product == "forecast_accumulated" and self.download_route == "ncss":
            raise ValueError("forecast-accumulated products currently require a whole-file download route")
        if any(t.tzinfo is None or t.utcoffset().total_seconds() != 0
               or t.minute or t.second or t.microsecond for t in (self.start, self.end)):
            raise ValueError("start/end must be UTC whole hours; dates mean midnight UTC")
        if self.start >= self.end or self.start.year < 1940:
            raise ValueError("require 1940 <= start < end (end exclusive)")
        west, south, east, north = self.bbox
        if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
            raise ValueError("bbox must be [west,south,east,north]; split dateline-crossing regions")
        if len(set(self.variables)) != len(self.variables):
            raise ValueError("duplicate variables")
        for variable in self.variables:
            if variable not in VARIABLES or VARIABLES[variable][3] != self.product:
                raise ValueError(f"unsupported {self.product} variable: {variable}")
        if self.product == "pressure":
            if self.segment_hours > 24:
                raise ValueError("pressure NCSS requests are limited to daily source files (24 hours)")
            if not self.pressure_levels or not set(self.pressure_levels) <= PRESSURE_LEVELS:
                raise ValueError("pressure product requires ERA5 pressure levels in hPa")
            if tuple(sorted(set(self.pressure_levels), reverse=True)) != self.pressure_levels:
                raise ValueError("pressure_levels must be unique and decreasing")
        elif self.pressure_levels:
            raise ValueError("non-pressure product must not specify pressure_levels")
        return self

    @property
    def request_id(self) -> str:
        # Keep frozen download plans addressable across storage-only changes.
        excluded = {"output_root", "workers", "stream_bulk", "storage_layout", "raw_cache_mb", "max_file_mb"}
        if self.download_route == "ncss":
            excluded.add("download_route")  # Preserve all previously frozen NCSS request IDs.
        payload = self.model_dump_json(exclude=excluded)
        return sha256(payload.encode()).hexdigest()[:16]


def load_config(path: Path) -> Config:
    config = Config.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
    root = config.output_root
    if not root.is_absolute():
        root = path.resolve().parent / root
    return config.model_copy(update={"output_root": root.resolve()})
