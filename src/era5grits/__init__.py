"""ERA5 gridded time series, with downloads provided by ResearchDataHub."""

from .cube_access import open_cube
from .spatial import create_boundary_mask, extract_stations_csv

__version__ = "1.0.0rc1"
RDH_COMMIT = "0ac6532dc2de606566ab1a9980b2aee462c8b809"
RDH_URL = "https://github.com/Neiyako/ResearchDataHub"

__all__ = [
    "RDH_COMMIT", "RDH_URL", "__version__", "create_boundary_mask",
    "extract_stations_csv", "open_cube",
]
