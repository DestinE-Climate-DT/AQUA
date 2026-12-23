"""AQUA core package - provides core functionality"""

import warnings

# Extend namespace to allow aqua-diagnostics to contribute
__path__ = __import__("pkgutil").extend_path(__path__, __name__)

# HACK: ignore intake warning when parsing catalog YAMLs with substitutions
warnings.filterwarnings("ignore", message="Shell command not executed due to getshell=False")

from . import core as _core  # noqa: E402  (eager: it validates the configuration defaults)

__all__ = _core.__all__
__version__ = _core.__version__

# PEP 810: the public names are bound when first used (ignored by Python < 3.15)
__lazy_modules__ = ["aqua.core"]

from .core import (  # noqa: E402
    AquaFDBGenerator, Drop, Fixer, FldStat, GridBuilder, Reader, Regridder, histogram, plot_hovmoller,
    plot_lat_lon_profiles, plot_maps, plot_seasonal_lat_lon_profiles, plot_single_map, plot_single_map_diff,
    plot_timeseries, show_catalog_content,
)
