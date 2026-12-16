"""Utilities module"""

from .cdo import get_cdo, run_cdo
from .catalog_entry import replace_intake_vars, replace_urlpath_jinja, replace_urlpath_wildcard
from .cli_util import template_parse_arguments
from .eccodes import get_eccodes_attr
from .metadata import RegridderMetadata
from .graphics import add_cyclic_lon, plot_box, minmax_maps, figure_size, grid_figure_size, legend_above
from .graphics import evaluate_colorbar_limits, cbar_get_label, set_map_title
from .graphics import coord_names, ticks_round, set_ticks, generate_colorbar_ticks
from .graphics import apply_circular_window
from .graphics import get_nside, get_npix, healpix_resample
from .graphics import prettify_levels, get_decimals
from .io_util import files_exist, create_folder, file_is_complete
from .io_util import update_metadata
from .projections import get_projection
from .realizations import format_realization, get_realizations, DEFAULT_REALIZATION
from .sci_util import lon_to_180, lon_to_360, check_coordinates
from .sci_util import select_season, merge_attrs
from .stac import select_asset_key
from .string import generate_random_string, strlist_to_phrase, lat_to_phrase
from .string import clean_filename, extract_literal_and_numeric, unit_to_latex
from .units import multiply_units, normalize_units, convert_units, convert_data_units
from .util import expand_env_vars, extract_attrs, get_arg, to_list, check_attrs, set_attrs, deep_merge
from .yaml import load_yaml, dump_yaml, load_multi_yaml
from .time import check_chunk_completeness, check_seasonal_chunk_completeness
from .time import frequency_string_to_pandas, pandas_freq_to_string, pandas_freq_to_offset
from .time import time_to_string, int_month_name, xarray_to_pandas_freq
from .time import fix_calendar
from aqua.core.default import DEFAULT_TIME_UNIT
from .zarr import create_zarr_reference

__all__ = ['replace_intake_vars', 'replace_urlpath_jinja', 'replace_urlpath_wildcard',
           'get_cdo', 'run_cdo',
           'template_parse_arguments',
           'get_eccodes_attr',
           'RegridderMetadata',
           'add_cyclic_lon', 'plot_box', 'minmax_maps', 'figure_size', 'grid_figure_size', 'legend_above',
           'evaluate_colorbar_limits', 'cbar_get_label', 'set_map_title',
           'coord_names', 'ticks_round', 'set_ticks', 'generate_colorbar_ticks',
           'apply_circular_window',
           'get_nside', 'get_npix', 'healpix_resample',
           'prettify_levels', 'get_decimals',
           'files_exist', 'create_folder', 'file_is_complete',
           'update_metadata',
           'get_projection',
           'format_realization', 'get_realizations', 'DEFAULT_REALIZATION',
           'lon_to_180', 'lon_to_360', 'check_coordinates',
           'select_season', 'merge_attrs',
           'select_asset_key',
           'generate_random_string', 'strlist_to_phrase', 'lat_to_phrase',
           'clean_filename', 'extract_literal_and_numeric', 'unit_to_latex',
           'multiply_units', 'normalize_units', 'convert_units', 'convert_data_units',
           'expand_env_vars', 'extract_attrs', 'get_arg', 'to_list', 'check_attr', 'set_attrs', 'deep_merge',
           'load_yaml', 'dump_yaml', 'load_multi_yaml', 'pandas_freq_to_offset',
           'check_chunk_completeness', 'frequency_string_to_pandas', 'pandas_freq_to_string',
           'time_to_string', 'int_month_name',  'xarray_to_pandas_freq', 'check_seasonal_chunk_completeness',
           'fix_calendar', 'DEFAULT_TIME_UNIT',
           'create_zarr_reference',
           ]
