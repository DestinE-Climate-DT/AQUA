"""Utility functions for coordinate handling and data model loading."""

__lazy_modules__ = ["metpy.units"]
import os
from functools import cache

from metpy.units import units
from pint.errors import DimensionalityError, UndefinedUnitError

from aqua.core.configurer import ConfigContext
from aqua.core.default import AQUA_COORDS, DEFAULT_COORD_NAMES
from aqua.core.util import load_yaml

# Define the target dimensionality (pressure)
pressure_dim = units.pascal.dimensionality
meter_dim = units.meter.dimensionality


@cache
def _load_coord_config():
    """
    Load coordinate configuration from YAML file (cached once).
    """
    data_model_dir = ConfigContext().get_folder("data_model")
    config_path = os.path.join(data_model_dir, "coords_default.yaml")

    try:
        return load_yaml(config_path)
    except FileNotFoundError:
        # logger.warning("Failed to load config from %s. Using defaults. Error: %s", config_path, e)
        return DEFAULT_COORD_NAMES


def get_coord_defaults(internal_coord=None):
    """
    Get default coordinate names from cached config.

    Args:
        internal_coord (str): Coordinate type ('latitude', 'longitude', etc.)
                             If None, returns entire config dict.

    Returns:
        list or dict: List of names for the coordinate, or full config dict if internal_coord is None.
    """
    config = _load_coord_config()
    return config.get(internal_coord, DEFAULT_COORD_NAMES.get(internal_coord, []))


@cache
def _load_data_model(name: str = "aqua"):
    """
    Load the default data model from the aqua.yaml file.

    Args:
        name (str): An installed data_model into aqua config, i.e. a YAML file

    Returns:
        dict: Target coordinates dictionary.
        str: Name of the target data model.
    """
    data_model_dir = ConfigContext().get_folder("data_model")
    data_model_file = os.path.join(data_model_dir, f"{name}.yaml")
    if not os.path.exists(data_model_file):
        raise FileNotFoundError(f"Data model file {data_model_file} not found.")
    # logger.info("Loading data model from %s", data_model_file)
    data_yaml = load_yaml(data_model_file)
    return data_yaml


def get_data_model(name: str = "aqua"):
    """
    Get the default data model from the aqua.yaml file.

    Args:
        name (str): An installed data_model into aqua config, i.e. a YAML file
    """
    return _load_data_model(name)


def scan_coord(internal_name: str, default: str = None, data_model: str = "aqua") -> str:
    """
    Get the coordinate name used by a given data model for an internal coordinate type
    (e.g. 'depth', 'isobaric'), so that diagnostics do not need to hard-code coordinate names.

    Args:
        internal_name (str): Internal coordinate type (e.g. 'depth', 'isobaric', 'latitude').
        default (str): Fallback name returned if the coordinate is not defined in the data model.
        data_model (str): Data model name. Default is 'aqua'.

    Returns:
        str: Coordinate name as defined by the data model, or the default if not found.
    """
    if internal_name not in AQUA_COORDS:
        raise ValueError(f"'{internal_name}' is not a valid internal coordinate name. Allowed values are {AQUA_COORDS}.")
    try:
        coord = get_data_model(data_model)["data_model"][internal_name]
    except FileNotFoundError:
        return default
    except KeyError:
        raise KeyError(f"Coordinate '{internal_name}' not found in data model '{data_model}'.")
    return coord.get("name", default)


# Function to get the conversion factor
def units_conversion_factor(from_unit_str, to_unit_str):
    """
    Get the conversion factor between two units.
    """
    try:
        from_unit = units(from_unit_str)
        to_unit = units(to_unit_str)
    except (UndefinedUnitError, AttributeError):
        return None

    try:
        return from_unit.to(to_unit).magnitude
    except (DimensionalityError, AttributeError):
        return None


def is_pressure(unit):
    """Check if a unit is a pressure unit."""
    try:
        return units(unit).dimensionality == pressure_dim
    except (UndefinedUnitError, AttributeError):
        return False


def is_meter(unit):
    """Check if a unit is a length unit (depth)."""
    try:
        return units(unit).dimensionality == meter_dim
    except (UndefinedUnitError, AttributeError):
        return False
